
"""SQLite persistence for readings, incidents, actions, and notifications."""

from __future__ import annotations

import math
import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

BASE_DIR = Path(__file__).resolve().parent.parent
DB_PATH = Path(os.getenv("MINING_DB_PATH", str(BASE_DIR / "data" / "mineria.db")))

ACTIVE_STATUSES = ("Pendiente", "En revisión", "En atención")
ALLOWED_STATUSES = (*ACTIVE_STATUSES, "Resuelta")

RECOVERY_READINGS = int(os.getenv("RECOVERY_READINGS", "3"))

if RECOVERY_READINGS < 1:
    raise ValueError("RECOVERY_READINGS debe ser un entero positivo.")


def current_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@contextmanager
def get_connection() -> Iterator[sqlite3.Connection]:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(DB_PATH, timeout=10)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")

    try:
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def initialize_database() -> None:
    """Create or extend the database schema without deleting existing data."""

    with get_connection() as connection:
        connection.executescript("""
            CREATE TABLE IF NOT EXISTS sensor_readings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                equipment_id TEXT NOT NULL,
                temperature REAL NOT NULL,
                vibration REAL NOT NULL,
                pressure REAL NOT NULL,
                timestamp TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS incidents (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                reading_id INTEGER,
                equipment_id TEXT NOT NULL,
                variable TEXT NOT NULL,
                value REAL NOT NULL,
                unit TEXT NOT NULL,
                threshold REAL NOT NULL,
                condition TEXT NOT NULL,
                severity TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'Pendiente',
                detected_at TEXT NOT NULL,
                resolved_at TEXT,
                FOREIGN KEY(reading_id) REFERENCES sensor_readings(id)
            );

            CREATE TABLE IF NOT EXISTS incident_recovery (
                incident_id INTEGER PRIMARY KEY,
                consecutive_normal INTEGER NOT NULL DEFAULT 0,
                FOREIGN KEY(incident_id) REFERENCES incidents(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS incident_actions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                incident_id INTEGER NOT NULL,
                action TEXT NOT NULL,
                observations TEXT,
                performed_by TEXT,
                created_at TEXT NOT NULL,
                FOREIGN KEY(incident_id) REFERENCES incidents(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                incident_id INTEGER NOT NULL,
                channel TEXT NOT NULL,
                status TEXT NOT NULL,
                message TEXT NOT NULL,
                sent_at TEXT,
                FOREIGN KEY(incident_id) REFERENCES incidents(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS notification_attempts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                notification_id INTEGER NOT NULL,
                attempt_number INTEGER NOT NULL,
                status TEXT NOT NULL,
                detail TEXT,
                retryable INTEGER NOT NULL DEFAULT 0,
                attempted_at TEXT NOT NULL,
                FOREIGN KEY(notification_id) REFERENCES notifications(id) ON DELETE CASCADE
            );

            CREATE INDEX IF NOT EXISTS idx_readings_equipment_timestamp
                ON sensor_readings(equipment_id, timestamp);

            CREATE INDEX IF NOT EXISTS idx_incidents_equipment_status
                ON incidents(equipment_id, status);

            CREATE INDEX IF NOT EXISTS idx_incidents_detected_at
                ON incidents(detected_at);

            CREATE INDEX IF NOT EXISTS idx_notifications_status
                ON notifications(status);

            CREATE INDEX IF NOT EXISTS idx_notification_attempts_notification
                ON notification_attempts(notification_id);
        """)

        # Additive migration for databases created by previous versions.
        connection.execute("""
            CREATE TABLE IF NOT EXISTS incident_recovery (
                incident_id INTEGER PRIMARY KEY,
                consecutive_normal INTEGER NOT NULL DEFAULT 0,
                FOREIGN KEY(incident_id) REFERENCES incidents(id) ON DELETE CASCADE
            )
        """)

        connection.execute("""
            CREATE TABLE IF NOT EXISTS notification_attempts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                notification_id INTEGER NOT NULL,
                attempt_number INTEGER NOT NULL,
                status TEXT NOT NULL,
                detail TEXT,
                retryable INTEGER NOT NULL DEFAULT 0,
                attempted_at TEXT NOT NULL,
                FOREIGN KEY(notification_id) REFERENCES notifications(id) ON DELETE CASCADE
            )
        """)

        connection.execute("""
            CREATE INDEX IF NOT EXISTS idx_notification_attempts_notification
            ON notification_attempts(notification_id)
        """)


def validate_reading(data: dict[str, Any]) -> dict[str, Any]:
    """Validate and normalize an incoming sensor reading."""

    required = (
        "equipment_id",
        "temperature",
        "vibration",
        "pressure",
        "timestamp",
    )

    if not isinstance(data, dict):
        raise ValueError("La lectura debe ser un objeto.")

    missing = [key for key in required if key not in data]

    if missing:
        raise ValueError(
            "Faltan campos obligatorios: " + ", ".join(missing)
        )

    equipment_id = str(data["equipment_id"]).strip()

    if not equipment_id:
        raise ValueError("equipment_id no puede estar vacío.")

    values = {}

    for key in ("temperature", "vibration", "pressure"):
        try:
            value = float(data[key])
        except (TypeError, ValueError) as error:
            raise ValueError(f"{key} debe ser numérico.") from error

        if not math.isfinite(value):
            raise ValueError(f"{key} debe ser finito.")

        values[key] = value

    if values["vibration"] < 0:
        raise ValueError("La vibración no puede ser negativa.")

    if values["pressure"] < 0:
        raise ValueError("La presión no puede ser negativa.")

    timestamp = str(data["timestamp"]).strip()

    if not timestamp:
        raise ValueError("timestamp no puede estar vacío.")

    return {
        "equipment_id": equipment_id,
        **values,
        "timestamp": timestamp,
    }


def _insert_reading(
    connection: sqlite3.Connection,
    data: dict[str, Any],
) -> int:
    cursor = connection.execute(
        """
        INSERT INTO sensor_readings
        (equipment_id, temperature, vibration, pressure, timestamp)
        VALUES (?, ?, ?, ?, ?)
        """,
        (
            data["equipment_id"],
            data["temperature"],
            data["vibration"],
            data["pressure"],
            data["timestamp"],
        ),
    )

    return int(cursor.lastrowid)


def save_sensor_reading(data: dict[str, Any]) -> int:
    clean = validate_reading(data)

    with get_connection() as connection:
        return _insert_reading(connection, clean)


def _insert_incident_notification(
    connection: sqlite3.Connection,
    incident_id: int,
    reading_id: int,
    equipment_id: str,
    anomaly: dict[str, Any],
    timestamp: str,
) -> int | None:
    """Create an immutable outbox snapshot for non-low severities only."""
    if anomaly["severity"] == "Baja":
        return None

    payload = {
        "equipo": equipment_id,
        "variable": anomaly["variable"],
        "valor": anomaly["value"],
        "unidad": anomaly["unit"],
        "umbral": anomaly["threshold"],
        "condicion": anomaly["condition"],
        "severidad": anomaly["severity"],
        "estado": "Anomalia",
        "event_id": f"mining-incident-{incident_id}-reading-{reading_id}",
        "timestamp": timestamp,
    }
    cursor = connection.execute(
        """
        INSERT INTO notifications
        (incident_id, channel, status, message, sent_at)
        VALUES (?, 'n8n', 'pendiente', ?, ?)
        """,
        (incident_id, json.dumps(payload, ensure_ascii=False), current_timestamp()),
    )
    return int(cursor.lastrowid)


def record_reading_and_incidents(
    data: dict[str, Any],
    anomalies: list[dict[str, Any]],
    recovered: dict[str, bool] | None = None,
    recovery_readings: int | None = None,
) -> tuple[int, list[tuple[int, dict[str, Any], int | None]], list[int]]:
    """
    Atomically save a reading, incidents, notification outbox entries,
    and recovery changes.

    Low severity incidents are stored but do not create Telegram notifications.

    Returns:
        reading_id,
        [(incident_id, anomaly, notification_id_or_none)],
        resolved_incident_ids.
    """

    clean = validate_reading(data)
    required_normal = max(1, recovery_readings or RECOVERY_READINGS)
    equipment = clean["equipment_id"]

    anomalies_by_variable = {
        item["variable"]: item
        for item in anomalies
    }

    with get_connection() as connection:
        connection.execute("BEGIN IMMEDIATE")

        reading_id = _insert_reading(connection, clean)

        active = connection.execute(
            """
            SELECT *
            FROM incidents
            WHERE equipment_id = ?
              AND status IN (?, ?, ?)
            ORDER BY id
            """,
            (equipment, *ACTIVE_STATUSES),
        ).fetchall()

        active_by_variable = {
            row["variable"]: row
            for row in active
        }

        created: list[
            tuple[int, dict[str, Any], int | None]
        ] = []

        resolved: list[int] = []

        # Register or update detected anomalies.
        for variable, anomaly in anomalies_by_variable.items():

            previous = active_by_variable.get(variable)

            values = (
                reading_id,
                anomaly["value"],
                anomaly["threshold"],
                anomaly["condition"],
                anomaly["severity"],
            )

            if previous:
                connection.execute(
                    """
                    UPDATE incidents
                    SET reading_id = ?,
                        value = ?,
                        threshold = ?,
                        condition = ?,
                        severity = ?
                    WHERE id = ?
                    """,
                    (*values, previous["id"]),
                )

                connection.execute(
                    """
                    UPDATE incident_recovery
                    SET consecutive_normal = 0
                    WHERE incident_id = ?
                    """,
                    (previous["id"],),
                )

                if anomaly["severity"] != previous["severity"]:
                    notification_id = _insert_incident_notification(
                        connection,
                        int(previous["id"]),
                        reading_id,
                        equipment,
                        anomaly,
                        clean["timestamp"],
                    )
                    if notification_id is not None:
                        created.append((int(previous["id"]), anomaly, notification_id))

                continue

            cursor = connection.execute(
                """
                INSERT INTO incidents
                (
                    reading_id,
                    equipment_id,
                    variable,
                    value,
                    unit,
                    threshold,
                    condition,
                    severity,
                    status,
                    detected_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'Pendiente', ?)
                """,
                (
                    reading_id,
                    equipment,
                    variable,
                    anomaly["value"],
                    anomaly["unit"],
                    anomaly["threshold"],
                    anomaly["condition"],
                    anomaly["severity"],
                    current_timestamp(),
                ),
            )

            incident_id = int(cursor.lastrowid)

            connection.execute(
                """
                INSERT INTO incident_recovery
                (incident_id, consecutive_normal)
                VALUES (?, 0)
                """,
                (incident_id,),
            )

            notification_id = _insert_incident_notification(
                connection,
                incident_id,
                reading_id,
                equipment,
                anomaly,
                clean["timestamp"],
            )

            created.append(
                (incident_id, anomaly, notification_id)
            )

        # Check recovery for previously active incidents.
        for variable, incident in active_by_variable.items():

            if variable in anomalies_by_variable:
                continue

            counter = connection.execute(
                """
                SELECT consecutive_normal
                FROM incident_recovery
                WHERE incident_id = ?
                """,
                (incident["id"],),
            ).fetchone()

            consecutive = (
                (counter[0] if counter else 0) + 1
                if (recovered or {}).get(variable, False)
                else 0
            )

            connection.execute(
                """
                INSERT INTO incident_recovery
                (incident_id, consecutive_normal)
                VALUES (?, ?)
                ON CONFLICT(incident_id)
                DO UPDATE SET consecutive_normal = excluded.consecutive_normal
                """,
                (incident["id"], consecutive),
            )

            if consecutive >= required_normal:

                connection.execute(
                    """
                    UPDATE incidents
                    SET status = 'Resuelta',
                        resolved_at = ?
                    WHERE id = ?
                    """,
                    (current_timestamp(), incident["id"]),
                )

                resolved.append(int(incident["id"]))

        return reading_id, created, resolved


def get_all_readings(
    limit: int | None = None,
) -> list[dict[str, Any]]:

    sql = "SELECT * FROM sensor_readings ORDER BY id DESC"
    params: tuple[Any, ...] = ()

    if limit is not None:
        sql += " LIMIT ?"
        params = (max(1, int(limit)),)

    with get_connection() as connection:
        return [
            dict(row)
            for row in connection.execute(sql, params)
        ]


def get_all_incidents(
    equipment_id: str | None = None,
    severity: str | None = None,
    status: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    variable: str | None = None,
) -> list[dict[str, Any]]:

    clauses = []
    params = []

    for column, value in (
        ("equipment_id", equipment_id),
        ("severity", severity),
        ("status", status),
    ):
        if value and value != "Todos":
            clauses.append(f"{column} = ?")
            params.append(value)

    if variable and variable != "Todos":
        clauses.append("variable = ?")
        params.append(variable)

    if start_date:
        clauses.append("date(detected_at) >= date(?)")
        params.append(start_date)

    if end_date:
        clauses.append("date(detected_at) <= date(?)")
        params.append(end_date)

    sql = (
        "SELECT * FROM incidents"
        + (" WHERE " + " AND ".join(clauses) if clauses else "")
        + " ORDER BY detected_at DESC, id DESC"
    )

    with get_connection() as connection:
        return [
            dict(row)
            for row in connection.execute(sql, params)
        ]


def get_incident(incident_id: int) -> dict[str, Any] | None:

    with get_connection() as connection:
        row = connection.execute(
            "SELECT * FROM incidents WHERE id = ?",
            (incident_id,),
        ).fetchone()

        return dict(row) if row else None


def get_incident_recovery(incident_id: int) -> int:
    """Return the consecutive recovery sample count."""

    with get_connection() as connection:
        row = connection.execute(
            """
            SELECT consecutive_normal
            FROM incident_recovery
            WHERE incident_id = ?
            """,
            (incident_id,),
        ).fetchone()

        return int(row[0]) if row else 0


def update_incident_status(
    incident_id: int,
    status: str,
) -> None:

    if status not in ALLOWED_STATUSES:
        raise ValueError("Estado de incidencia no permitido.")

    with get_connection() as connection:
        cursor = connection.execute(
            """
            UPDATE incidents
            SET status = ?, resolved_at = ?
            WHERE id = ?
            """,
            (
                status,
                current_timestamp() if status == "Resuelta" else None,
                incident_id,
            ),
        )

        if cursor.rowcount == 0:
            raise ValueError("No se encontró la incidencia.")

        if status in ACTIVE_STATUSES:
            connection.execute(
                """
                INSERT INTO incident_recovery
                (incident_id, consecutive_normal)
                VALUES (?, 0)
                ON CONFLICT(incident_id)
                DO UPDATE SET consecutive_normal = 0
                """,
                (incident_id,),
            )


def add_incident_action(
    incident_id: int,
    action: str,
    observations: str | None = None,
    performed_by: str | None = None,
) -> int:

    if not action or not action.strip():
        raise ValueError("La acción es obligatoria.")

    with get_connection() as connection:
        cursor = connection.execute(
            """
            INSERT INTO incident_actions
            (incident_id, action, observations, performed_by, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                incident_id,
                action.strip(),
                observations,
                performed_by,
                current_timestamp(),
            ),
        )

        return int(cursor.lastrowid)


def get_incident_actions(
    incident_id: int,
) -> list[dict[str, Any]]:

    with get_connection() as connection:
        return [
            dict(row)
            for row in connection.execute(
                """
                SELECT *
                FROM incident_actions
                WHERE incident_id = ?
                ORDER BY created_at DESC
                """,
                (incident_id,),
            )
        ]


def save_notification(
    incident_id: int,
    status: str,
    message: str,
    channel: str = "n8n",
) -> int:

    with get_connection() as connection:
        cursor = connection.execute(
            """
            INSERT INTO notifications
            (incident_id, channel, status, message, sent_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                incident_id,
                channel,
                status,
                message,
                current_timestamp(),
            ),
        )

        return int(cursor.lastrowid)


def get_all_notifications(
    limit: int | None = None,
) -> list[dict[str, Any]]:

    sql = "SELECT * FROM notifications ORDER BY id DESC"
    params: tuple[Any, ...] = ()

    if limit is not None:
        sql += " LIMIT ?"
        params = (max(1, int(limit)),)

    with get_connection() as connection:
        return [
            dict(row)
            for row in connection.execute(sql, params)
        ]


def get_pending_notifications() -> list[dict[str, Any]]:

    with get_connection() as connection:
        return [
            dict(row)
            for row in connection.execute(
                """
                SELECT *
                FROM notifications
                WHERE status = 'pendiente'
                ORDER BY id
                """
            )
        ]


def get_retryable_notifications(
    max_attempts: int,
) -> list[dict[str, Any]]:
    """Return pending notifications and retryable errors below the attempt limit."""

    with get_connection() as connection:
        return [
            dict(row)
            for row in connection.execute(
                """
                SELECT n.*
                FROM notifications n
                WHERE (
                    n.status = 'pendiente'
                    OR (
                        n.status IN ('error_webhook', 'interrumpido')
                        AND EXISTS (
                            SELECT 1
                            FROM notification_attempts latest
                            WHERE latest.notification_id = n.id
                              AND latest.attempt_number = (
                                  SELECT MAX(previous.attempt_number)
                                  FROM notification_attempts previous
                                  WHERE previous.notification_id = n.id
                              )
                              AND latest.retryable = 1
                        )
                    )
                )
                  AND COALESCE(
                      CASE WHEN json_valid(n.message)
                           THEN json_extract(n.message, '$.severidad')
                      END,
                      ''
                  ) != 'Baja'
                  AND NOT EXISTS (
                      SELECT 1
                      FROM notification_attempts active
                      WHERE active.notification_id = n.id
                        AND active.status = 'iniciado'
                  )
                  AND (
                      SELECT COUNT(*)
                      FROM notification_attempts a
                      WHERE a.notification_id = n.id
                  ) < ?
                ORDER BY n.id
                """,
                (max_attempts,),
            )
        ]


def update_notification_status(
    notification_id: int,
    status: str,
    detail: str | None = None,
) -> None:

    with get_connection() as connection:
        connection.execute(
            """
            UPDATE notifications
            SET status = ?,
                sent_at = ?
            WHERE id = ?
            """,
            (
                status,
                current_timestamp() if status == "aceptada_por_n8n" else None,
                notification_id,
            ),
        )


def begin_notification_attempt(
    notification_id: int,
    max_attempts: int,
) -> int | None:
    """Atomically register a delivery attempt if the notification can be retried."""

    with get_connection() as connection:
        connection.execute("BEGIN IMMEDIATE")

        notification = connection.execute(
            """
            SELECT status
            FROM notifications
            WHERE id = ?
            """,
            (notification_id,),
        ).fetchone()

        if not notification:
            return None

        if notification["status"] == "aceptada_por_n8n":
            return None

        active_attempt = connection.execute(
            """
            SELECT 1
            FROM notification_attempts
            WHERE notification_id = ?
              AND status = 'iniciado'
            LIMIT 1
            """,
            (notification_id,),
        ).fetchone()

        if active_attempt:
            return None

        count = connection.execute(
            """
            SELECT COUNT(*)
            FROM notification_attempts
            WHERE notification_id = ?
            """,
            (notification_id,),
        ).fetchone()[0]

        if count >= max_attempts:
            return None

        attempt_number = int(count) + 1

        connection.execute(
            """
            INSERT INTO notification_attempts
            (
                notification_id,
                attempt_number,
                status,
                detail,
                retryable,
                attempted_at
            )
            VALUES (?, ?, 'iniciado', NULL, 1, ?)
            """,
            (
                notification_id,
                attempt_number,
                current_timestamp(),
            ),
        )

        return attempt_number


def finish_notification_attempt(
    notification_id: int,
    attempt_number: int,
    status: str,
    detail: str,
    retryable: bool,
) -> None:

    with get_connection() as connection:
        connection.execute(
            """
            UPDATE notification_attempts
            SET status = ?,
                detail = ?,
                retryable = ?
            WHERE notification_id = ?
              AND attempt_number = ?
            """,
            (
                status,
                detail,
                int(retryable),
                notification_id,
                attempt_number,
            ),
        )

        connection.execute(
            """
            UPDATE notifications
            SET status = ?,
                sent_at = ?
            WHERE id = ?
            """,
            (
                status,
                current_timestamp() if status == "aceptada_por_n8n" else None,
                notification_id,
            ),
        )


def get_notification_attempts(
    notification_id: int,
) -> list[dict[str, Any]]:

    with get_connection() as connection:
        return [
            dict(row)
            for row in connection.execute(
                """
                SELECT *
                FROM notification_attempts
                WHERE notification_id = ?
                ORDER BY attempt_number
                """,
                (notification_id,),
            )
        ]


def recover_interrupted_notification_attempts() -> int:
    """Mark unfinished attempts as interrupted and make them retryable."""

    with get_connection() as connection:
        cursor = connection.execute(
            """
            UPDATE notification_attempts
            SET status = 'interrumpido',
                detail = 'El proceso se detuvo antes de registrar el resultado.',
                retryable = 1
            WHERE status = 'iniciado'
            """
        )

        connection.execute(
            """
            UPDATE notifications
            SET status = 'interrumpido'
            WHERE id IN (
                SELECT notification_id
                FROM notification_attempts
                WHERE status = 'interrumpido'
            )
            AND status != 'aceptada_por_n8n'
            """
        )

        return cursor.rowcount


def get_dashboard_summary() -> dict[str, int]:
    """Return summary metrics for the dashboard."""

    with get_connection() as connection:
        readings = connection.execute(
            "SELECT COUNT(*) FROM sensor_readings"
        ).fetchone()[0]

        equipment = connection.execute(
            "SELECT COUNT(DISTINCT equipment_id) FROM sensor_readings"
        ).fetchone()[0]

        active_incidents = connection.execute(
            """
            SELECT COUNT(*)
            FROM incidents
            WHERE status IN (?, ?, ?)
            """,
            ACTIVE_STATUSES,
        ).fetchone()[0]

        critical_incidents = connection.execute(
            """
            SELECT COUNT(*)
            FROM incidents
            WHERE severity = 'Crítica'
              AND status IN (?, ?, ?)
            """,
            ACTIVE_STATUSES,
        ).fetchone()[0]

        resolved_incidents = connection.execute(
            """
            SELECT COUNT(*)
            FROM incidents
            WHERE status = 'Resuelta'
            """
        ).fetchone()[0]

        return {
            "readings": int(readings),
            "equipment": int(equipment),
            # Keep the short aliases consumed by existing dashboard versions.
            "active": int(active_incidents),
            "critical": int(critical_incidents),
            "resolved": int(resolved_incidents),
            "active_incidents": int(active_incidents),
            "critical_incidents": int(critical_incidents),
            "resolved_incidents": int(resolved_incidents),
        }


# Initialize the schema when the module is imported.
initialize_database()
