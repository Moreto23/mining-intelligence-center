
"""Primary MQTT consumer: validate, persist, detect, and queue new alerts."""

from __future__ import annotations

import json
import logging
import math
import os
import queue
import threading
import time
import uuid
from typing import Any

import paho.mqtt.client as mqtt
import requests

try:  # Support both `python -m app.mqtt_client` and direct script execution.
    from app.artificial_intelligence import detect_anomalies, recovery_state
    from app.database import (
        RECOVERY_READINGS,
        begin_notification_attempt,
        finish_notification_attempt,
        get_retryable_notifications,
        initialize_database,
        recover_interrupted_notification_attempts,
        record_reading_and_incidents,
        validate_reading,
    )
except ModuleNotFoundError:
    from artificial_intelligence import detect_anomalies, recovery_state
    from database import (
        RECOVERY_READINGS,
        begin_notification_attempt,
        finish_notification_attempt,
        get_retryable_notifications,
        initialize_database,
        recover_interrupted_notification_attempts,
        record_reading_and_incidents,
        validate_reading,
    )

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("mining.mqtt")

BROKER = os.getenv("MQTT_BROKER", "localhost")
PORT = int(os.getenv("MQTT_PORT", "1883"))
TOPIC = os.getenv("MQTT_TOPIC", "mineria/equipos/+/sensores")
N8N_WEBHOOK_URL = os.getenv(
    "N8N_WEBHOOK_URL",
    "http://localhost:5678/webhook/alertas-mineras",
)
MAX_WEBHOOK_ATTEMPTS = int(os.getenv("N8N_MAX_ATTEMPTS", "3"))
RETRY_DELAY_SECONDS = float(os.getenv("N8N_RETRY_DELAY_SECONDS", "5"))


def validate_retry_parameters(maximum_attempts: int, delay_seconds: float) -> None:
    if maximum_attempts < 1:
        raise ValueError("N8N_MAX_ATTEMPTS debe ser un entero positivo.")
    if not math.isfinite(delay_seconds) or delay_seconds < 0:
        raise ValueError(
            "N8N_RETRY_DELAY_SECONDS debe ser finito y no negativo."
        )


validate_retry_parameters(MAX_WEBHOOK_ATTEMPTS, RETRY_DELAY_SECONDS)

alert_queue: queue.Queue[tuple[int, dict[str, Any]] | None] = queue.Queue()
_queued_notifications: set[int] = set()
_queue_lock = threading.Lock()


def send_alert_to_n8n(payload: dict[str, Any]) -> tuple[bool, str, bool]:
    """Report webhook acceptance, not downstream Telegram delivery."""
    try:
        response = requests.post(
            N8N_WEBHOOK_URL,
            json=payload,
            timeout=5,
        )
        status_code = response.status_code

        if 200 <= status_code < 300:
            return (
                True,
                f"Aceptada por webhook n8n (HTTP {status_code}); "
                "Telegram pendiente de confirmar en n8n.",
                False,
            )

        retryable = (
            status_code in (408, 429)
            or (status_code is not None and status_code >= 500)
        )
        logger.warning("El webhook n8n respondió HTTP %s", status_code)
        return False, f"Error HTTP n8n {status_code}", retryable

    except (requests.Timeout, requests.ConnectionError) as error:
        logger.warning(
            "Fallo temporal al contactar el webhook n8n: %s",
            error,
        )
        return (
            False,
            f"Fallo temporal de conexión n8n: "
            f"{type(error).__name__}: {error}",
            True,
        )

    except requests.RequestException as error:
        logger.warning(
            "No se pudo entregar la solicitud al webhook n8n: %s",
            error,
        )
        return (
            False,
            f"Error de webhook n8n: {type(error).__name__}: {error}",
            False,
        )


def _alert_worker() -> None:
    while True:
        item = alert_queue.get()

        try:
            if item is None:
                return

            notification_id, payload = item
            _deliver_notification(notification_id, payload)

        except Exception:
            logger.exception(
                "Fallo procesando notificación en segundo plano"
            )

        finally:
            if item is not None:
                with _queue_lock:
                    _queued_notifications.discard(item[0])

            alert_queue.task_done()


def _alert_payload(
    equipment_id: str,
    anomaly: dict[str, Any],
    timestamp: str,
    event_id: str | None = None,
) -> dict[str, Any]:
    # Severity is assigned once, by Python. n8n must route using this field as-is.
    return {
        "equipo": equipment_id,
        "variable": anomaly["variable"],
        "valor": anomaly["value"],
        "unidad": anomaly["unit"],
        "umbral": anomaly["threshold"],
        "condicion": anomaly["condition"],
        "severidad": anomaly["severity"],
        "estado": "Anomalia",
        "event_id": (
            event_id
            or f"mining-{equipment_id}-{anomaly['variable']}-{timestamp}"
        ),
        "timestamp": timestamp,
    }


def build_test_alert_payload(equipment_id: str, severity: str) -> dict[str, Any]:
    """Build a non-persistent test payload using the production alert schema."""
    deviations = {"Baja": 0.015, "Media": 0.05, "Alta": 0.12, "Crítica": 0.24}
    if severity not in deviations:
        raise ValueError("La severidad debe ser Baja, Media, Alta o Crítica.")

    try:
        from app.artificial_intelligence import THRESHOLDS
    except ModuleNotFoundError:
        from artificial_intelligence import THRESHOLDS

    threshold = THRESHOLDS["temperature_max"]
    value = threshold * (1 + deviations[severity])
    anomaly = detect_anomalies(value, 4, 6)[0]
    if anomaly["severity"] != severity:
        raise ValueError(
            f"La configuración de severidad clasifica esta prueba como {anomaly['severity']}, "
            f"no como {severity}."
        )
    timestamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    payload = _alert_payload(
        equipment_id,
        anomaly,
        timestamp,
        event_id=f"mining-test-{uuid.uuid4().hex}",
    )
    payload.update({"es_prueba": True, "etiqueta": "ALERTA DE PRUEBA"})
    return payload


def _enqueue_notification(
    notification_id: int,
    payload: dict[str, Any],
) -> bool:
    if payload.get("severidad") == "Baja":
        logger.info("Se omitió la cola de notificaciones para una incidencia Baja (%s).", notification_id)
        return False

    with _queue_lock:
        if notification_id in _queued_notifications:
            return False

        _queued_notifications.add(notification_id)
        alert_queue.put((notification_id, payload))
        return True


def _queue_notification(
    notification_id: int,
    incident_id: int,
    equipment_id: str,
    anomaly: dict[str, Any],
    timestamp: str,
    event_id: str | None = None,
) -> None:
    payload = _alert_payload(
        equipment_id,
        anomaly,
        timestamp,
        event_id=event_id or f"mining-incident-{incident_id}",
    )
    _enqueue_notification(notification_id, payload)


def _deliver_notification(
    notification_id: int,
    payload: dict[str, Any],
) -> bool:
    """Retry transient webhook failures while persisting each attempt."""
    if payload.get("severidad") == "Baja":
        logger.info("No se enviará a n8n la notificación Baja %s.", notification_id)
        return False

    for _ in range(MAX_WEBHOOK_ATTEMPTS):
        attempt_number = begin_notification_attempt(
            notification_id,
            MAX_WEBHOOK_ATTEMPTS,
        )

        if attempt_number is None:
            return False

        accepted, detail, retryable = send_alert_to_n8n(payload)
        status = "aceptada_por_n8n" if accepted else "error_webhook"

        finish_notification_attempt(
            notification_id,
            attempt_number,
            status,
            detail,
            retryable=retryable and not accepted,
        )

        if accepted:
            logger.info(
                "Notificación %s aceptada por n8n; "
                "entrega Telegram pendiente de confirmación.",
                notification_id,
            )
            return True

        logger.warning(
            "Intento %s/%s de notificación %s: %s",
            attempt_number,
            MAX_WEBHOOK_ATTEMPTS,
            notification_id,
            detail,
        )

        if not retryable or attempt_number >= MAX_WEBHOOK_ATTEMPTS:
            return False

        time.sleep(RETRY_DELAY_SECONDS)

    return False


def process_reading(
    data: dict[str, Any],
) -> tuple[int, list[int], list[int]]:
    """Persist and process one validated reading; returns created/resolved IDs."""
    clean = validate_reading(data)

    anomalies = detect_anomalies(
        clean["temperature"],
        clean["vibration"],
        clean["pressure"],
    )

    recovery = recovery_state(
        clean["temperature"],
        clean["vibration"],
        clean["pressure"],
    )

    reading_id, created, resolved = record_reading_and_incidents(
        clean,
        anomalies,
        recovered=recovery,
        recovery_readings=RECOVERY_READINGS,
    )

    for incident_id, anomaly, notification_id in created:

        # Las incidencias Bajas se registran, pero no generan notificaciones.
        if notification_id is not None:
            _queue_notification(
                notification_id,
                incident_id,
                clean["equipment_id"],
                anomaly,
                clean["timestamp"],
                event_id=f"mining-incident-{incident_id}-reading-{reading_id}",
            )
        else:
            logger.info(
                "Incidencia %s registrada sin notificación: "
                "equipo %s, variable %s, severidad %s.",
                incident_id,
                clean["equipment_id"],
                anomaly["variable"],
                anomaly["severity"],
            )

        logger.warning(
            "Incidencia %s: %s/%s, severidad %s",
            incident_id,
            clean["equipment_id"],
            anomaly["variable"],
            anomaly["severity"],
        )

    if resolved:
        logger.info(
            "Incidencias resueltas tras recuperación confirmada: %s",
            resolved,
        )

    return reading_id, [item[0] for item in created], resolved


def on_connect(
    client: mqtt.Client,
    userdata: Any,
    flags: Any,
    reason_code: Any,
    properties: Any = None,
) -> None:
    if getattr(reason_code, "value", reason_code) == 0:
        logger.info("Conectado a EMQX en %s:%s", BROKER, PORT)
        client.subscribe(TOPIC, qos=1)
        logger.info("Suscrito a %s", TOPIC)
    else:
        logger.error("Conexión MQTT rechazada: %s", reason_code)


def on_message(
    client: mqtt.Client,
    userdata: Any,
    message: Any,
) -> None:
    try:
        decoded = json.loads(message.payload.decode("utf-8"))
        clean = validate_reading(decoded)

        topic_parts = message.topic.split("/")

        if (
            len(topic_parts) >= 4
            and topic_parts[0:2] == ["mineria", "equipos"]
        ):
            topic_equipment = topic_parts[2]

            if topic_equipment not in ("+", clean["equipment_id"]):
                raise ValueError(
                    "equipment_id no coincide con el equipo del topic MQTT."
                )

        process_reading(clean)

    except (
        UnicodeDecodeError,
        json.JSONDecodeError,
        ValueError,
        TypeError,
    ) as error:
        logger.warning(
            "Mensaje MQTT inválido en %s; se descartó: %s",
            message.topic,
            error,
        )

    except Exception:
        logger.exception(
            "Error procesando mensaje MQTT de %s",
            message.topic,
        )


def _mqtt_client() -> mqtt.Client:
    try:
        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=os.getenv(
                "MQTT_CLIENT_ID",
                "mining-database-listener",
            ),
        )

    except AttributeError:  # Older paho-mqtt releases.
        client = mqtt.Client(
            client_id=os.getenv(
                "MQTT_CLIENT_ID",
                "mining-database-listener",
            )
        )

    username = os.getenv("MQTT_USERNAME")
    password = os.getenv("MQTT_PASSWORD")

    if username:
        client.username_pw_set(username, password)

    client.reconnect_delay_set(min_delay=1, max_delay=30)
    client.on_connect = on_connect
    client.on_message = on_message

    return client


def main() -> None:
    initialize_database()

    threading.Thread(
        target=_alert_worker,
        name="n8n-alert-worker",
        daemon=True,
    ).start()

    # Recover requests persisted before a shutdown. Only pending webhook requests
    # are retried; accepted requests are not reported as Telegram deliveries.
    recover_interrupted_notification_attempts()

    for notification in get_retryable_notifications(
        MAX_WEBHOOK_ATTEMPTS
    ):
        if notification["channel"] == "n8n":
            try:
                payload = json.loads(
                    notification["message"] or "{}"
                )

                if not isinstance(payload, dict):
                    raise ValueError(
                        "El payload debe ser un objeto JSON."
                    )

                payload.setdefault(
                    "event_id",
                    f"mining-incident-{notification['incident_id']}",
                )

                _enqueue_notification(
                    notification["id"],
                    payload,
                )

            except (
                json.JSONDecodeError,
                TypeError,
                ValueError,
            ):
                logger.error(
                    "Solicitud pendiente %s tiene JSON inválido",
                    notification["id"],
                )

    client = _mqtt_client()

    try:
        logger.info(
            "Iniciando receptor MQTT; webhook de n8n: %s",
            N8N_WEBHOOK_URL,
        )

        client.connect(BROKER, PORT, keepalive=60)
        client.loop_forever(retry_first_connection=True)

    except KeyboardInterrupt:
        logger.info("Receptor detenido por el operador")

    except Exception:
        logger.exception(
            "No se pudo mantener la conexión MQTT"
        )

    finally:
        client.disconnect()
        alert_queue.put(None)


if __name__ == "__main__":
    main()
