"""Local, service-free regression tests for the mining monitoring pipeline."""

import json
import os
import sqlite3
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import Mock, patch

import requests
from streamlit.testing.v1 import AppTest

from app import artificial_intelligence as ai
from app import database
from app import mqtt_client
from simulator import sensor_simulator


class MonitoringSystemTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.original_db_path = database.DB_PATH
        database.DB_PATH = Path(self.temp_dir.name) / "test.db"
        self.original_db_env = os.environ.get("MINING_DB_PATH")
        os.environ["MINING_DB_PATH"] = str(database.DB_PATH)
        database.initialize_database()

    def tearDown(self):
        database.DB_PATH = self.original_db_path
        if self.original_db_env is None:
            os.environ.pop("MINING_DB_PATH", None)
        else:
            os.environ["MINING_DB_PATH"] = self.original_db_env
        self.temp_dir.cleanup()

    def reading(self, temperature=70, vibration=4, pressure=6, timestamp="2026-01-01T00:00:00+00:00"):
        return {"equipment_id": "TEST-001", "temperature": temperature,
                "vibration": vibration, "pressure": pressure, "timestamp": timestamp}

    def test_detection_and_four_severity_levels(self):
        samples = [85.1, 88, 94, 103]
        severities = [ai.detect_anomalies(value, 4, 6)[0]["severity"] for value in samples]
        self.assertEqual(severities, ["Baja", "Media", "Alta", "Crítica"])
        for deviation, expected in ((0.0299, "Baja"), (0.03, "Media"),
                                    (0.0999, "Media"), (0.10, "Alta"),
                                    (0.1999, "Alta"), (0.20, "Crítica")):
            self.assertEqual(ai._severity(deviation), expected)
        for deviation, expected in ((0.02, "Baja"), (0.05, "Media"),
                                    (0.15, "Alta"), (0.25, "Crítica")):
            self.assertEqual(
                ai.detect_anomalies(85 * (1 + deviation), 4, 6)[0]["severity"], expected,
            )
            self.assertEqual(
                ai.detect_anomalies(70, 10 * (1 + deviation), 6)[0]["severity"], expected,
            )
            self.assertEqual(
                ai.detect_anomalies(70, 4, 8 * (1 + deviation))[0]["severity"], expected,
            )
            self.assertEqual(
                ai.detect_anomalies(70, 4, 4 * (1 - deviation))[0]["severity"], expected,
            )
        self.assertEqual(ai.detect_anomalies(70, 4, 6), [])
        self.assertEqual(ai.detect_anomalies(70, 11, 6)[0]["variable"], "Vibración")
        self.assertEqual(ai.detect_anomalies(70, 4, 3)[0]["variable"], "Presión")
        self.assertEqual(ai.detect_anomalies(70, 4, 9)[0]["variable"], "Presión")

    def test_invalid_measurements_are_rejected(self):
        with self.assertRaises(ValueError):
            database.validate_reading(self.reading(temperature=float("nan")))
        with self.assertRaises(ValueError):
            database.validate_reading(self.reading(pressure="invalid"))
        with self.assertRaises(ValueError):
            database.validate_reading({"temperature": 80})
        with self.assertRaises(ValueError):
            database.validate_reading(self.reading(vibration=-1))

    def test_database_migration_preserves_existing_readings(self):
        legacy = Path(self.temp_dir.name) / "legacy.db"
        connection = sqlite3.connect(legacy)
        connection.execute("CREATE TABLE sensor_readings(id INTEGER PRIMARY KEY, equipment_id TEXT NOT NULL, temperature REAL NOT NULL, vibration REAL NOT NULL, pressure REAL NOT NULL, timestamp TEXT NOT NULL)")
        connection.execute("INSERT INTO sensor_readings VALUES(1,'OLD-001',61,2,6,'2025-01-01T00:00:00')")
        connection.commit()
        connection.close()
        database.DB_PATH = legacy
        database.initialize_database()
        self.assertEqual(database.get_all_readings()[0]["equipment_id"], "OLD-001")
        self.assertEqual(database.get_dashboard_summary()["readings"], 1)

    def test_incident_deduplication_recovery_actions_and_notifications(self):
        anomaly = ai.detect_anomalies(100, 4, 6)
        _, created, _ = database.record_reading_and_incidents(
            self.reading(temperature=100), anomaly, recovered={"Temperatura": False})
        incident_id = created[0][0]
        _, created_again, _ = database.record_reading_and_incidents(
            self.reading(temperature=101, timestamp="2026-01-01T00:00:03+00:00"),
            ai.detect_anomalies(101, 4, 6), recovered={"Temperatura": False})
        self.assertEqual(created_again, [])
        self.assertEqual(len(database.get_all_incidents()), 1)

        for second in (6, 9):
            _, _, resolved = database.record_reading_and_incidents(
                self.reading(temperature=82, timestamp=f"2026-01-01T00:00:{second:02d}+00:00"),
                [], recovered={"Temperatura": True}, recovery_readings=3)
            self.assertEqual(resolved, [])
        _, _, resolved = database.record_reading_and_incidents(
            self.reading(temperature=82, timestamp="2026-01-01T00:00:12+00:00"),
            [], recovered={"Temperatura": True}, recovery_readings=3)
        self.assertEqual(resolved, [incident_id])
        self.assertEqual(database.get_incident(incident_id)["status"], "Resuelta")
        database.update_incident_status(incident_id, "En revisión")
        action_id = database.add_incident_action(incident_id, "Inspección visual", "Sin daños visibles", "Técnico")
        self.assertGreater(action_id, 0)
        notification_id = database.save_notification(incident_id, "aceptada_por_n8n", "HTTP 200", "n8n")
        self.assertGreater(notification_id, 0)
        self.assertEqual(database.get_incident_actions(incident_id)[0]["action"], "Inspección visual")
        self.assertEqual(database.get_all_notifications()[0]["status"], "aceptada_por_n8n")

    def test_mqtt_processing_is_independent_of_external_services(self):
        with patch.object(mqtt_client, "_queue_notification") as queue_notification:
            reading_id, created_ids, _ = mqtt_client.process_reading(self.reading(temperature=95))
            _, repeated_ids, _ = mqtt_client.process_reading(
                self.reading(temperature=96, timestamp="2026-01-01T00:00:03+00:00"))
        self.assertGreater(reading_id, 0)
        self.assertEqual(len(created_ids), 1)
        self.assertEqual(repeated_ids, [])
        self.assertEqual(queue_notification.call_count, 1)
        self.assertEqual(len(database.get_all_readings()), 2)
        pending = database.get_pending_notifications()
        self.assertEqual(len(pending), 1)
        self.assertEqual(json.loads(pending[0]["message"])["severidad"], "Alta")

    def test_severity_notification_routing_and_low_suppression(self):
        cases = ((85.5, "Baja"), (88, "Media"), (94, "Alta"), (103, "Crítica"))
        with patch.object(mqtt_client, "_queue_notification") as queue_notification:
            for index, (temperature, expected_severity) in enumerate(cases):
                data = self.reading(
                    temperature=temperature,
                    timestamp=f"2026-01-01T00:00:{index:02d}+00:00",
                )
                data["equipment_id"] = f"ROUTE-{expected_severity}"
                _, created_ids, _ = mqtt_client.process_reading(data)
                self.assertEqual(len(created_ids), 1)
                incident = next(
                    item for item in database.get_all_incidents()
                    if item["equipment_id"] == data["equipment_id"]
                )
                self.assertEqual(incident["severity"], expected_severity)

                matching_notifications = [
                    item for item in database.get_all_notifications()
                    if item["incident_id"] == incident["id"]
                ]
                if expected_severity == "Baja":
                    self.assertEqual(matching_notifications, [])
                else:
                    self.assertEqual(len(matching_notifications), 1)
                    payload = json.loads(matching_notifications[0]["message"])
                    self.assertEqual(payload["severidad"], expected_severity)
                    self.assertEqual(
                        payload,
                        mqtt_client._alert_payload(
                            data["equipment_id"],
                            ai.detect_anomalies(temperature, 4, 6)[0],
                            data["timestamp"],
                            payload["event_id"],
                        ),
                    )

        self.assertEqual(queue_notification.call_count, 3)
        self.assertEqual(len(database.get_all_incidents()), 4)
        self.assertEqual(len(database.get_all_notifications()), 3)

    def test_severity_test_dashboard_posts_test_payload_without_operational_writes(self):
        app = AppTest.from_file("app/main.py", default_timeout=20).run()
        test_option = next(
            option for option in app.sidebar.radio[0].options
            if "Pruebas de severidad" in option
        )
        app.sidebar.radio[0].set_value(test_option).run()
        self.assertFalse(app.exception)

        severity_box = next(item for item in app.selectbox if item.label == "Severidad")
        equipment_box = next(item for item in app.selectbox if item.label == "Equipo")
        self.assertEqual(
            [mqtt_client.build_test_alert_payload("MOTOR-001", value)["severidad"]
             for value in ("Baja", "Media", "Alta", "Crítica")],
            ["Baja", "Media", "Alta", "Crítica"],
        )

        response = Mock(status_code=200, text="accepted")
        response.raise_for_status = Mock()
        with patch("app.mqtt_client.requests.post", return_value=response) as post:
            for selected in ("Media", "Alta", "Crítica"):
                severity_box = next(item for item in app.selectbox if item.label == "Severidad")
                severity_box.set_value(selected).run()
                next(button for button in app.button if button.label == "Enviar alerta de prueba").click().run()
                self.assertFalse(app.exception)
                sent_payload = post.call_args.kwargs["json"]
                self.assertEqual(sent_payload["severidad"], selected)
                self.assertEqual(sent_payload["estado"], "Anomalia")
                self.assertEqual(sent_payload["es_prueba"], True)
                self.assertEqual(sent_payload["etiqueta"], "ALERTA DE PRUEBA")
                self.assertTrue(any("n8n aceptó" in item.value for item in app.success))
                self.assertTrue(any("no confirma" in item.value for item in app.warning))

            before_low = post.call_count
            severity_box = next(item for item in app.selectbox if item.label == "Severidad")
            severity_box.set_value("Baja").run()
            next(button for button in app.button if button.label == "Enviar alerta de prueba").click().run()
            self.assertEqual(post.call_count, before_low)
            self.assertTrue(any("Prueba Baja suprimida" in item.value for item in app.info))

        self.assertEqual(database.get_all_incidents(), [])
        self.assertEqual(database.get_all_notifications(), [])

    def test_active_incident_severity_changes_create_matching_notification_snapshots(self):
        data = self.reading(temperature=85.5)
        with patch.object(mqtt_client, "_queue_notification") as queue_notification:
            _, low_ids, _ = mqtt_client.process_reading(data)
            self.assertEqual(len(low_ids), 1)
            self.assertEqual(database.get_all_notifications(), [])

            data = self.reading(temperature=88, timestamp="2026-01-01T00:00:03+00:00")
            _, raised_ids, _ = mqtt_client.process_reading(data)
            self.assertEqual(raised_ids, low_ids)
            first = database.get_all_notifications()[0]
            self.assertEqual(json.loads(first["message"])["severidad"], "Media")
            self.assertIn("reading-2", json.loads(first["message"])["event_id"])

            data = self.reading(temperature=88, timestamp="2026-01-01T00:00:06+00:00")
            _, unchanged_ids, _ = mqtt_client.process_reading(data)
            self.assertEqual(unchanged_ids, [])
            self.assertEqual(len(database.get_all_notifications()), 1)

            data = self.reading(temperature=94, timestamp="2026-01-01T00:00:09+00:00")
            mqtt_client.process_reading(data)
            latest = database.get_all_notifications()[0]
            self.assertEqual(json.loads(latest["message"])["severidad"], "Alta")
            self.assertEqual(database.get_all_incidents()[0]["severity"], "Alta")

        self.assertEqual(queue_notification.call_count, 2)

    def test_invalid_mqtt_json_is_discarded(self):
        class Message:
            topic = "mineria/equipos/TEST-001/sensores"
            payload = b"not-json"

        mqtt_client.on_message(None, None, Message())
        self.assertEqual(database.get_all_readings(), [])

    def test_ollama_failure_keeps_confirmed_anomaly_summary(self):
        anomalies = ai.detect_anomalies(95, 4, 6)
        with patch.object(ai.requests, "post", side_effect=ai.requests.ConnectionError("offline")):
            result = ai.analyze_confirmed_anomalies("TEST-001", anomalies)
        self.assertIn("Temperatura: 95.0 °C", result)
        self.assertIn("no disponible", result)

    def test_historical_ai_prompt_includes_real_reading_and_original_severity(self):
        anomaly = ai.detect_anomalies(100, 4, 6)
        reading_data = {"id": 42, "timestamp": "2026-01-01T00:00:00+00:00",
                        "temperature": 100, "vibration": 4, "pressure": 6}
        prompt = ai.build_prompt("TEST-001", anomaly, reading_data)
        self.assertIn("ID 42", prompt)
        self.assertIn("Temperatura: 100", prompt)
        self.assertIn("severidad original de Python: Alta", prompt)
        self.assertIn("Causas posibles, Riesgos y Recomendaciones", prompt)

    def test_historical_ai_demonstration_uses_stored_anomaly_without_writes(self):
        database.save_sensor_reading(self.reading(timestamp="2026-01-01T00:00:00+00:00"))
        anomaly_data = self.reading(temperature=100, timestamp="2026-01-01T00:00:03+00:00")
        anomalies = ai.detect_anomalies(100, anomaly_data["vibration"], anomaly_data["pressure"])
        _, created, _ = database.record_reading_and_incidents(anomaly_data, anomalies)
        database.update_incident_status(created[0][0], "Resuelta")
        reading_count = len(database.get_all_readings())
        incident_count = len(database.get_all_incidents())
        notification_count = len(database.get_all_notifications())

        app = AppTest.from_file("app/main.py", default_timeout=20).run()
        ai_option = next(option for option in app.sidebar.radio[0].options if "Inteligencia artificial" in option)
        app.sidebar.radio[0].set_value(ai_option).run()
        app.checkbox[0].set_value(True).run()
        self.assertFalse(app.exception, [str(item.value) for item in app.exception])
        self.assertTrue(any("ANOMALÍA CONFIRMADA" in option for option in app.selectbox[1].options))
        self.assertTrue(any("Anomalía confirmada por Python" in item.value for item in app.success))

        response = type("Response", (), {
            "raise_for_status": lambda self: None,
            "json": lambda self: {"response": "## Resumen\nResumen breve\n## Causas posibles\nCausa posible\n## Riesgos\nRiesgo\n## Recomendaciones\nRevisar el equipo."},
        })()
        with patch.object(ai.requests, "post", return_value=response) as post:
            app.button[0].click().run()
        self.assertFalse(app.exception, [str(item.value) for item in app.exception])
        self.assertEqual(post.call_count, 1)
        self.assertTrue(any("Resumen breve" in item.value for item in app.markdown))
        app.run()
        self.assertFalse(app.exception, [str(item.value) for item in app.exception])
        self.assertTrue(any("Resumen breve" in item.value for item in app.markdown))
        prompt = post.call_args.kwargs["json"]["prompt"]
        self.assertIn("Temperatura: 100", prompt)
        self.assertIn("severidad original de Python: Alta", prompt)
        self.assertEqual(len(database.get_all_readings()), reading_count)
        self.assertEqual(len(database.get_all_incidents()), incident_count)
        self.assertEqual(len(database.get_all_notifications()), notification_count)
        self.assertEqual(database.get_all_incidents()[0]["status"], "Resuelta")

        app.checkbox[0].set_value(False).run()
        app.selectbox[1].select_index(1).run()
        self.assertFalse(app.exception, [str(item.value) for item in app.exception])
        self.assertEqual(len(app.button), 0)
        self.assertTrue(any("no tiene severidad asignada" in item.value for item in app.info))

    def _create_pending_notification(self):
        data = self.reading(temperature=100)
        anomalies = ai.detect_anomalies(data["temperature"], data["vibration"], data["pressure"])
        _, created, _ = database.record_reading_and_incidents(data, anomalies)
        incident_id, anomaly, notification_id = created[0]
        payload = json.loads(database.get_retryable_notifications(3)[0]["message"])
        return incident_id, anomaly, notification_id, payload

    def test_webhook_retry_history_payload_and_accepted_state(self):
        _, anomaly, notification_id, payload = self._create_pending_notification()
        expected_payload = mqtt_client._alert_payload(
            "TEST-001", anomaly, payload["timestamp"], payload["event_id"])
        self.assertEqual(payload, expected_payload)
        self.assertEqual(payload["estado"], "Anomalia")
        self.assertEqual(set(payload), {
            "equipo", "variable", "valor", "unidad", "umbral", "condicion",
            "severidad", "estado", "event_id", "timestamp",
        })
        responses = [
            (False, "HTTP 503", True),
            (False, "timeout", True),
            (True, "HTTP 200", False),
        ]
        with patch.object(mqtt_client, "MAX_WEBHOOK_ATTEMPTS", 3), \
                patch.object(mqtt_client, "RETRY_DELAY_SECONDS", 0), \
                patch.object(mqtt_client.time, "sleep") as sleep, \
                patch.object(mqtt_client, "send_alert_to_n8n", side_effect=responses) as send:
            self.assertTrue(mqtt_client._deliver_notification(notification_id, payload))
            self.assertEqual(send.call_count, 3)
            self.assertEqual(sleep.call_count, 2)
            self.assertFalse(mqtt_client._deliver_notification(notification_id, payload))
            self.assertEqual(send.call_count, 3)
        attempts = database.get_notification_attempts(notification_id)
        self.assertEqual([item["status"] for item in attempts],
                         ["error_webhook", "error_webhook", "aceptada_por_n8n"])
        self.assertEqual(database.get_all_notifications()[0]["status"], "aceptada_por_n8n")
        self.assertEqual(json.loads(database.get_all_notifications()[0]["message"]), payload)
        self.assertEqual(database.get_retryable_notifications(3), [])

    def test_permanent_webhook_error_is_not_retried(self):
        _, _, notification_id, payload = self._create_pending_notification()
        with patch.object(mqtt_client, "MAX_WEBHOOK_ATTEMPTS", 3), \
                patch.object(mqtt_client, "send_alert_to_n8n", return_value=(False, "HTTP 400", False)) as send:
            self.assertFalse(mqtt_client._deliver_notification(notification_id, payload))
        self.assertEqual(send.call_count, 1)
        self.assertEqual(database.get_all_notifications()[0]["status"], "error_webhook")
        self.assertEqual(database.get_retryable_notifications(3), [])
        self.assertEqual(len(database.get_notification_attempts(notification_id)), 1)

    def test_http_response_retry_classification(self):
        for status_code, expected_retryable, expected_accepted in (
                (200, False, True), (400, False, False), (408, True, False),
                (302, False, False), (429, True, False), (503, True, False)):
            response = requests.Response()
            response.status_code = status_code
            response.url = mqtt_client.N8N_WEBHOOK_URL
            with patch.object(mqtt_client.requests, "post", return_value=response):
                accepted, detail, retryable = mqtt_client.send_alert_to_n8n({"event_id": "test-id"})
            self.assertEqual((accepted, retryable), (expected_accepted, expected_retryable))
            self.assertIn(str(status_code), detail)
        with patch.object(mqtt_client.requests, "post", side_effect=requests.Timeout("timeout")):
            accepted, _, retryable = mqtt_client.send_alert_to_n8n({"event_id": "test-id"})
        self.assertFalse(accepted)
        self.assertTrue(retryable)

    def test_interrupted_attempt_is_recorded_and_retryable(self):
        _, _, notification_id, _ = self._create_pending_notification()
        self.assertEqual(database.begin_notification_attempt(notification_id, 3), 1)
        self.assertIsNone(database.begin_notification_attempt(notification_id, 3))
        self.assertEqual(database.recover_interrupted_notification_attempts(), 1)
        attempt = database.get_notification_attempts(notification_id)[0]
        self.assertEqual(attempt["status"], "interrumpido")
        self.assertEqual(attempt["retryable"], 1)
        self.assertEqual(len(database.get_retryable_notifications(3)), 1)

    def test_configuration_validation_rejects_impossible_bands(self):
        ai.validate_parameters()
        with self.assertRaises(ValueError):
            ai.validate_parameters(margins={"temperature": 2, "vibration": 0.5, "pressure": 2})
        with self.assertRaises(ValueError):
            ai.validate_parameters(severity_ratios=(0.2, 0.1, 0.4))
        with self.assertRaises(ValueError):
            ai.validate_parameters(thresholds={"temperature_max": 85, "vibration_max": 10,
                                               "pressure_min": 8, "pressure_max": 4})
        mqtt_client.validate_retry_parameters(3, 0)
        with self.assertRaises(ValueError):
            mqtt_client.validate_retry_parameters(0, 1)
        with self.assertRaises(ValueError):
            mqtt_client.validate_retry_parameters(3, float("nan"))

    def test_dashboard_all_sections_render_inside_auto_refresh_view(self):
        database.save_sensor_reading(self.reading(timestamp="2026-01-01T00:00:00+00:00"))
        incident_data = self.reading(temperature=100, timestamp="2026-01-01T00:00:03+00:00")
        anomalies = ai.detect_anomalies(100, incident_data["vibration"], incident_data["pressure"])
        database.record_reading_and_incidents(incident_data, anomalies)
        summary = database.get_dashboard_summary()
        self.assertEqual(summary["active"], summary["active_incidents"])
        self.assertEqual(summary["critical"], summary["critical_incidents"])
        self.assertEqual(summary["resolved"], summary["resolved_incidents"])

        app = AppTest.from_file("app/main.py", default_timeout=20).run()
        app.sidebar.toggle[0].set_value(True).run()
        self.assertFalse(app.exception, [str(item.value) for item in app.exception])
        for option in ("▦  Dashboard general", "⌁  Monitoreo IoT", "⚑  Gestión de incidencias",
                       "✦  Inteligencia artificial", "▤  Historial y estadísticas"):
            app.sidebar.radio[0].set_value(option).run()
            self.assertFalse(app.exception, (option, [str(item.value) for item in app.exception]))
        self.assertEqual(len(app.get("plotly_chart")), 7)
        app.sidebar.radio[0].set_value("⚑  Gestión de incidencias").run()
        detail_select = next(item for item in app.selectbox if item.label == "Detalle de incidencia")
        self.assertEqual(detail_select.options, ["#1 · TEST-001 · Temperatura · Alta"])

        ollama_response = Mock()
        ollama_response.json.return_value = {
            "response": "## Resumen\nAnálisis de prueba visible.\n## Causas posibles\nCausa probable."
        }
        with patch.object(ai.requests, "post", return_value=ollama_response) as ollama_post:
            next(button for button in app.button if button.label == "Analizar con IA").click().run()
        self.assertFalse(app.exception, [str(item.value) for item in app.exception])
        ollama_post.assert_called_once()
        self.assertTrue(any("Análisis de prueba visible" in item.value for item in app.markdown))

    def test_simulator_fleet_topics_and_controlled_anomaly_rate(self):
        equipment_ids = sensor_simulator.select_equipment_ids(None, None)
        self.assertEqual(equipment_ids, sensor_simulator.DEFAULT_EQUIPMENT_IDS)
        self.assertEqual(len(set(equipment_ids)), 5)
        self.assertEqual(sensor_simulator.select_equipment_ids("LEGACY-001"), ("LEGACY-001",))
        self.assertEqual(len(sensor_simulator.generate_cycle_data(0, equipment_ids, 20)), 5)

        cycle = sensor_simulator.generate_cycle_data(20, equipment_ids, 20)
        self.assertEqual(len({topic for topic, _ in cycle}), 5)
        self.assertTrue(all(topic == f"mineria/equipos/{data['equipment_id']}/sensores"
                            for topic, data in cycle))
        anomalies = [ai.detect_anomalies(data["temperature"], data["vibration"], data["pressure"])
                     for _, data in cycle]
        self.assertEqual(sum(bool(items) for items in anomalies), 1)
        self.assertTrue(all(item["severity"] != "Crítica" for items in anomalies for item in items))
        self.assertFalse(any(ai.detect_anomalies(data["temperature"], data["vibration"], data["pressure"])
                             for _, data in sensor_simulator.generate_cycle_data(20, equipment_ids, 0)))

    def test_simulator_generates_realistic_severity_mix_through_outbox(self):
        with patch.object(mqtt_client, "_queue_notification") as queue_notification:
            for event_number in range(10):
                batch = sensor_simulator.generate_cycle_data(
                    20 * (event_number + 1), sensor_simulator.DEFAULT_EQUIPMENT_IDS, 20,
                )
                anomalous = [data for _, data in batch if ai.detect_anomalies(
                    data["temperature"], data["vibration"], data["pressure"],
                )]
                self.assertEqual(len(anomalous), 1)
                mqtt_client.process_reading(anomalous[0])

        incidents = database.get_all_incidents()
        severity_counts = Counter(item["severity"] for item in incidents)
        self.assertEqual(severity_counts, {
            "Baja": 3, "Media": 3, "Alta": 2, "Crítica": 2,
        })
        self.assertEqual(len(database.get_all_notifications()), 7)
        self.assertEqual(queue_notification.call_count, 7)
        incident_by_id = {item["id"]: item for item in incidents}
        for notification in database.get_all_notifications():
            payload = json.loads(notification["message"])
            self.assertEqual(payload["severidad"], incident_by_id[notification["incident_id"]]["severity"])
            self.assertIn("reading-", payload["event_id"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
