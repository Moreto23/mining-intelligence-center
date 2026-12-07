"""Publish a small fleet of simulated assets through the existing MQTT topic scheme."""

from __future__ import annotations

import json
import logging
import os
import random
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

BROKER = os.getenv("MQTT_BROKER", "localhost")
PORT = int(os.getenv("MQTT_PORT", "1883"))
DEFAULT_EQUIPMENT_IDS = (
    "MOTOR-001", "MOTOR-002", "MOTOR-003", "BOMBA-001", "COMPRESOR-001",
)
SIMULATED_ANOMALY_DEVIATIONS = (
    0.015, 0.05, 0.12, 0.24, 0.16,
    0.025, 0.08, 0.22, 0.09, 0.02,
)
TEMPERATURE_MAX = float(os.getenv("TEMPERATURE_MAX", "85"))
VIBRATION_MAX = float(os.getenv("VIBRATION_MAX", "10"))
PRESSURE_MAX = float(os.getenv("PRESSURE_MAX", "8"))


def select_equipment_ids(single_equipment: str | None = None,
                         equipment_csv: str | None = None) -> tuple[str, ...]:
    """Use one explicitly configured legacy ID or the configured/default fleet."""
    if single_equipment and single_equipment.strip():
        equipment_ids = (single_equipment.strip(),)
    elif equipment_csv is not None:
        equipment_ids = tuple(item.strip() for item in equipment_csv.split(",") if item.strip())
    else:
        equipment_ids = DEFAULT_EQUIPMENT_IDS
    if not equipment_ids:
        raise ValueError("Configure al menos un identificador de equipo.")
    if len(set(equipment_ids)) != len(equipment_ids):
        raise ValueError("Los identificadores de equipos no pueden repetirse.")
    if any(len(item) > 100 or any(char in item for char in "/+#") for item in equipment_ids):
        raise ValueError("Cada identificador debe tener hasta 100 caracteres y no contener /, + o #.")
    return equipment_ids


EQUIPMENT_IDS = select_equipment_ids(
    os.getenv("EQUIPMENT_ID"), os.getenv("SIMULATED_EQUIPMENT_IDS"),
)
EQUIPMENT_ID = os.getenv("EQUIPMENT_ID", EQUIPMENT_IDS[0]).strip() or EQUIPMENT_IDS[0]
INTERVAL = max(0.2, float(os.getenv("SIMULATOR_INTERVAL", "3")))
ANOMALY_EVERY_CYCLES = int(os.getenv("SIMULATOR_ANOMALY_EVERY", "20"))
if ANOMALY_EVERY_CYCLES < 0:
    raise ValueError("SIMULATOR_ANOMALY_EVERY debe ser cero o un entero positivo.")
TOPIC_TEMPLATE = os.getenv("MQTT_PUBLISH_TOPIC", "mineria/equipos/{equipment_id}/sensores")


def topic_for(equipment_id: str, equipment_ids: tuple[str, ...] = EQUIPMENT_IDS) -> str:
    if "{equipment_id}" in TOPIC_TEMPLATE:
        return TOPIC_TEMPLATE.format(equipment_id=equipment_id)
    if len(equipment_ids) > 1:
        raise ValueError("MQTT_PUBLISH_TOPIC debe incluir {equipment_id} al publicar varios equipos.")
    return TOPIC_TEMPLATE


TOPIC = topic_for(EQUIPMENT_ID)
logger = logging.getLogger("mining.simulator")


def generate_sensor_data(equipment_id: str | None = None,
                         anomaly: str | None = None,
                         anomaly_deviation: float | None = None) -> dict[str, object]:
    """Generate an ordinary sample or one controlled demonstration anomaly."""
    if anomaly not in (None, "temperature", "vibration", "pressure"):
        raise ValueError("anomaly debe ser temperature, vibration, pressure o None.")
    if anomaly_deviation is not None and not 0 < anomaly_deviation < 1:
        raise ValueError("anomaly_deviation debe estar entre 0 y 1.")
    data: dict[str, object] = {
        "equipment_id": equipment_id or EQUIPMENT_ID,
        "temperature": round(random.uniform(60, 80), 2),
        "vibration": round(random.uniform(2, 9), 2),
        "pressure": round(random.uniform(4.5, 7.5), 2),
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    deviation = anomaly_deviation if anomaly_deviation is not None else 0.05
    deviation = max(0.001, deviation + random.uniform(-0.004, 0.004))
    if anomaly == "temperature":
        data["temperature"] = round(
            TEMPERATURE_MAX + deviation * max(abs(TEMPERATURE_MAX), 1.0), 2,
        )
    elif anomaly == "vibration":
        data["vibration"] = round(
            VIBRATION_MAX + deviation * max(abs(VIBRATION_MAX), 1.0), 2,
        )
    elif anomaly == "pressure":
        data["pressure"] = round(
            PRESSURE_MAX + deviation * max(abs(PRESSURE_MAX), 1.0), 2,
        )
    return data


def generate_cycle_data(cycle: int, equipment_ids: tuple[str, ...] = EQUIPMENT_IDS,
                        anomaly_every: int = ANOMALY_EVERY_CYCLES) -> list[tuple[str, dict[str, object]]]:
    """Build one publish batch; at most one asset has one controlled anomaly."""
    if not equipment_ids:
        raise ValueError("La flota simulada debe contener al menos un equipo.")
    if anomaly_every < 0:
        raise ValueError("anomaly_every debe ser cero o positivo.")
    target_equipment = None
    target_variable = None
    target_deviation = None
    if anomaly_every and cycle > 0 and cycle % anomaly_every == 0:
        event_number = cycle // anomaly_every - 1
        target_equipment = event_number % len(equipment_ids)
        variables = ("temperature", "vibration", "pressure")
        target_variable = variables[(event_number // len(equipment_ids)) % len(variables)]
        target_deviation = SIMULATED_ANOMALY_DEVIATIONS[
            event_number % len(SIMULATED_ANOMALY_DEVIATIONS)
        ]
    return [
        (topic_for(equipment_id, equipment_ids),
         generate_sensor_data(equipment_id,
                              target_variable if index == target_equipment else None,
                              target_deviation if index == target_equipment else None))
        for index, equipment_id in enumerate(equipment_ids)
    ]


def main() -> None:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                             client_id=os.getenv("MQTT_SIMULATOR_CLIENT_ID", "mining-sensor-simulator"))
    except AttributeError:
        client = mqtt.Client(client_id=os.getenv("MQTT_SIMULATOR_CLIENT_ID", "mining-sensor-simulator"))
    if os.getenv("MQTT_USERNAME"):
        client.username_pw_set(os.getenv("MQTT_USERNAME"), os.getenv("MQTT_PASSWORD"))
    logger.info("Conectando a %s:%s; equipos: %s", BROKER, PORT, ", ".join(EQUIPMENT_IDS))
    try:
        client.connect(BROKER, PORT, keepalive=60)
        client.loop_start()
        cycle = 0
        while True:
            for topic, sensor_data in generate_cycle_data(cycle):
                result = client.publish(topic, json.dumps(sensor_data), qos=1)
                if result.rc != mqtt.MQTT_ERR_SUCCESS:
                    logger.error("Publicación rechazada (%s) en %s", result.rc, topic)
                else:
                    logger.info("Lectura publicada en %s: %s", topic, sensor_data)
            cycle += 1
            time.sleep(INTERVAL)
    except KeyboardInterrupt:
        logger.info("Simulación detenida")
    except Exception:
        logger.exception("Fallo en el simulador MQTT")
        raise
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
