"""Optional MQTT console monitor; it never stores readings or sends alerts."""

from __future__ import annotations

import json
import logging
import os

import paho.mqtt.client as mqtt

BROKER = os.getenv("MQTT_BROKER", "localhost")
PORT = int(os.getenv("MQTT_PORT", "1883"))
TOPIC = os.getenv("MQTT_TOPIC", "mineria/equipos/+/sensores")
logger = logging.getLogger("mining.mqtt_diagnostic")


def on_connect(client: mqtt.Client, userdata, flags, reason_code, properties=None) -> None:
    if int(reason_code) == 0:
        client.subscribe(TOPIC, qos=1)
        logger.info("Conectado; escucha de diagnóstico en %s", TOPIC)
    else:
        logger.error("Conexión rechazada: %s", reason_code)


def on_message(client: mqtt.Client, userdata, message) -> None:
    try:
        data = json.loads(message.payload.decode("utf-8"))
        logger.info("Lectura observada en %s: %s", message.topic, data)
    except (UnicodeDecodeError, json.JSONDecodeError):
        logger.warning("JSON inválido en %s", message.topic)


def main() -> None:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                             client_id=os.getenv("MQTT_DIAGNOSTIC_CLIENT_ID", "mining-diagnostic-monitor"))
    except AttributeError:
        client = mqtt.Client(client_id=os.getenv("MQTT_DIAGNOSTIC_CLIENT_ID", "mining-diagnostic-monitor"))
    if os.getenv("MQTT_USERNAME"):
        client.username_pw_set(os.getenv("MQTT_USERNAME"), os.getenv("MQTT_PASSWORD"))
    client.on_connect, client.on_message = on_connect, on_message
    try:
        client.connect(BROKER, PORT, keepalive=60)
        client.loop_forever(retry_first_connection=True)
    except KeyboardInterrupt:
        logger.info("Monitor de diagnóstico detenido")
    finally:
        client.disconnect()


if __name__ == "__main__":
    main()
