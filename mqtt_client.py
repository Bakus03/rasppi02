import paho.mqtt.client as mqtt
import json
import logging
import os
from dotenv import load_dotenv

# Charger le fichier .env
load_dotenv()

logger = logging.getLogger(__name__)

class MQTTClient:
    def __init__(self):
        # ✅ Lire depuis le .env automatiquement
        self.broker   = os.getenv("MQTT_BROKER", "localhost")
        self.port     = int(os.getenv("MQTT_PORT", 1883))
        username      = os.getenv("MQTT_USERNAME")
        password      = os.getenv("MQTT_PASSWORD")

        self.client = mqtt.Client()

        if username and password:
            self.client.username_pw_set(username, password)

        self.client.on_connect    = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message    = self._on_message
        self.connected = False

    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            self.connected = True
            logger.info("MQTT connecté!")
        else:
            logger.error(f" Échec connexion MQTT, code: {rc}")

    def _on_disconnect(self, client, userdata, rc):
        self.connected = False
        logger.warning("MQTT déconnecté")

    def _on_message(self, client, userdata, msg):
        logger.info(f" {msg.topic}: {msg.payload.decode('utf-8')}")

    def connect(self):
        try:
            self.client.connect(self.broker, self.port, 60)
            self.client.loop_start()
        except Exception as e:
            logger.error(f"Erreur connexion MQTT: {e}")

    def disconnect(self):
        self.client.loop_stop()
        self.client.disconnect()

    def publish(self, topic, data):
        payload = json.dumps(data) if isinstance(data, dict) else str(data)
        self.client.publish(topic, payload)

    def subscribe(self, topic, callback=None):
        self.client.subscribe(topic)
        if callback:
            self.client.message_callback_add(topic, callback)