import os
import json
import logging
from mqtt_client import MQTTClient

logger = logging.getLogger(__name__)

class CompteurMQTT:
    def __init__(self, mqtt_client: MQTTClient):
        self.mqtt = mqtt_client
        self.TOPIC_BASE = os.getenv("MQTT_TOPIC_BASE", "labo/compteur")

        # Table de correspondance
        # port_raspberry + port_physique_hub → numéro compteur
        self.PORT_MAP = {
    # ============================================================
    # Ports directs Raspberry Pi
    # ============================================================
    ("optique_GS2E1", "direct"): "CPT_GS2E1",
    ("optique_GS2E2", "direct"): "CPT_GS2E2",
    ("optique_GS2E3", "direct"): "CPT_GS2E3",
    ("optique_GS2E4", "direct"): "CPT_GS2E4",

    # ============================================================
    # Hub USB branché sur optique_GS2E1
    # ============================================================
    ("optique_GS2E1_CPT1", "hubGS2E1"): "CPT_GS2E1_CPT1",
    ("optique_GS2E1_CPT2", "hubGS2E1"): "CPT_GS2E1_CPT2",
    ("optique_GS2E1_CPT3", "hubGS2E1"): "CPT_GS2E1_CPT3",
    ("optique_GS2E1_CPT4", "hubGS2E1"): "CPT_GS2E1_CPT4",

    # ============================================================
    # Hub USB branché sur optique_GS2E2
    # ============================================================
    ("optique_GS2E2_CPT1", "hubGS2E2"): "CPT_GS2E2_CPT1",
    ("optique_GS2E2_CPT2", "hubGS2E2"): "CPT_GS2E2_CPT2",
    ("optique_GS2E2_CPT3", "hubGS2E2"): "CPT_GS2E2_CPT3",
    ("optique_GS2E2_CPT4", "hubGS2E2"): "CPT_GS2E2_CPT4",

    # ============================================================
    # Hub USB branché sur optique_GS2E3
    # ============================================================
    ("optique_GS2E3_CPT1", "hubGS2E3"): "CPT_GS2E3_CPT1",
    ("optique_GS2E3_CPT2", "hubGS2E3"): "CPT_GS2E3_CPT2",
    ("optique_GS2E3_CPT3", "hubGS2E3"): "CPT_GS2E3_CPT3",
    ("optique_GS2E3_CPT4", "hubGS2E3"): "CPT_GS2E3_CPT4",

    # ============================================================
    # Hub USB branché sur optique_GS2E4
    # ============================================================
    ("optique_GS2E4_CPT1", "hubGS2E4"): "CPT_GS2E4_CPT1",
    ("optique_GS2E4_CPT2", "hubGS2E4"): "CPT_GS2E4_CPT2",
    ("optique_GS2E4_CPT3", "hubGS2E4"): "CPT_GS2E4_CPT3",
    ("optique_GS2E4_CPT4", "hubGS2E4"): "CPT_GS2E4_CPT4",
}
    def get_id_compteur(self, port_raspberry: str, port_hub: str) -> str:
        """Retrouve l'ID du compteur depuis le port raspberry + port hub"""
        cle = (port_raspberry, port_hub)
        return self.PORT_MAP.get(cle, "INCONNU")

    def publier_donnees(self, port_raspberry: str, port_hub: str, donnees: dict):
        """Publier les données reçues d'un compteur"""
        id_compteur = self.get_id_compteur(port_raspberry, port_hub)
        topic = f"{self.TOPIC_BASE}/{id_compteur}/donnees"

        payload = {
            "id_compteur": id_compteur,
            "hub": port_raspberry,
            "port_hub": port_hub,
            "donnees": donnees
        }

        self.mqtt.publish(topic, payload)
        logger.info(f"📤 Données publiées → {topic}")

    def publier_commande(self, port_raspberry: str, port_hub: str, commande: dict):
        """Envoyer une commande vers un compteur précis"""
        id_compteur = self.get_id_compteur(port_raspberry, port_hub)
        topic = f"{self.TOPIC_BASE}/{id_compteur}/commande"

        payload = {
            "id_compteur": id_compteur,
            "hub": port_raspberry,
            "port_hub": port_hub,
            "commande": commande
        }

        self.mqtt.publish(topic, payload)
        logger.info(f"📨 Commande envoyée → {topic}")

    def publier_status(self, port_raspberry: str, port_hub: str, connecte: bool):
        """Publier le statut de connexion d'un compteur"""
        id_compteur = self.get_id_compteur(port_raspberry, port_hub)
        topic = f"{self.TOPIC_BASE}/{id_compteur}/status"

        payload = {
            "id_compteur": id_compteur,
            "hub": port_raspberry,
            "port_hub": port_hub,
            "connecte": connecte
        }

        self.mqtt.publish(topic, payload)
        logger.info(f" Status → {topic}: {'✅' if connecte else '❌'}")

    def ecouter_commandes(self):
        """S'abonner à tous les topics de commandes"""
        topic = f"{self.TOPIC_BASE}/+/commande"
        self.mqtt.subscribe(topic, self._on_commande_recue)
        logger.info(f"👂 Écoute commandes sur {topic}")

    def _on_commande_recue(self, client, userdata, msg):
        """Callback quand une commande est reçue"""
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
            id_compteur = payload.get("id_compteur")
            commande = payload.get("commande")
            logger.info(f"📥 Commande reçue pour {id_compteur}: {commande}")
        except Exception as e:
            logger.error(f"Erreur lecture commande: {e}")