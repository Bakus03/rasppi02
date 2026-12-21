import os
import json
import logging
from compteur_mqtt import CompteurMQTT

logger = logging.getLogger(__name__)

class DispatchManager:
    def __init__(self, compteur_mqtt: CompteurMQTT):
        self.compteur_mqtt = compteur_mqtt

        # Tous les hubs et leurs ports raspberry
        self.HUBS = {
            "GS2E1": os.getenv("COMPTEUR_1_PORT", "/dev/optique_GS2E1"),
            "GS2E2": os.getenv("COMPTEUR_2_PORT", "/dev/optique_GS2E2"),
            "GS2E3": os.getenv("COMPTEUR_3_PORT", "/dev/optique_GS2E3"),
            "GS2E4": os.getenv("COMPTEUR_4_PORT", "/dev/optique_GS2E4"),
        }

    def dispatcher_donnees(self, port_raspberry: str, port_hub: str, donnees: dict):
        """
        Reçoit les données brutes et dispatche
        vers le bon topic MQTT automatiquement
        """
        try:
            logger.info(f"Dispatch données → {port_raspberry} Port Hub {port_hub}")
            self.compteur_mqtt.publier_donnees(port_raspberry, port_hub, donnees)
        except Exception as e:
            logger.error(f"Erreur dispatch données: {e}")

    def envoyer_commande(self, port_raspberry: str, port_hub: str, commande: dict):
        """
        Envoyer une commande vers UN compteur précis
        en spécifiant le port raspberry + port hub
        """
        try:
            logger.info(f"📤 Envoi commande → {port_raspberry} Port Hub {port_hub}")
            self.compteur_mqtt.publier_commande(port_raspberry, port_hub, commande)
        except Exception as e:
            logger.error(f"Erreur envoi commande: {e}")

    def envoyer_commande_hub(self, port_raspberry: str, commande: dict, nb_ports: int):
        """
        Envoyer la même commande à TOUS les compteurs
        d'un hub précis
        """
        try:
            for port_hub in range(1, nb_ports + 1):
                self.compteur_mqtt.publier_commande(
                    port_raspberry,
                    str(port_hub),
                    commande
                )
            logger.info(f"📤 Commande envoyée à tous les compteurs du hub {port_raspberry}")
        except Exception as e:
            logger.error(f"Erreur envoi commande hub: {e}")

    def envoyer_commande_tous(self, commande: dict, nb_ports_par_hub: int):
        """
        Envoyer la même commande à TOUS
        les compteurs de TOUS les hubs
        """
        try:
            for hub_nom, port_raspberry in self.HUBS.items():
                for port_hub in range(1, nb_ports_par_hub + 1):
                    self.compteur_mqtt.publier_commande(
                        port_raspberry,
                        str(port_hub),
                        commande
                    )
            logger.info("📤 Commande envoyée à TOUS les compteurs")
        except Exception as e:
            logger.error(f"Erreur envoi commande tous: {e}")

    def publier_status(self, port_raspberry: str, port_hub: str, connecte: bool):
        """Publier le statut d'un compteur"""
        try:
            self.compteur_mqtt.publier_status(port_raspberry, port_hub, connecte)
        except Exception as e:
            logger.error(f"Erreur publication status: {e}")