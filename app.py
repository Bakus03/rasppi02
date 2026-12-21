#!/usr/bin/env python3
"""Entrée principale API DLMS/MQTT pour le laboratoire Raspberry Pi.

- API REST et Socket.IO sur le port 5001 par défaut
- Un seul DLMSServiceManager partagé avec routes/dlms_routes.py
- MQTT conservé si les modules sont installés
- Surveillance limitée aux alias fixes /dev/optique_GS2E1..GS2E4
"""
import argparse
import atexit
import logging
import os
import threading
import time
from flask import Flask, jsonify, request
from flask_cors import CORS
from flask_socketio import SocketIO

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
logger = logging.getLogger("DLMSApp")
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
FIXED_OPTICAL_PORTS = [f"/dev/optique_GS2E{i}" for i in range(1, 5)]

app = Flask(__name__)
app.config["SECRET_KEY"] = os.getenv("SECRET_KEY", "dlms-secret-change-me")
CORS(app, resources={r"/api/*": {"origins": "*"}})
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading", logger=False, engineio_logger=False)
connections = {}

# MQTT reste facultatif : une panne MQTT ne doit pas empêcher le serveur DLMS de démarrer.
mqtt = compteur_mqtt = dispatch = None
_mqtt_available = False
try:
    from mqtt_client import MQTTClient
    from compteur_mqtt import CompteurMQTT
    from dispatch_manager import DispatchManager
    mqtt = MQTTClient()
    mqtt.connect()
    compteur_mqtt = CompteurMQTT(mqtt)
    compteur_mqtt.ecouter_commandes()
    dispatch = DispatchManager(compteur_mqtt)
    _mqtt_available = True
    logger.info("MQTT initialisé")
except Exception as exc:
    logger.warning("MQTT indisponible : %s", exc)

# Ne pas importer COMMAND_MAP ni passer dispatch_manager : ces éléments ne font pas
# partie de l'interface confirmée de DLMSServiceManager.
dlms_manager = None
_dlms_available = False
try:
    from dlms_service import DLMSServiceManager, set_socketio
    dlms_manager = DLMSServiceManager()
    set_socketio(socketio)
    _dlms_available = True
    logger.info("Gestionnaire DLMS réel initialisé")
except Exception as exc:
    logger.exception("Impossible d'initialiser le service DLMS : %s", exc)

class WorkerManager:
    """Diffuse périodiquement la présence des seuls alias optiques configurés."""
    def __init__(self, interval=5):
        self.interval = interval
        self._running = False
        self._thread = None

    def _ports(self):
        return [p for p in FIXED_OPTICAL_PORTS if os.path.exists(p)]

    def start(self):
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._run, daemon=True, name="WorkerManager")
        self._thread.start()
        logger.info("WorkerManager démarré (alias fixes uniquement)")

    def stop(self):
        self._running = False

    def _run(self):
        while self._running:
            try:
                socketio.emit("available_ports", {"ports": self._ports()})
            except Exception:
                logger.exception("Erreur WorkerManager")
            time.sleep(self.interval)

    def get_ports(self):
        return self._ports()

worker_manager = WorkerManager()

# Injecter l'instance unique dans les routes : aucune création de manager parallèle.
from routes.dlms_routes import register_routes, set_dlms_manager
if dlms_manager is not None:
    set_dlms_manager(dlms_manager)
register_routes(app, socketio, connections, worker_manager)

@app.route("/api/mqtt/test", methods=["GET"])
def mqtt_test():
    if not _mqtt_available:
        return jsonify({"success": False, "error": "MQTT non disponible"}), 503
    connected = mqtt.is_connected() if hasattr(mqtt, "is_connected") else True
    return jsonify({"success": True, "connected": connected})

@app.route("/api/compteur/<path:port>/simuler", methods=["POST"])
def simuler_compteur(port):
    if not _mqtt_available or compteur_mqtt is None:
        return jsonify({"success": False, "error": "MQTT non disponible"}), 503
    if port not in FIXED_OPTICAL_PORTS:
        return jsonify({"success": False, "error": "Port non autorisé"}), 400
    try:
        compteur_mqtt.simuler(port, request.get_json(silent=True) or {})
        return jsonify({"success": True})
    except Exception as exc:
        logger.exception("Erreur simulation MQTT")
        return jsonify({"success": False, "error": str(exc)}), 500

@socketio.on("connect")
def on_socket_connect():
    logger.info("Client Socket.IO connecté")
    socketio.emit("available_ports", {"ports": worker_manager.get_ports()})

@socketio.on("disconnect")
def on_socket_disconnect():
    logger.info("Client Socket.IO déconnecté")

def shutdown():
    worker_manager.stop()
    if dlms_manager is not None:
        close = getattr(dlms_manager, "shutdown", None)
        if callable(close):
            try:
                close()
            except Exception:
                logger.exception("Erreur arrêt DLMS")
    if mqtt is not None and _mqtt_available:
        try:
            mqtt.disconnect()
        except Exception:
            logger.exception("Erreur arrêt MQTT")

atexit.register(shutdown)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Serveur AMI/DLMS Raspberry Pi")
    parser.add_argument("--host", default=os.getenv("DLMS_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.getenv("DLMS_PORT", "5001")))
    parser.add_argument("--debug", action="store_true")
    parser.add_argument("--no-workers", action="store_true", help="Désactiver la diffusion périodique des ports")
    args = parser.parse_args()
    if not args.no_workers:
        worker_manager.start()
    ports = worker_manager.get_ports()
    logger.info("Alias optiques présents : %s", ports if ports else "aucun")
    logger.info("Démarrage API sur %s:%s (DLMS=%s, MQTT=%s)", args.host, args.port, _dlms_available, _mqtt_available)
    socketio.run(app, host=args.host, port=args.port, debug=args.debug, use_reloader=False, allow_unsafe_werkzeug=True)