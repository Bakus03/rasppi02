"""
config.py
Configuration centralisée du serveur DLMS.
Modifiez ce fichier selon votre environnement.
"""
import os

# ─── Serveur ─────────────────────────────────────────────────────────────────
HOST  = os.environ.get("DLMS_HOST",  "0.0.0.0")
PORT  = int(os.environ.get("DLMS_PORT", 5000))
DEBUG = os.environ.get("DLMS_DEBUG", "false").lower() == "true"

# ─── Sécurité Flask ──────────────────────────────────────────────────────────
SECRET_KEY = os.environ.get("DLMS_SECRET", "dlms-console-secret-2025")

# ─── CORS ────────────────────────────────────────────────────────────────────
CORS_ORIGINS = os.environ.get(
    "DLMS_CORS_ORIGINS",
    "http://localhost:3000,http://localhost:5173,http://localhost:8081"
).split(",")

# ─── Connexions parallèles ───────────────────────────────────────────────────
MAX_PARALLEL_CONNECTIONS = int(os.environ.get("DLMS_MAX_PARALLEL", 5))
CONNECTION_TIMEOUT       = int(os.environ.get("DLMS_CONN_TIMEOUT", 30))  # secondes

# ─── Ports série ─────────────────────────────────────────────────────────────
# Laisser vide pour auto-détection
DEFAULT_PORT     = os.environ.get("DLMS_DEFAULT_PORT", "")
PORT_SCAN_BAUD   = 300
PORT_SCAN_TIMEOUT = 2  # secondes

# ─── DLMS / COSEM ────────────────────────────────────────────────────────────
DEFAULT_CLIENT_ADDRESS    = 1     # 1 pour GMAC, 16 pour lecture anonyme
DEFAULT_SERVER_ADDRESS    = 1
DEFAULT_INV_COUNTER_LN    = "0.0.43.1.0.255"
DEFAULT_BREAKER_OBIS      = "0.0.96.3.10.255"
READER_WAIT_TIME_MS       = 15000  # timeout par trame HDLC (ms)
IC_INCREMENT              = 2      # IC lu + IC_INCREMENT = IC utilisé pour GMAC

# ─── WebSocket ───────────────────────────────────────────────────────────────
WS_PING_TIMEOUT  = 60   # secondes
WS_PING_INTERVAL = 25   # secondes

# ─── Fichiers persistants ────────────────────────────────────────────────────
# (plus d'associations compteur <-> port persistantes : tout est lu en direct sur les ports)

# ─── Workers ─────────────────────────────────────────────────────────────────
WORKER_SCAN_INTERVAL = 10  # secondes entre chaque scan de ports

# ─── Logging ─────────────────────────────────────────────────────────────────
LOG_LEVEL  = os.environ.get("DLMS_LOG_LEVEL", "INFO")
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(name)s — %(message)s"

# ─── Résumé (affiché au démarrage) ───────────────────────────────────────────
def print_config():
    print(f"""
  Configuration DLMS Console
  ─────────────────────────────────────────
  Serveur          : http://{HOST}:{PORT}/
  Debug            : {DEBUG}
  Max connexions   : {MAX_PARALLEL_CONNECTIONS}
  Timeout connexion: {CONNECTION_TIMEOUT}s
  Port par défaut  : {DEFAULT_PORT or 'auto-détection'}
  IC increment     : +{IC_INCREMENT}
  Associations     : {ASSOCIATIONS_FILE}
  ─────────────────────────────────────────
""")

# ─── Identification par n° de série / découverte (meter_registry.py) ─────────
REGISTRY_FILE       = os.environ.get("DLMS_REGISTRY_FILE") or None  # None = cache mémoire (rien de persistant)
SCAN_MAX_WORKERS    = 8      # ports sondés en parallèle
PROBE_IDENT_TIMEOUT = 2.0    # s : attente de la réponse Mode-E "/?!" (port sans compteur = 2 s)
PROBE_FRAME_TIMEOUT = 4.0    # s : attente MAX d'UNE trame SNRM/AARQ (rendue dès qu'elle est complète)
PROBE_READ_TIMEOUT  = 5.0    # s : attente MAX GET IC / GET SERIAL
MODE_E_ACK_DELAY    = 0.5    # s : ACK -> changement de vitesse (valeur d'origine)
POST_BAUD_DELAY     = 1.0    # s : après changement de vitesse (valeur d'origine ; descendre à 0.5 une fois stable)
IDENT_SETTLE        = 0.3    # s : pause entre la réponse "/?!" et l'ACK
SNRM_ATTEMPTS       = 2      # essais du SNRM avant d'abandonner
AARQ_ATTEMPTS       = 2      # essais de l'AARQ public avant d'abandonner
PROBE_RETRY_SETTLE  = 3.0    # s : pause avant le 2e essai (le compteur doit quitter la session HDLC)
PROBE_RETRY_IDENT_ATTEMPTS = 3  # nb de "/?!" lors du 2e essai
