# dlms_service.py - Service DLMS pour la lecture globale rapide.
# Version corrigée : 
# - Mode bulk : utilisation des timeouts normaux (READ_WAIT_TIME) pour éviter les échecs systématiques.
# - Normalisation robuste des valeurs (strip, détection des chaînes vides).
# - Retour success=False pour les valeurs vides ou non supportées.
# - Exclusions de classes lourdes et attributs lents (avec persistance).
# - Ajout de clear_slow_attrs pour réinitialiser le cache.
# - CORRECTIF AFFICHAGE : décodage des bytearray/bytes en texte lisible
#   (au lieu d'afficher littéralement "bytearray(b'...')").

import serial
import time
import os
import json
import binascii
import threading
import logging
from typing import Dict, List, Optional, Any
from datetime import datetime
import re
from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError

from gurux_dlms.enums import InterfaceType, Authentication, Security, DataType, MethodAccessMode
from gurux_dlms import GXByteBuffer, GXReplyData
import gurux_dlms.objects as gx_objects
from gurux_dlms import GXDateTime
from gurux_common import TimeoutException

from serial_wrapper import PySerialWrapper
from secure_client import GXDLMSSecureClient2
from dlms_reader import GXDLMSReader
from port_detector import SerialPortDetector
import meter_registry as mreg
from meter_registry import norm_serial, same_serial

# Référence vers le gestionnaire : permet à une connexion de connaître les ports
# déjà occupés (pour ne JAMAIS sonder le port d'un autre compteur en service).
_manager_ref = None
def _busy_ports() -> set:
    return _manager_ref.busy_ports() if _manager_ref else set()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("DLMSService")
logger.setLevel(logging.DEBUG)

# ─── SocketIO ──────────────────────────────────────────────────────────────
_socketio = None
def set_socketio(sio):
    global _socketio
    _socketio = sio

def _emit(event: str, data: dict):
    global _socketio
    if _socketio:
        try:
            _socketio.emit(event, data)
        except Exception:
            pass

def emit_hdlc_frame(direction: str, frame_str: str, worker_id: str = None):
    _emit("hdlc_frame", {"direction": direction, "frame": frame_str, "timestamp": time.strftime("%H:%M:%S"), "worker_id": worker_id})

def emit_discovered_object(obj: dict, meter_id: str, current: int, total: int, worker_id: str = None):
    _emit("discovered_object", {"object": obj, "meter_id": meter_id, "progress": {"current": current, "total": total}, "worker_id": worker_id})

def emit_scan_started(meter_id: str, total: int, worker_id: str = None):
    _emit("scan_started", {"meter_id": meter_id, "total": total, "worker_id": worker_id})

def emit_scan_completed(meter_id: str, total_count: int, worker_id: str = None):
    _emit("scan_completed", {"meter_id": meter_id, "totalCount": total_count, "worker_id": worker_id})

def emit_read_progress(meter_id: str, current: int, total: int, result: dict, worker_id: str = None):
    _emit("read_progress", {"meter_id": meter_id, "current": current, "total": total, "result": result, "worker_id": worker_id})

def emit_connection_status(meter_id: str, port: str, connected: bool, position: int = None, numero_serie: str = None, worker_id: str = None):
    _emit("connection_status", {"meter_id": meter_id, "port": port, "connected": connected, "position": position, "numero_serie": numero_serie, "worker_id": worker_id, "timestamp": time.strftime("%H:%M:%S")})

def emit_available_ports(ports: List[Dict]):
    _emit("available_ports", {"ports": ports, "timestamp": time.strftime("%H:%M:%S")})

# ─── Constantes ──────────────────────────────────────────────────────────────
BREAKER_OBIS = "0.0.96.3.10.255"
CLOCK_OBIS_DEFAULT = "0.0.1.0.0.255"
KEEP_ALIVE_INTERVAL = 20
MAX_PARALLEL_READS = 5
READ_TIMEOUT = 15

CONNECT_WAIT_TIME = 60000   # 60s
READ_WAIT_TIME = 5000       # 5s pour une lecture normale (GET)
DISCONNECT_WAIT_TIME = 2000  # 2s max pour le DISC à la déconnexion
# Les timeouts bulk sont désormais alignés sur les timeouts normaux
BULK_READ_WAIT_TIME = READ_WAIT_TIME   # 5s
BULK_SERIAL_TIMEOUT = None  # Pas de timeout spécifique, on utilise celui de la media
BULK_HARD_TIMEOUT_S = None  # Désactivé, on utilise le timeout normal

SLOW_READ_THRESHOLD_S = 4.0  # seuil de lenteur
BULK_BATCH_SIZE = 10        # attributs lus par requête GET-with-list (lecture globale)
BULK_MAX_CONSEC_TIMEOUTS = 3  # abandon de la lecture globale si le compteur ne répond plus
POST_PROBE_DELAY = 20.0      # pause entre la sonde (IC + n° série) et la session GMAC

BULK_EXCLUDED_CLASSES = {
    "PROFILE_GENERIC", "SCRIPT_TABLE", "SCHEDULE", "ACTIVITY_CALENDAR",
    "SPECIAL_DAYS_TABLE", "ASSOCIATION_LOGICAL_NAME", "ASSOCIATION_SHORT_NAME",
    "IMAGE_TRANSFER", "REGISTER_TABLE", "SAP_ASSIGNMENT",
    "REGISTER_MONITOR", "SINGLE_ACTION_SCHEDULE",
}

SLOW_ATTRS_FILE = "slow_obis_attrs.json"

def _load_slow_attrs() -> set:
    if os.path.exists(SLOW_ATTRS_FILE):
        try:
            with open(SLOW_ATTRS_FILE) as f:
                return set(tuple(x) for x in json.load(f))
        except Exception:
            return set()
    return set()

def _save_slow_attrs(attrs: set):
    try:
        with open(SLOW_ATTRS_FILE, "w") as f:
            json.dump([list(a) for a in attrs], f)
    except Exception:
        pass

_UNSUPPORTED_ATTRS: set = set()

# ─── Mapping ──────────────────────────────────────────────────────────────────
OBJECT_TYPE_NAMES = {
    0: "None", 1: "Data", 3: "Register", 4: "Extended Register",
    5: "Demand Register", 6: "Register Activation", 7: "Profile Generic",
    8: "Utility Tables", 9: "Script Table", 10: "Schedule",
    11: "Special Days Table", 12: "Association SN", 15: "Association LN",
    17: "SAP Assignment", 18: "Image Transfer", 19: "IEC Local Port Setup",
    20: "Activity Calendar", 21: "Register Monitor", 22: "Single Action Schedule",
    23: "IEC HDLC Setup", 24: "IEC Twisted Pair Setup", 40: "NTP Setup",
    41: "TCP/UDP Setup", 42: "IPv4 Setup", 43: "MAC Address Setup",
    45: "GPRS Setup", 47: "GSM Diagnostic", 48: "Security Setup",
    64: "Push Setup", 70: "Disconnect Control", 71: "Limiter",
    72: "M-Bus Client", 111: "Account", 112: "Credit", 113: "Charge",
    115: "Token Gateway",
    108: "Proprietary_108",
    118: "Proprietary_118",
    128: "Proprietary_128",
}

CLASS_NAME_MAP = {
    "DATA": "GXDLMSData",
    "CLOCK": "GXDLMSClock",
    "REGISTER": "GXDLMSRegister",
    "EXTENDED_REGISTER": "GXDLMSExtendedRegister",
    "DEMAND_REGISTER": "GXDLMSDemandRegister",
    "REGISTER_ACTIVATION": "GXDLMSRegisterActivation",
    "PROFILE_GENERIC": "GXDLMSProfileGeneric",
    "SCRIPT_TABLE": "GXDLMSScriptTable",
    "SCHEDULE": "GXDLMSSchedule",
    "SPECIAL_DAYS_TABLE": "GXDLMSSpecialDaysTable",
    "ASSOCIATION_SHORT_NAME": "GXDLMSAssociationShortName",
    "ASSOCIATION_LOGICAL_NAME": "GXDLMSAssociationLogicalName",
    "SAP_ASSIGNMENT": "GXDLMSSapAssignment",
    "IMAGE_TRANSFER": "GXDLMSImageTransfer",
    "IEC_LOCAL_PORT_SETUP": "GXDLMSIECLocalPortSetup",
    "ACTIVITY_CALENDAR": "GXDLMSActivityCalendar",
    "REGISTER_TABLE": "GXDLMSRegisterTable",
    "ACTION_SCHEDULE": "GXDLMSActionSchedule",
    "IEC_HDLC_SETUP": "GXDLMSHdlcSetup",
    "IEC_TCP_SETUP": "GXDLMSTcpSetup",
    "IEC_IP_SETUP": "GXDLMSIPSetup",
    "PPP_SETUP": "GXDLMSPppSetup",
    "GPRS_MODEM_SETUP": "GXDLMSGprsModemSetup",
    "SMTP_SETUP": "GXDLMSSmtpSetup",
    "GSM_DIAGNOSTIC": "GXDLMSGsmDiagnostic",
    "SECURITY_SETUP": "GXDLMSSecuritySetup",
    "AUTO_CONNECT": "GXDLMSAutoConnect",
    "AUTO_ANSWER": "GXDLMSAutoAnswer",
    "PUSH_SETUP": "GXDLMSPushSetup",
    "G3_PLC_MAC_LAYER_COUNTERS": "GXDLMSG3PlcMacLayerCounters",
    "G3_PLC_MAC_SETUP": "GXDLMSG3PlcMacSetup",
    "G3_PLC_6LOWPAN": "GXDLMSG3Plc6LoWPAN",
    "STATUS_MAPPING": "GXDLMSStatusMapping",
    "PRIME_NB_OFDM_PLC_MAC_SETUP": "GXDLMSPrimeNbOfdmPlcMacSetup",
    "PRIME_NB_OFDM_PLC_MAC_COUNTERS": "GXDLMSPrimeNbOfdmPlcMacCounters",
    "PRIME_NB_OFDM_PLC_PHYSICAL_LAYER_COUNTERS": "GXDLMSPrimeNbOfdmPlcPhysicalLayerCounters",
    "PRIME_NB_OFDM_PLC_SYSTEM_MANAGEMENT": "GXDLMSPrimeNbOfdmPlcSystemManagement",
    "REGISTER_MONITOR": "GXDLMSRegisterMonitor",
    "SINGLE_ACTION_SCHEDULE": "GXDLMSSingleActionSchedule",
    "DISCONNECT_CONTROL": "GXDLMSDisconnectControl",
    "LIMITER": "GXDLMSLimiter",
    "MBUS_CLIENT": "GXDLMSMBusClient",
    "ACCOUNT": "GXDLMSAccount",
    "CREDIT": "GXDLMSCredit",
    "CHARGE": "GXDLMSCharge",
    "TOKEN": "GXDLMSToken",
    "SECURITY_SETUP_V2": "GXDLMSSecuritySetupV2",
    "PARAMETER_MONITOR": "GXDLMSParameterMonitor",
    "ZIGBEE_SAS_STARTUP": "GXDLMSZigBeeSasStartup",
    "ZIGBEE_SAS_JOIN": "GXDLMSZigBeeSasJoin",
    "ZIGBEE_SAS_APS_FRAGMENTATION": "GXDLMSZigBeeSasApsFragmentation",
    "UTILITY_TABLES": "GXDLMSUtilityTables",
    "MODEM_CONFIGURATION": "GXDLMSModemConfiguration",
    "COMPACT_DATA": "GXDLMSCompactData",
    "ARBITRATOR": "GXDLMSArbitrator",
    "FUNCTION_CONTROL": "GXDLMSFunctionControl",
    "ARRAY_MANAGER": "GXDLMSArrayManager",
    "PROPRIETARY_108": "GXDLMSData",
    "PROPRIETARY_118": "GXDLMSData",
    "PROPRIETARY_128": "GXDLMSData",
}

_CLASSE_TO_GURUX = {}
for cosem_class, gx_class_name in CLASS_NAME_MAP.items():
    gx_class = getattr(gx_objects, gx_class_name, None)
    _CLASSE_TO_GURUX[cosem_class] = gx_class if gx_class is not None else gx_objects.GXDLMSData

_ATTR_MAP_BY_CLASS_NAME = {
    "GXDLMSData": {2: "value"},
    "GXDLMSClock": {
        2: "time", 3: "timeZone", 4: "status",
        5: "begin", 6: "end", 7: "deviation",
        8: "enabled", 9: "clockBase",
    },
    "GXDLMSRegister": {2: "value", 3: "scaler"},
    "GXDLMSExtendedRegister": {2: "value", 3: "scaler", 4: "captureTime"},
    "GXDLMSDemandRegister": {
        2: "currentAverageValue", 3: "lastAverageValue", 4: "scaler",
        5: "status", 6: "captureTime", 7: "startTimeCurrent",
        8: "period", 9: "numberOfPeriods",
    },
    "GXDLMSCredit": {
        2: "currentCreditAmount", 3: "type", 4: "priority",
        5: "warningThreshold", 6: "limit", 7: "creditConfiguration",
        8: "status", 9: "presetCreditAmount",
        10: "creditAvailableThreshold", 11: "period",
    },
    "GXDLMSDisconnectControl": {
        2: "outputState", 3: "controlState", 4: "controlMode",
    },
    "GXDLMSActivityCalendar": {
        2: "calendar_entries",
    },
    "GXDLMSAssociationLogicalName": {
        2: "association_state",
    },
    "GXDLMSScriptTable": {
        2: "scripts",
    },
    "GXDLMSProfileGeneric": {
        2: "buffer",
        3: "capture_period",
        4: "sort_method",
        5: "sort_order",
        6: "sort_object",
        7: "entries_in_use",
        8: "profile_entries",
    },
    "GXDLMSPushSetup": {
        2: "push_object_list",
    },
    "GXDLMSRegisterActivation": {
        2: "register_assignment",
    },
    "GXDLMSImageTransfer": {
        2: "image_block_size",
        3: "image_transferred_blocks",
        4: "image_first_not_transferred_block",
        5: "image_activation_time",
    },
    "GXDLMSSapAssignment": {
        2: "sap_assignment_list",
    },
    "GXDLMSSpecialDaysTable": {
        2: "special_days",
    },
    "GXDLMSLimiter": {
        2: "monitored_value",
    },
    "GXDLMSCharge": {
        2: "total_amount_paid",
    },
    "GXDLMSHdlcSetup": {
        2: "hdlc_setup",
    },
    "GXDLMSRegisterTable": {
        2: "value",
    },
    "GXDLMSSchedule": {
        2: "schedule",
    },
    "GXDLMSActionSchedule": {
        2: "actions",
    },
    "GXDLMSAutoConnect": {
        2: "auto_connect",
    },
    "GXDLMSAutoAnswer": {
        2: "auto_answer",
    },
    "GXDLMSTcpSetup": {
        2: "tcp_setup",
    },
    "GXDLMSIPSetup": {
        2: "ip_setup",
    },
    "GXDLMSPppSetup": {
        2: "ppp_setup",
    },
    "GXDLMSGprsModemSetup": {
        2: "gprs_modem_setup",
    },
    "GXDLMSSmtpSetup": {
        2: "smtp_setup",
    },
    "GXDLMSGsmDiagnostic": {
        2: "gsm_diagnostic",
    },
    "GXDLMSSecuritySetup": {
        2: "security_setup",
    },
}

ATTR_NAME_MAP = {}
for class_name, attr_dict in _ATTR_MAP_BY_CLASS_NAME.items():
    gx_class = getattr(gx_objects, class_name, None)
    if gx_class is not None:
        ATTR_NAME_MAP[gx_class] = attr_dict

WRITABLE_ATTRS = {
    "GXDLMSClock": {2, 3, 5, 6, 7, 8},
    "GXDLMSRegister": {2},
    "GXDLMSExtendedRegister": {2},
    "GXDLMSDemandRegister": {8, 9},
    "GXDLMSDisconnectControl": {2, 3, 4},
    "GXDLMSCredit": {4, 5, 6, 7, 9, 10, 11},
    "GXDLMSCharge": {5, 6},
    "GXDLMSToken": {2},
    "GXDLMSLimiter": {3, 4, 5, 6, 7},
    "GXDLMSAccount": {8},
    "GXDLMSImageTransfer": {2, 3, 4, 5},
    "GXDLMSRegisterActivation": {2},
    "GXDLMSScriptTable": {2},
    "GXDLMSSchedule": {2},
    "GXDLMSActionSchedule": {2},
    "GXDLMSSpecialDaysTable": {2},
    "GXDLMSActivityCalendar": {2},
    "GXDLMSRegisterTable": {2},
    "GXDLMSAssociationLogicalName": {2},
    "GXDLMSAssociationShortName": {2},
    "GXDLMSSapAssignment": {2},
    "GXDLMSIECLocalPortSetup": {2},
    "GXDLMSIEC_HDLC_SETUP": {2},
    "GXDLMSIEC_TCP_SETUP": {2},
    "GXDLMSIEC_IP_SETUP": {2},
    "GXDLMSPPP_SETUP": {2},
    "GXDLMSGPRS_MODEM_SETUP": {2},
    "GXDLMSSMTP_SETUP": {2},
    "GXDLMSGSM_DIAGNOSTIC": {2},
    "GXDLMSSECURITY_SETUP": {2},
    "GXDLMSPushSetup": {2},
    "GXDLMSAutoConnect": {2},
    "GXDLMSAutoAnswer": {2},
    "GXDLMSModemConfiguration": {2},
}

# ─── HDLCTrace ───────────────────────────────────────────────────────────────
class HDLCTrace:
    def __init__(self, worker_id: str = None):
        self.frames = []
        self.worker_id = worker_id

    def add_frame(self, direction: str, data: bytes):
        ts = time.strftime("%H:%M:%S")
        hex_str = " ".join(f"{b:02X}" for b in data)
        frame = f"{direction}: {ts}    {hex_str}"
        self.frames.append(frame)
        print(frame)
        emit_hdlc_frame(direction, frame, self.worker_id)

    def get_frames(self):
        return self.frames.copy()

    def clear(self):
        self.frames = []

# ─── MeterConnection ─────────────────────────────────────────────────────────
class MeterConnection:
    def __init__(self, meter_id: str, port: str,
                 system_title: str, block_cipher_key: str,
                 auth_key: str, inv_counter_ln: str = "0.0.43.1.0.255",
                 worker_id: str = None, expected_serial: str = None):
        self.meter_id = meter_id
        self.expected_serial = norm_serial(expected_serial)
        self._probe_error = None
        if not port:
            raise ValueError("Le port est obligatoire.")
        self.port = port
        if not system_title or not block_cipher_key or not auth_key:
            raise ValueError("systemTitle, blockCipherKey et authKey sont obligatoires")
        self.system_title = system_title
        self.block_cipher_key = block_cipher_key
        self.auth_key = auth_key
        self.inv_counter_ln = inv_counter_ln
        self.worker_id = worker_id
        self.hdlc_trace = HDLCTrace(worker_id)
        self.numero_serie = None
        self._objects_cache = []
        self._attr_cache = {}
        self.media = None
        self.client = None
        self.reader = None
        self.connected = False
        self.inv_counter = None
        self.breaker_obis = BREAKER_OBIS
        self.clock_obis = CLOCK_OBIS_DEFAULT
        self._keep_alive_running = False
        self._keep_alive_thread = None
        # Utilisation de RLock pour permettre les acquisitions réentrantes
        self._read_lock = threading.RLock()
        self._error_count = {}
        self._slow_attrs: set = _load_slow_attrs()

    def is_connected(self) -> bool:
        return self.connected and self.media is not None and self.media.isOpen()

    def quick_check_connection(self) -> bool:
        if not self.is_connected():
            return False
        try:
            with self._read_lock:
                obj = gx_objects.GXDLMSData("0.0.96.1.0.255")
                self.reader.read(obj, 2)
            return True
        except Exception:
            self.connected = False
            return False

    def _flush_input(self, media):
        try:
            if hasattr(media, 'reset_input_buffer'):
                media.reset_input_buffer()
            elif hasattr(media, 'flushInput'):
                media.flushInput()
            elif hasattr(media, '_serial'):
                if hasattr(media._serial, 'reset_input_buffer'):
                    media._serial.reset_input_buffer()
                elif hasattr(media._serial, 'flushInput'):
                    media._serial.flushInput()
        except Exception:
            pass

    def _send_with_retry(self, media, trame, nb_essais=2, delai_entre=3,
                          fenetre_lecture=4, description="") -> bytes:
        for essai in range(1, nb_essais + 1):
            self._flush_input(media)
            media.write(trame)
            buf = bytearray()
            start = time.time()
            while time.time() - start < fenetre_lecture:
                if media.inWaiting() > 0:
                    buf.extend(media.read(media.inWaiting()))
                time.sleep(0.05)
            if buf:
                return bytes(buf)
            if essai < nb_essais:
                time.sleep(delai_entre)
        return b""

    def _send_mode_e_identification(self, media, nb_essais=1) -> bytes:
        for attempt in range(1, nb_essais + 1):
            self._flush_input(media)
            media.write(b"/?!\r\n")
            time.sleep(0.3)
            buf = bytearray()
            start = time.time()
            while time.time() - start < 3.0:
                if media.inWaiting() > 0:
                    buf.extend(media.read(media.inWaiting()))
                time.sleep(0.05)
            if buf:
                return bytes(buf)
            if attempt < nb_essais:
                time.sleep(3)
        return b""

    def _read_ic_mode_e(self) -> Optional[int]:
        """Lit l'Invocation Counter ET le n° de série via la sonde publique
        (trames lues dès qu'elles sont complètes — pas d'attente fixe)."""
        logger.info(f"[{self.meter_id}] Lecture IC + n° de série sur {self.port}…")
        info = mreg.probe_with_retry(self.port, want_ic=True)
        if info.get("success"):
            self.numero_serie = norm_serial(info.get("meter_serial"))
            self._probe_error = None
            logger.info(f"[{self.meter_id}] {self.port} -> n° série {self.numero_serie}, "
                        f"IC={info.get('invocation_counter')} ({info.get('duration_s')}s)")
            return info["invocation_counter"]
        self._probe_error = info.get("error")
        logger.warning(f"[{self.meter_id}] Lecture IC échouée sur {self.port}: {self._probe_error}")
        return None

    def _open_gmac_session(self, next_ic: int):
        """Établit la session DLMS Mode-E/HDLC/GMAC avec journalisation des étapes."""
        stage = "initialisation du port série"

        try:
            self.media = PySerialWrapper(self.port)
            self.media.hdlc_trace = self.hdlc_trace
            self.media.baudRate = 300
            self.media.dataBits = 7
            self.media.parity = serial.PARITY_EVEN
            self.media.stopBits = serial.STOPBITS_ONE
            self.media.timeout = 6
            self.media.open()
            self.media.resetSynchronousBuffer()

            stage = "identification Mode-E"
            logger.info("[%s] Étape : %s", self.meter_id, stage)
            resp = self._send_mode_e_identification(self.media, nb_essais=3)
            if not resp or len(resp) < 5:
                raise RuntimeError("Pas de réponse Mode-E pour GMAC")

            baud_char = chr(resp[4])
            baud_map = {"0": 300, "1": 600, "2": 1200, "3": 2400,
                        "4": 4800, "5": 9600, "6": 19200}
            if baud_char not in baud_map:
                raise RuntimeError(
                    f"Caractère de débit Mode-E non reconnu : {baud_char!r}; réponse={resp!r}"
                )
            bitrate = baud_map[baud_char]

            stage = "changement de débit Mode-E"
            ack = bytearray([0x06, ord("2"), ord(baud_char), ord("2"), 13, 10])
            self.media.write(ack)
            time.sleep(mreg.ACK_DELAY)
            self.media.baudRate = bitrate
            self.media.dataBits = 8
            self.media.parity = serial.PARITY_NONE
            self.media.stopBits = serial.STOPBITS_ONE
            self.media.timeout = 6
            time.sleep(mreg.POST_BAUD_DELAY)
            # Cycle close/open pour forcer l'application des paramètres USB-série
            self.media.serial.close()
            time.sleep(0.2)
            self.media.serial.open()
            time.sleep(0.3)
            logger.info("[%s] Débit série configuré : %s bauds", self.meter_id, bitrate)

            stage = "validation des paramètres GMAC"
            if not all((self.system_title, self.block_cipher_key, self.auth_key)):
                raise ValueError("systemTitle, blockCipherKey et authKey sont obligatoires")

            try:
                # Les valeurs attendues sont des chaînes hexadécimales sans préfixe 0x.
                system_title = GXByteBuffer.hexToBytes(str(self.system_title).replace(" ", ""))
                auth_key = GXByteBuffer.hexToBytes(str(self.auth_key).replace(" ", ""))
                block_key = GXByteBuffer.hexToBytes(str(self.block_cipher_key).replace(" ", ""))
            except Exception as exc:
                raise ValueError(
                    "Les paramètres GMAC doivent être des chaînes hexadécimales valides, sans préfixe 0x"
                ) from exc

            if len(system_title) != 8:
                raise ValueError(
                    f"systemTitle doit faire 8 octets (16 caractères hexadécimaux); longueur reçue={len(system_title)} octets"
                )
            if len(auth_key) != 16 or len(block_key) != 16:
                raise ValueError(
                    "authKey et blockCipherKey doivent faire chacun 16 octets (32 caractères hexadécimaux) pour AES-128"
                )

            stage = "initialisation du client DLMS"
            self.client = GXDLMSSecureClient2(
                useLogicalNameReferencing=True,
                clientAddress=1,
                serverAddress=1,
                forAuthentication=Authentication.HIGH_GMAC,
                password=None,
                interfaceType=InterfaceType.HDLC_WITH_MODE_E,
            )
            self.client.ciphering.security = Security.AUTHENTICATION_ENCRYPTION
            self.client.ciphering.systemTitle = system_title
            self.client.ciphering.authenticationKey = auth_key
            self.client.ciphering.blockCipherKey = block_key
            self.client.ciphering.invocationCounter = int(next_ic)
            self.reader = GXDLMSReader(self.client, self.media, None, None)
            self.reader.waitTime = CONNECT_WAIT_TIME
            reply = GXReplyData()

            stage = "négociation HDLC SNRM/UA"
            logger.info("[%s] Étape : %s", self.meter_id, stage)
            snrm = self.client.snrmRequest()
            if not snrm:
                raise RuntimeError("Le client DLMS n'a généré aucune trame SNRM")
            self.reader.readDLMSPacket(snrm, reply)
            # La UA est dans reply.data (GXByteBuffer) — on vérifie juste que readDLMSPacket
            # a bien reçu quelque chose (pas d'exception levée) sans inspecter les octets internes.
            logger.info("[%s] Réponse UA reçue", self.meter_id)
            self.client.parseUAResponse(reply.data)

            stage = "association DLMS AARQ/AARE"
            logger.info("[%s] Étape : %s", self.meter_id, stage)
            reply.clear()
            aarq = self.client.aarqRequest()
            if not aarq:
                raise RuntimeError("Le client DLMS n'a généré aucune requête AARQ")
            self.reader.readDataBlock(aarq, reply)
            aare_buffer = getattr(reply, "data", None)
            aare_bytes = bytes(getattr(aare_buffer, "data", b"")) if aare_buffer is not None else b""
            logger.info("[%s] Réponse AARE brute (hex) : %s", self.meter_id, aare_bytes.hex(" "))
            try:
                self.client.parseAareResponse(reply.data)
            except Exception:
                logger.exception("[%s] Rejet ou erreur lors du traitement AARE", self.meter_id)
                raise
            logger.info("[%s] Association AARE acceptée", self.meter_id)

            if self.client.authentication > Authentication.LOW:
                stage = "association applicative GMAC"
                logger.info("[%s] Étape : %s", self.meter_id, stage)
                frames = self.client.getApplicationAssociationRequest()
                if not frames:
                    raise RuntimeError("Aucune trame de demande d'association applicative générée")
                for index, frame in enumerate(frames, start=1):
                    reply.clear()
                    logger.info("[%s] Envoi trame d'association %d/%d", self.meter_id, index, len(frames))
                    self.reader.readDLMSPacket(frame, reply)
                try:
                    self.client.parseApplicationAssociationResponse(reply.data)
                except Exception:
                    logger.exception("[%s] Échec de l'association applicative GMAC", self.meter_id)
                    raise
                logger.info("[%s] Association applicative GMAC acceptée", self.meter_id)

            self.reader.waitTime = READ_WAIT_TIME
            logger.info("[%s] Session DLMS établie avec succès", self.meter_id)

        except Exception as exc:
            logger.exception(
                "[%s] Échec de connexion à l'étape : %s — %s",
                getattr(self, "meter_id", "compteur"), stage, exc
            )
            media = getattr(self, "media", None)
            if media:
                try:
                    media.close()
                except Exception:
                    logger.warning("[%s] Impossible de fermer le port après l'échec", getattr(self, "meter_id", "compteur"))
            self.media = None
            self.reader = None
            self.client = None
            self.connected = False
            raise

    def connect(self, expected_serial: str = None) -> Dict:
        expected = norm_serial(expected_serial) or self.expected_serial
        logger.info(f"[{self.meter_id}] Connexion sur {self.port}"
                    f"{' (attendu n° ' + expected + ')' if expected else ''}…")
        t0 = time.time()
        try:
            self.inv_counter = self._read_ic_mode_e()
            if self.inv_counter is None:
                return self._conn_error(Exception(self._probe_error or
                                                   "Impossible de lire l'Invocation Counter"))
            # ── Vérification d'identité : le compteur branché sur ce port est-il le bon ? ──
            if self.numero_serie:
                mreg.registry.update(self.numero_serie, self.port)
            if expected and not same_serial(self.numero_serie, expected):
                msg = (f"Mauvais compteur sur {self.port} : n° {self.numero_serie} "
                       f"(attendu : {expected})")
                logger.error(f"[{self.meter_id}] {msg}")
                return {"meter_id": self.meter_id, "success": False, "error": msg,
                        "error_code": "WRONG_METER", "port": self.port,
                        "found_serial": self.numero_serie, "expected_serial": expected}
            logger.info(f"[{self.meter_id}] IC={self.inv_counter}")
            time.sleep(POST_PROBE_DELAY)
            try:
                self._open_gmac_session(self.inv_counter + 2)
            except Exception as e:
                if self.media:
                    try:
                        self.media.close()
                    except Exception:
                        pass
                return self._conn_error(e)

            self.connected = True
            self._start_keep_alive()
            elapsed = time.time() - t0
            logger.info(f"[{self.meter_id}] Connecté en {elapsed:.1f}s")
            emit_connection_status(self.meter_id, self.port, True,
                                   numero_serie=self.numero_serie,
                                   worker_id=self.worker_id)
            return {
                "meter_id": self.meter_id,
                "success": True,
                "message": f"Connexion établie en {elapsed:.1f}s",
                "invocation_counter": self.inv_counter,
                "port": self.port,
                "numero_serie": self.numero_serie,
            }
        except Exception as e:
            self.connected = False
            if self.media and self.media.isOpen():
                self.media.close()
            return self._conn_error(e)

    def _conn_error(self, e: Exception) -> Dict:
        msg = str(e)
        if "Failed to receive reply" in msg or "timeout" in msg.lower():
            msg = "Le compteur ne répond pas"
        elif "could not open port" in msg.lower():
            msg = f"Impossible d'ouvrir le port {self.port}"
        elif "authentication" in msg.lower():
            msg = "Erreur d'authentification GMAC"
        logger.error(f"[{self.meter_id}] Erreur : {msg}")
        return {"meter_id": self.meter_id, "success": False, "error": msg, "port": self.port}

    def _start_keep_alive(self):
        if self._keep_alive_running:
            return
        self._keep_alive_running = True
        self._keep_alive_thread = threading.Thread(target=self._keep_alive_loop, daemon=True)
        self._keep_alive_thread.start()

    def _stop_keep_alive(self):
        self._keep_alive_running = False
        if self._keep_alive_thread:
            self._keep_alive_thread.join(timeout=2)

    def _keep_alive_loop(self):
        while self._keep_alive_running and self.connected:
            try:
                time.sleep(KEEP_ALIVE_INTERVAL)
                if not self.connected:
                    break
                self.read_single({
                    "codeObis": "0.0.96.1.0.255",
                    "classe": "DATA",
                    "attrIndex": 2
                }, capture_hdlc=False)
            except Exception:
                self.connected = False
                break

    def _reconnect(self, _retry: bool = True) -> bool:
        logger.info(f"[{self.meter_id}] Tentative de reconnexion...")
        known = self.expected_serial or self.numero_serie
        try:
            if self.media and self.media.isOpen():
                self.media.close()
            inv_counter = self._read_ic_mode_e()
            if inv_counter is None and known and _retry:
                # le compteur a peut-être changé de port (USB ré-énuméré)
                new_port = mreg.resolve_port(known, _busy_ports() - {self.port})
                if new_port and new_port != self.port:
                    logger.info(f"[{self.meter_id}] compteur {known} retrouvé sur {new_port}")
                    self.port = new_port
                    return self._reconnect(_retry=False)
            if inv_counter is None:
                return False
            if known and not same_serial(self.numero_serie, known):
                logger.error(f"[{self.meter_id}] Reconnexion annulée : le port {self.port} "
                             f"répond avec le compteur {self.numero_serie} (attendu {known})")
                mreg.registry.update(self.numero_serie, self.port)
                if _retry:
                    new_port = mreg.resolve_port(known, _busy_ports() - {self.port})
                    if new_port and new_port != self.port:
                        self.port = new_port
                        return self._reconnect(_retry=False)
                return False
            self.inv_counter = inv_counter
            time.sleep(POST_PROBE_DELAY)
            self._open_gmac_session(inv_counter + 2)
            self.connected = True
            logger.info(f"[{self.meter_id}] Reconnexion réussie")
            return True
        except Exception as e:
            logger.error(f"[{self.meter_id}] Échec reconnexion: {e}")
            return False

    def disconnect(self) -> Dict:
        """Déconnexion RAPIDE : le DISC est tenté au mieux (2 s, un seul essai) ; le port est
        fermé quoi qu'il arrive. Ne bloque jamais sur une lecture en cours ni sur un compteur muet."""
        self.connected = False            # fait sortir immédiatement les lectures en cours
        self._stop_keep_alive()
        error = None
        got_lock = self._read_lock.acquire(timeout=3)
        try:
            if got_lock and self.reader and self.client:
                try:
                    self.reader.waitTime = DISCONNECT_WAIT_TIME
                    self.reader.maxRetries = 1
                    reply = GXReplyData()
                    self.reader.readDLMSPacket(self.client.disconnectRequest(), reply)
                except Exception as e:
                    error = str(e)
                    logger.info(f"[{self.meter_id}] DISC sans réponse (ignoré) : {e}")
        finally:
            if got_lock:
                self._read_lock.release()
            emit_connection_status(self.meter_id, self.port, False,
                                   worker_id=self.worker_id)
            if self.media and self.media.isOpen():
                try:
                    self.media.close()
                except Exception as e:
                    logger.warning(f"[{self.meter_id}] Erreur fermeture media: {e}")
            self.media = None
            self.client = None
            self.reader = None
            logger.info(f"[{self.meter_id}] Déconnecté (port fermé)")
        # Un échec du DISC n'est pas une erreur pour l'utilisateur : le compteur est déconnecté.
        return {
            "meter_id": self.meter_id,
            "success": True,
            "message": "Compteur déconnecté",
            "port": self.port,
            "numero_serie": self.numero_serie,
        }

    def _unit_str(self, code: int) -> str:
        UNITS = {
            0: "", 1: "an", 6: "min", 7: "s", 9: "°C", 17: "A", 18: "V",
            19: "VA", 20: "W", 21: "Wh", 22: "VAr", 23: "VArh", 24: "Hz",
            27: "C", 30: "Ω", 41: "Pa", 43: "J", 49: "kWh", 50: "kvarh",
            51: "kW", 52: "kvar", 53: "kVA",
        }
        return UNITS.get(code, "")

    def _bytes_to_string(self, value) -> str:
        """
        CORRECTIF AFFICHAGE :
        Décode un bytes/bytearray en texte lisible au lieu de renvoyer
        littéralement "bytearray(b'...')".
        - Si le contenu est du texte ASCII imprimable (identifiants firmware,
          numéros de série, etc.), on renvoie le texte décodé (sans les
          octets nuls de fin \\x00 souvent présents en fin de chaîne DLMS).
        - Sinon (signatures binaires, timestamps bruts, etc.), on renvoie
          une chaîne hexadécimale, bien plus lisible qu'un repr Python.
        """
        try:
            raw = bytes(value)
        except Exception:
            return str(value)

        try:
            decoded = raw.decode("ascii", errors="ignore").rstrip("\x00").strip()
        except Exception:
            decoded = ""

        if decoded and decoded.isprintable():
            return decoded

        try:
            return raw.hex().upper()
        except Exception:
            return str(value)

    def _value_to_string(self, value, depth=0) -> str:
        if value is None:
            return "null"
        if isinstance(value, (str, int, float, bool)):
            return str(value)
        if isinstance(value, (bytes, bytearray)):
            # CORRECTIF : décodage lisible au lieu de "bytearray(b'...')"
            return self._bytes_to_string(value)
        if hasattr(value, "value") and hasattr(value, "getDateTime"):
            try:
                dt = value.getDateTime()
                return dt.strftime("%Y-%m-%d %H:%M:%S")
            except Exception:
                return str(value)
        if hasattr(value, "value"):
            return self._value_to_string(value.value, depth + 1)
        if isinstance(value, (list, tuple)):
            if depth > 5:
                return "[...]"
            if len(value) == 0:
                return "[]"
            return "[" + ", ".join(self._value_to_string(v, depth + 1) for v in value) + "]"
        if isinstance(value, dict):
            if depth > 5:
                return "{...}"
            return "{" + ", ".join(f"{k}: {self._value_to_string(v, depth + 1)}" for k, v in value.items()) + "}"
        if hasattr(value, "getValues"):
            try:
                vals = value.getValues()
                return self._value_to_string(vals, depth + 1)
            except Exception:
                pass
        if hasattr(value, "__dict__"):
            try:
                d = {}
                for k, v in value.__dict__.items():
                    if not k.startswith("_"):
                        d[k] = self._value_to_string(v, depth + 1)
                return str(d)
            except Exception:
                return repr(value)
        try:
            return str(value)
        except Exception:
            return repr(value)

    def _get_gurux_class(self, class_name: str):
        class_name_upper = class_name.upper()
        return _CLASSE_TO_GURUX.get(class_name_upper, gx_objects.GXDLMSData)

    def _get_attr_name(self, gx_class, attr_index: int) -> Optional[str]:
        attr_map = ATTR_NAME_MAP.get(gx_class, {})
        return attr_map.get(attr_index)

    def _is_attr_supported(self, obis: str, attr_index: int) -> bool:
        return (obis, attr_index) not in _UNSUPPORTED_ATTRS

    def _mark_unsupported(self, obis: str, attr_index: int):
        _UNSUPPORTED_ATTRS.add((obis, attr_index))
        logger.debug(f"[{self.meter_id}] Attribut non supporté: {obis}[{attr_index}]")

    def _read_by_type(self, obis: str, class_name: str, attr_index: int = 2) -> tuple:
        if not self._is_attr_supported(obis, attr_index):
            return None, False

        # Pour les OBIS 0.0.16.*, on force DATA (tables de registres)
        if obis.startswith("0.0.16."):
            try:
                gx_class = gx_objects.GXDLMSData
                obj = gx_class(obis)
                if attr_index == 1:
                    return obis, True
                with self._read_lock:
                    self.reader.read(obj, attr_index)
                value = getattr(obj, "value", None)
                if value is not None:
                    return self._value_to_string(value), True
                return "[]", True
            except Exception as e:
                logger.debug(f"[{self.meter_id}] Erreur lecture {obis}[{attr_index}] avec DATA: {e}")
                return "[]", True

        # Classes à essayer (fallback)
        if class_name.upper() == "REGISTER_TABLE":
            classes_to_try = ["REGISTER_TABLE", "REGISTER", "EXTENDED_REGISTER", "DATA"]
        elif class_name.upper() == "PROFILE_GENERIC":
            classes_to_try = ["PROFILE_GENERIC", "DATA"]
        elif class_name.upper() == "SCRIPT_TABLE":
            classes_to_try = ["SCRIPT_TABLE", "DATA"]
        elif class_name.upper() == "LIMITER":
            classes_to_try = ["LIMITER", "DATA"]
        else:
            classes_to_try = [class_name, "DATA"]

        for cls in classes_to_try:
            try:
                gx_class = self._get_gurux_class(cls)
                obj = gx_class(obis)
                if attr_index == 1:
                    return obis, True
                with self._read_lock:
                    self.reader.read(obj, attr_index)
                value = None
                attr_name = self._get_attr_name(gx_class, attr_index)
                if attr_name and hasattr(obj, attr_name):
                    value = getattr(obj, attr_name)
                    logger.debug(f"[{self.meter_id}] {obis}[{attr_index}] via attr_name '{attr_name}' (cls={cls}) -> {value}")
                elif hasattr(obj, "value"):
                    value = obj.value
                    logger.debug(f"[{self.meter_id}] {obis}[{attr_index}] via obj.value (cls={cls}) -> {value}")
                else:
                    try:
                        values = obj.getValues()
                        if values:
                            logger.debug(f"[{self.meter_id}] {obis}[{attr_index}] getValues() (cls={cls}) -> {values}")
                            if len(values) > attr_index:
                                value = values[attr_index]
                            elif len(values) >= attr_index:
                                value = values[attr_index - 1]
                    except Exception as e:
                        logger.debug(f"[{self.meter_id}] getValues() (cls={cls}) failed: {e}")

                if value is not None:
                    value_str = self._value_to_string(value)
                    if gx_class is gx_objects.GXDLMSRegister and attr_index == 2:
                        unit = self._unit_str(getattr(obj, "unit", 0))
                        if value_str:
                            return f"{value_str} {unit}".strip(), True
                        return None, True
                    return value_str, True
                else:
                    if cls == "DATA":
                        return "null", True
            except Exception as e:
                error_msg = str(e).lower()
                if class_name.upper() == "PROFILE_GENERIC" and (
                    "read capture objects first" in error_msg or
                    "temporary failure" in error_msg or
                    "access error" in error_msg
                ):
                    try:
                        gx_class = self._get_gurux_class("PROFILE_GENERIC")
                        obj = gx_class(obis)
                        with self._read_lock:
                            self.reader.read(obj, 7)
                        if hasattr(obj, "entries_in_use"):
                            entries = obj.entries_in_use
                            logger.info(f"[{self.meter_id}] {obis} entries_in_use = {entries}")
                            return f"{{'entries_in_use': {entries}, 'error': '{str(e)}'}}", True
                    except Exception as e2:
                        logger.debug(f"[{self.meter_id}] Fallback attr 7 failed: {e2}")
                    return f"{{'error': '{str(e)}'}}", True

                if "undefined" in error_msg or "not found" in error_msg or "unknown" in error_msg:
                    logger.debug(f"[{self.meter_id}] Échec avec classe {cls}, tentative fallback...")
                    continue
                else:
                    if "timeout" in error_msg or "ne répond pas" in error_msg:
                        key = (obis, attr_index)
                        self._error_count[key] = self._error_count.get(key, 0) + 1
                        if self._error_count[key] >= 5:
                            self._mark_unsupported(obis, attr_index)
                    return None, False

        logger.warning(f"[{self.meter_id}] OBIS {obis}[{attr_index}] non trouvé")
        return None, False

    # ─── Lecture d'une commande (CORRECTION : pas de timeouts bulk spéciaux) ───
    def read_single(self, command: Dict, capture_hdlc: bool = True, bulk_mode: bool = False) -> Dict:
        if not self.is_connected():
            if self._reconnect():
                logger.info(f"[{self.meter_id}] Reconnexion réussie")
            else:
                return {"meter_id": self.meter_id, "command_id": command.get("id"),
                        "code_obis": command.get("codeObis"), "success": False,
                        "error": "Non connecté", "port": self.port}

        obis = command["codeObis"]
        classe = command.get("classe", "DATA")
        attr_index = int(command.get("attrIndex", 2))

        if bulk_mode:
            if classe.upper() in BULK_EXCLUDED_CLASSES:
                return {
                    "meter_id": self.meter_id, "command_id": command.get("id"),
                    "code_obis": obis, "nom": command.get("nom", obis),
                    "success": False,
                    "error": "Ignoré (objet volumineux, lecture manuelle requise)",
                    "port": self.port, "skipped": True,
                }
            if (obis, attr_index) in self._slow_attrs:
                return {
                    "meter_id": self.meter_id, "command_id": command.get("id"),
                    "code_obis": obis, "nom": command.get("nom", obis),
                    "success": False,
                    "error": "Ignoré (lecture lente détectée précédemment)",
                    "port": self.port, "skipped": True,
                }

        try:
            if capture_hdlc:
                self.hdlc_trace.clear()
            t0 = time.time()

            # ─── CORRECTION : on ne modifie pas les timeouts en mode bulk ───
            # On utilise les timeouts normaux définis par le reader et la media.
            # Cela garantit que les lectures bulk réussissent comme les lectures
            # individuelles (qui fonctionnent).

            try:
                raw, supported = self._read_by_type(obis, classe, attr_index)
            except Exception as e:
                # Si une exception survient, on la propage pour la traiter plus bas
                raise

            elapsed = time.time() - t0

            # ─── NORMALISATION DE LA VALEUR ──────────────────────────────────
            if isinstance(raw, str):
                raw_stripped = raw.strip()
                if raw_stripped == "" or raw_stripped in ("null", "None", "[]", "{}"):
                    raw = ""
                else:
                    raw = raw_stripped

            empty_values = (None, "", "null", "[]", "{}", "None")
            if not supported or raw in empty_values:
                logger.debug(f"[{self.meter_id}] {obis}[{attr_index}] échec: supported={supported}, raw='{raw}'")
                return {
                    "meter_id": self.meter_id,
                    "command_id": command.get("id"),
                    "code_obis": obis,
                    "nom": command.get("nom", obis),
                    "success": False,
                    "error": "Valeur non disponible (attribut non supporté ou vide)",
                    "port": self.port,
                    "skipped": False,
                    "duration_s": round(elapsed, 2),
                    "hdlc_frames": self.hdlc_trace.get_frames() if capture_hdlc else [],
                }

            if elapsed > SLOW_READ_THRESHOLD_S:
                if (obis, attr_index) not in self._slow_attrs:
                    self._slow_attrs.add((obis, attr_index))
                    _save_slow_attrs(self._slow_attrs)
                logger.warning(f"[{self.meter_id}] {obis}[{attr_index}] lecture lente "
                               f"({elapsed:.1f}s) — exclu des prochaines lectures globales")

            return {
                "meter_id": self.meter_id,
                "command_id": command.get("id"),
                "code_obis": obis,
                "nom": command.get("nom", obis),
                "success": True,
                "value": raw,
                "raw_value": raw,
                "port": self.port,
                "duration_s": round(elapsed, 2),
                "hdlc_frames": self.hdlc_trace.get_frames() if capture_hdlc else [],
            }
        except Exception as e:
            logger.error(f"[{self.meter_id}] read_single {obis} attr={attr_index} : {e}")
            return {"meter_id": self.meter_id, "command_id": command.get("id"),
                    "code_obis": obis, "success": False,
                    "error": str(e), "port": self.port}

    # ─── Lecture multiple (mode bulk séquentiel avec timeouts normaux) ──────
    def read_multiple(self, commands: List[Dict], bulk_mode: bool = False) -> List[Dict]:
        if not self.is_connected():
            return [{"success": False, "error": "Non connecté"} for _ in commands]
        if not commands:
            return []

        # En mode bulk, on exécute séquentiellement pour éviter les conflits
        # et on utilise les timeouts normaux (pas de modification)
        if bulk_mode:
            return self._read_bulk_batched(commands)

        # Mode normal : parallélisme
        total = len(commands)
        def read_one(idx, cmd):
            return idx, self.read_single(cmd, capture_hdlc=False, bulk_mode=False)

        results = [None] * total
        with ThreadPoolExecutor(max_workers=MAX_PARALLEL_READS) as executor:
            futures = {executor.submit(read_one, i, cmd): i for i, cmd in enumerate(commands)}
            for future in as_completed(futures):
                try:
                    idx, res = future.result(timeout=READ_TIMEOUT + 5)
                    results[idx] = res
                except Exception as e:
                    idx = futures[future]
                    results[idx] = {
                        "meter_id": self.meter_id,
                        "code_obis": commands[idx].get("codeObis"),
                        "nom": commands[idx].get("nom"),
                        "success": False,
                        "error": str(e),
                        "port": self.port
                    }
        for i, res in enumerate(results):
            if res is None:
                results[i] = {
                    "meter_id": self.meter_id,
                    "code_obis": commands[i].get("codeObis"),
                    "success": False,
                    "error": "Erreur de lecture",
                    "port": self.port
                }
        return results

    # ─── Lecture globale rapide : GET-with-list par lots ─────────────────────
    def _bulk_prefilter(self, cmd: Dict) -> Optional[Dict]:
        """Réponse immédiate (sans toucher au compteur) pour les objets exclus."""
        obis = cmd["codeObis"]
        classe = cmd.get("classe", "DATA")
        attr_index = int(cmd.get("attrIndex", 2))
        reason = None
        if classe.upper() in BULK_EXCLUDED_CLASSES:
            reason = "Ignoré (objet volumineux, lecture manuelle requise)"
        elif (obis, attr_index) in self._slow_attrs:
            reason = "Ignoré (lecture lente détectée précédemment)"
        elif not self._is_attr_supported(obis, attr_index):
            reason = "Ignoré (attribut non supporté par ce compteur)"
        if reason is None:
            return None
        return {"meter_id": self.meter_id, "command_id": cmd.get("id"),
                "code_obis": obis, "nom": cmd.get("nom", obis),
                "success": False, "error": reason, "port": self.port, "skipped": True}

    def _format_obj_value(self, obj, attr_index: int) -> Optional[str]:
        gx_class = type(obj)
        value = None
        attr_name = self._get_attr_name(gx_class, attr_index)
        if attr_name and hasattr(obj, attr_name):
            value = getattr(obj, attr_name)
        elif hasattr(obj, "value"):
            value = obj.value
        if value is None:
            return None
        text = self._value_to_string(value)
        if gx_class is gx_objects.GXDLMSRegister and attr_index == 2 and text:
            text = f"{text} {self._unit_str(getattr(obj, 'unit', 0))}"
        return text.strip()

    def _read_bulk_batched(self, commands: List[Dict]) -> List[Dict]:
        results: List[Optional[Dict]] = [None] * len(commands)
        todo = []
        for i, cmd in enumerate(commands):
            pre = self._bulk_prefilter(cmd)
            if pre is not None:
                results[i] = pre
            else:
                todo.append((i, cmd))

        consec_timeouts = 0
        t_start = time.time()
        for k in range(0, len(todo), BULK_BATCH_SIZE):
            chunk = todo[k:k + BULK_BATCH_SIZE]
            if not self.connected:
                for i, cmd in chunk:
                    results[i] = {"meter_id": self.meter_id, "command_id": cmd.get("id"),
                                  "code_obis": cmd.get("codeObis"), "nom": cmd.get("nom"),
                                  "success": False, "port": self.port, "error": "Compteur déconnecté"}
                continue

            if consec_timeouts >= BULK_MAX_CONSEC_TIMEOUTS:
                for i, cmd in chunk:
                    results[i] = {"meter_id": self.meter_id, "command_id": cmd.get("id"),
                                  "code_obis": cmd.get("codeObis"), "nom": cmd.get("nom"),
                                  "success": False, "port": self.port,
                                  "error": "Lecture globale interrompue : le compteur ne répond plus"}
                continue

            # 1) tentative en une seule requête pour tout le lot
            pairs, direct = [], []
            for i, cmd in chunk:
                obis = cmd["codeObis"]
                if obis.startswith("0.0.16."):          # cas particulier géré par _read_by_type
                    direct.append((i, cmd))
                    continue
                try:
                    gx_class = self._get_gurux_class(cmd.get("classe", "DATA"))
                    pairs.append((i, cmd, gx_class(obis), int(cmd.get("attrIndex", 2))))
                except Exception:
                    direct.append((i, cmd))

            retry_single = list(direct)
            if pairs:
                t0 = time.time()
                try:
                    with self._read_lock:
                        self.reader.readList([(o, a) for _, _, o, a in pairs])
                    per_item = round((time.time() - t0) / len(pairs), 2)
                    consec_timeouts = 0
                    for i, cmd, obj, attr in pairs:
                        text = self._format_obj_value(obj, attr)
                        if text in (None, "", "null", "[]", "{}", "None"):
                            retry_single.append((i, cmd))      # on laisse la voie lente trancher
                        else:
                            results[i] = {"meter_id": self.meter_id, "command_id": cmd.get("id"),
                                          "code_obis": cmd["codeObis"], "nom": cmd.get("nom", cmd["codeObis"]),
                                          "success": True, "value": text, "raw_value": text,
                                          "port": self.port, "duration_s": per_item, "batched": True}
                except Exception as e:
                    msg = str(e).lower()
                    if "ne répond pas" in msg or "timeout" in msg:
                        consec_timeouts += 1
                    logger.debug(f"[{self.meter_id}] lot refusé ({e}) — lecture individuelle")
                    retry_single.extend((i, cmd) for i, cmd, _, _ in pairs)

            # 2) repli : lecture unitaire pour ce qui n'a pas pu être lu en lot
            if retry_single and self.reader:
                old_retries = self.reader.maxRetries
                self.reader.maxRetries = 1           # pas de 3 renvois de 5 s sur un attribut absent
            try:
                for i, cmd in sorted(retry_single, key=lambda x: x[0]):
                    if consec_timeouts >= BULK_MAX_CONSEC_TIMEOUTS:
                        results[i] = {"meter_id": self.meter_id, "command_id": cmd.get("id"),
                                      "code_obis": cmd.get("codeObis"), "nom": cmd.get("nom"),
                                      "success": False, "port": self.port,
                                      "error": "Lecture globale interrompue : le compteur ne répond plus"}
                        continue
                    res = self.read_single(cmd, capture_hdlc=False, bulk_mode=True)
                    results[i] = res
                    err = (res.get("error") or "").lower()
                    if not res.get("success") and ("ne répond pas" in err or "timeout" in err):
                        consec_timeouts += 1
                    else:
                        consec_timeouts = 0
            finally:
                if retry_single and self.reader:
                    self.reader.maxRetries = old_retries

        logger.info(f"[{self.meter_id}] Lecture globale : {len(commands)} codes en "
                    f"{time.time() - t_start:.1f}s")
        return [r if r is not None else
                {"meter_id": self.meter_id, "success": False, "error": "Erreur de lecture",
                 "port": self.port} for r in results]

    # ─── Nouvelle méthode : réinitialiser le cache des attributs lents ────
    def clear_slow_attrs(self):
        """Réinitialise la liste des attributs jugés lents pour cette connexion."""
        self._slow_attrs.clear()
        _save_slow_attrs(self._slow_attrs)
        logger.info(f"[{self.meter_id}] Cache des attributs lents réinitialisé")

    # ─── Les autres méthodes (invoke_method, write_single, etc.) sont inchangées ───
    def invoke_method(self, obis: str, classe: str, method_index: int, param=0) -> Dict:
        if not self.is_connected():
            return {"success": False, "error": "Non connecté", "port": self.port}
        try:
            gx_class = self._get_gurux_class(classe)
            obj = gx_class(obis)
            try:
                param_val = int(param) if str(param).lstrip('-').isdigit() else param
            except (ValueError, TypeError):
                param_val = param
            data = self.client.method(obj, method_index, param_val, DataType.INT8)
            reply = GXReplyData()
            self.reader.readDLMSPacket(data, reply)
            return {
                "meter_id": self.meter_id,
                "success": True,
                "code_obis": obis,
                "method_index": method_index,
                "param": param_val,
                "returnParam": reply.value if hasattr(reply, "value") else None,
                "port": self.port,
            }
        except Exception as e:
            logger.error(f"[{self.meter_id}] invoke_method {obis} method={method_index} : {e}")
            return {"success": False, "error": str(e), "port": self.port}

    def write_single(self, command: Dict) -> Dict:
        if not self.is_connected():
            if self._reconnect():
                logger.info(f"[{self.meter_id}] Reconnexion réussie")
            else:
                return {"meter_id": self.meter_id, "command_id": command.get("id"),
                        "code_obis": command.get("codeObis"), "success": False,
                        "error": "Non connecté", "port": self.port}
        try:
            self.hdlc_trace.clear()
            obis = command["codeObis"]
            classe = command.get("classe", "DATA").upper()
            attr_index = int(command.get("attrIndex", 2))
            value = command.get("value")

            gx_class = self._get_gurux_class(classe)
            class_name = gx_class.__name__
            writable_set = WRITABLE_ATTRS.get(class_name, set())
            if attr_index not in writable_set:
                return {
                    "meter_id": self.meter_id,
                    "command_id": command.get("id"),
                    "code_obis": obis,
                    "success": False,
                    "error": f"Attribut {attr_index} en lecture seule pour la classe {classe}.",
                    "port": self.port,
                }

            obj = gx_class(obis)

            if classe == "CLOCK" and attr_index == 2:
                dt = self._parse_datetime_value(value)
                obj.time = GXDateTime(dt)
            else:
                attr_name = self._get_attr_name(gx_class, attr_index)
                if attr_name and hasattr(obj, attr_name):
                    setattr(obj, attr_name, value)
                elif hasattr(obj, "value"):
                    obj.value = value
                else:
                    return {
                        "meter_id": self.meter_id,
                        "command_id": command.get("id"),
                        "code_obis": obis,
                        "success": False,
                        "error": f"Attribut {attr_index} non gérable en écriture pour la classe {classe}",
                        "port": self.port,
                    }

            with self._read_lock:
                data = self.client.write(obj, attr_index)
                reply = GXReplyData()
                self.reader.readDataBlock(data, reply)
                if reply.error != 0:
                    raise Exception(f"Erreur DLMS code={reply.error}")

            logger.info(f"[{self.meter_id}] Écriture OK {obis}[{attr_index}] = {value}")
            return {
                "meter_id": self.meter_id,
                "command_id": command.get("id"),
                "code_obis": obis,
                "success": True,
                "value": value,
                "port": self.port,
                "hdlc_frames": self.hdlc_trace.get_frames(),
            }
        except Exception as e:
            logger.error(f"[{self.meter_id}] write_single {command.get('codeObis')} attr={command.get('attrIndex')} : {e}")
            return {
                "meter_id": self.meter_id,
                "command_id": command.get("id"),
                "code_obis": command.get("codeObis"),
                "success": False,
                "error": str(e),
                "port": self.port,
            }

    def _parse_datetime_value(self, value) -> datetime:
        if value in (None, "", "now"):
            return datetime.now()
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(value)
        if isinstance(value, str):
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%d/%m/%Y %H:%M:%S"):
                try:
                    return datetime.strptime(value, fmt)
                except ValueError:
                    continue
            raise ValueError(f"Format de date non reconnu : {value}")
        raise ValueError(f"Type de valeur non supporté pour l'heure : {type(value)}")

    def set_clock_obis(self, obis: str):
        self.clock_obis = obis

    def write_clock(self, value=None, obis: str = None) -> Dict:
        obis = obis or self.clock_obis
        return self.write_single({
            "codeObis": obis,
            "classe": "CLOCK",
            "attrIndex": 2,
            "value": value if value is not None else "now",
        })

    def write_multiple(self, commands: List[Dict]) -> List[Dict]:
        if not self.is_connected():
            return [{"success": False, "error": "Non connecté"} for _ in commands]
        if not commands:
            return []
        total = len(commands)

        def write_one(idx, cmd):
            return idx, self.write_single(cmd)

        results = [None] * total
        with ThreadPoolExecutor(max_workers=MAX_PARALLEL_READS) as executor:
            futures = {executor.submit(write_one, i, cmd): i for i, cmd in enumerate(commands)}
            for future in as_completed(futures):
                try:
                    idx, res = future.result(timeout=READ_TIMEOUT + 5)
                    results[idx] = res
                except Exception as e:
                    idx = futures[future]
                    results[idx] = {
                        "meter_id": self.meter_id,
                        "code_obis": commands[idx].get("codeObis"),
                        "success": False,
                        "error": str(e),
                        "port": self.port
                    }
        for i, res in enumerate(results):
            if res is None:
                results[i] = {
                    "meter_id": self.meter_id,
                    "code_obis": commands[i].get("codeObis"),
                    "success": False,
                    "error": "Erreur d'écriture",
                    "port": self.port
                }
        return results

    def _read_object_all_attributes(self, obj: Dict) -> Dict:
        obis = obj.get("logicalName", "")
        class_id = obj.get("objectTypeRaw", 1)
        class_name = obj.get("objectType", "DATA")
        result = {
            "logical_name": obis,
            "class_id": class_id,
            "class_name": class_name,
            "description": obj.get("description", ""),
            "attributes": {}
        }
        attr_count = obj.get("attributeCount", 2)
        for attr_index in range(1, attr_count + 1):
            try:
                value, supported = self._read_by_type(obis, class_name, attr_index)
                result["attributes"][f"attr_{attr_index}"] = {
                    "index": attr_index,
                    "value": value,
                    "success": supported
                }
            except Exception as e:
                result["attributes"][f"attr_{attr_index}"] = {
                    "index": attr_index,
                    "value": None,
                    "success": False,
                    "error": str(e)
                }
        return result

    def read_all_attributes_parallel(self, objects: List[Dict]) -> Dict:
        if not self.is_connected():
            return {"meter_id": self.meter_id, "success": False,
                    "error": "Non connecté", "port": self.port}
        total = len(objects)
        logger.info(f"[{self.meter_id}] Lecture de {total} objets...")
        results = []
        completed = 0

        def read_object(obj):
            nonlocal completed
            try:
                result = self._read_object_all_attributes(obj)
                completed += 1
                emit_read_progress(self.meter_id, completed, total, {
                    "obis": obj.get("logicalName", ""),
                    "success": True
                }, self.worker_id)
                return result
            except Exception as e:
                completed += 1
                emit_read_progress(self.meter_id, completed, total, {
                    "obis": obj.get("logicalName", ""),
                    "success": False,
                    "error": str(e)
                }, self.worker_id)
                return {
                    "logical_name": obj.get("logicalName", ""),
                    "class_id": obj.get("objectTypeRaw", 1),
                    "class_name": obj.get("objectType", "Unknown"),
                    "description": obj.get("description", ""),
                    "attributes": {},
                    "error": str(e)
                }

        with ThreadPoolExecutor(max_workers=MAX_PARALLEL_READS) as executor:
            futures = {executor.submit(read_object, obj): obj for obj in objects}
            for future in as_completed(futures):
                try:
                    result = future.result(timeout=30)
                    results.append(result)
                except Exception as e:
                    obj = futures[future]
                    results.append({
                        "logical_name": obj.get("logicalName", ""),
                        "class_id": obj.get("objectTypeRaw", 1),
                        "class_name": obj.get("objectType", "Unknown"),
                        "description": obj.get("description", ""),
                        "attributes": {},
                        "error": f"Timeout: {str(e)}"
                    })
        return {
            "meter_id": self.meter_id,
            "success": True,
            "port": self.port,
            "total": total,
            "results": results
        }

    def scan_objects_async(self) -> Dict:
        if not self.is_connected():
            return {"meter_id": self.meter_id, "success": False,
                    "error": "Non connecté", "port": self.port}

        def _scan_task():
            try:
                self._scan_objects_internal()
            except Exception as e:
                logger.error(f"[{self.meter_id}] Erreur non capturée lors du scan: {e}")
                emit_scan_completed(self.meter_id, 0, self.worker_id)

        thread = threading.Thread(target=_scan_task, daemon=True)
        thread.start()
        return {"meter_id": self.meter_id, "success": True,
                "message": "Scan démarré", "port": self.port}

    def _scan_objects_internal(self):
        if not self.is_connected():
            logger.warning(f"[{self.meter_id}] Scan ignoré : compteur non connecté")
            return

        t0 = time.time()
        logger.info(f"[{self.meter_id}] Scan COSEM démarré")

        try:
            if 3 not in MethodAccessMode._value2member_map_:
                MethodAccessMode._value2member_map_[3] = 'ENCRYPTED_ACCESS'
                MethodAccessMode._member_map_['ENCRYPTED_ACCESS'] = 3
                logger.info(f"[{self.meter_id}] MethodAccessMode patché avec la valeur 3")
        except Exception as e:
            logger.warning(f"[{self.meter_id}] Échec du patch MethodAccessMode: {e}")

        try:
            self.client.objects.clear()
            logger.debug(f"[{self.meter_id}] Cache client vidé")
        except Exception as e:
            logger.warning(f"[{self.meter_id}] Échec vidage cache: {e}")

        reply = GXReplyData()

        try:
            with self._read_lock:
                self.reader.readDataBlock(self.client.getObjectsRequest(), reply)
            logger.info(f"[{self.meter_id}] Réponse brute reçue : {len(reply.data)} octets")
            if len(reply.data) == 0:
                logger.warning(f"[{self.meter_id}] Réponse vide !")
                emit_scan_completed(self.meter_id, 0, self.worker_id)
                return
        except Exception as e:
            logger.error(f"[{self.meter_id}] Échec de getObjectsRequest : {e}")
            emit_scan_completed(self.meter_id, 0, self.worker_id)
            return

        objects = None
        strategies = [
            (True, False, "standard (strict=True, validate=False)"),
            (False, False, "sans vérification (strict=False, validate=False)"),
            (True, True, "avec validation (strict=True, validate=True)"),
            (False, True, "sans vérif + validation (strict=False, validate=True)"),
        ]
        for strict, validate, label in strategies:
            try:
                logger.debug(f"[{self.meter_id}] Tentative de parsing {label}")
                objects = self.client.parseObjects(reply.data, strict, validate)
                if objects is not None:
                    logger.info(f"[{self.meter_id}] Parsing {label} réussi : {len(objects)} objets")
                    break
                else:
                    logger.warning(f"[{self.meter_id}] Parsing {label} a retourné None")
            except Exception as e:
                logger.warning(f"[{self.meter_id}] Échec du parsing {label} : {e}")

        if not objects:
            if hasattr(self.client, 'objects') and self.client.objects:
                objects = self.client.objects
                logger.info(f"[{self.meter_id}] Utilisation des objets déjà présents dans le client : {len(objects)}")
            else:
                logger.warning(f"[{self.meter_id}] Aucun objet trouvé dans le client")

        if not objects:
            try:
                from gurux_dlms.GXDLMSClient import GXDLMSClient
                temp_client = GXDLMSClient()
                objects = temp_client.parseObjects(reply.data, False, False)
                logger.info(f"[{self.meter_id}] Parsing avec client temporaire : {len(objects)} objets")
            except Exception as e:
                logger.error(f"[{self.meter_id}] Échec du parsing temporaire : {e}")
                objects = []

        if objects is None:
            objects = []

        total = len(objects)
        self._objects_cache = objects
        logger.info(f"[{self.meter_id}] Total objets trouvés : {total}")

        if total == 0:
            logger.warning(f"[{self.meter_id}] Aucun objet trouvé ! Vérifiez la réponse du compteur.")

        emit_scan_started(self.meter_id, total, self.worker_id)

        result = []
        for i, obj in enumerate(objects):
            try:
                d = self._obj_to_dict(obj, i)
                result.append(d)
                emit_discovered_object(d, self.meter_id, i + 1, total, self.worker_id)
            except Exception as e:
                try:
                    ln = getattr(obj, 'logical_name', getattr(obj, 'name', '?'))
                except:
                    ln = '?'
                logger.warning(f"[{self.meter_id}] Erreur sur objet #{i} (logicalName={ln}) : {e}")
                err = {
                    "index": i,
                    "error": str(e),
                    "logicalName": ln,
                    "objectType": "Unknown",
                    "objectTypeRaw": 0
                }
                result.append(err)

        elapsed = time.time() - t0
        emit_scan_completed(self.meter_id, len(result), self.worker_id)
        logger.info(f"[{self.meter_id}] Scan terminé : {len(result)} objets traités en {elapsed:.1f}s")
        return result

    def scan_objects(self) -> Dict:
        return self.scan_objects_async()

    def _obj_type_name(self, obj) -> str:
        raw = getattr(obj, "object_type", getattr(obj, "objectType", 0))
        if hasattr(raw, "value"):
            raw = raw.value
        try:
            val = int(raw)
            if val in OBJECT_TYPE_NAMES:
                return OBJECT_TYPE_NAMES[val]
        except Exception:
            pass
        name = str(raw)
        for prefix in ["ObjectType.", "<ObjectType.", "ObjectType:"]:
            if prefix in name:
                name = name.split(prefix)[-1].split(">")[0].split(":")[0]
                break
        return " ".join(w.capitalize() for w in name.replace("_", " ").split())

    def _obj_to_dict(self, obj, index: int) -> Dict:
        try:
            type_name = self._obj_type_name(obj)
            raw_type = getattr(obj, "object_type", getattr(obj, "objectType", 0))
            if hasattr(raw_type, "value"):
                raw_type = raw_type.value
            try:
                raw_type = int(raw_type)
            except Exception:
                raw_type = 0
            ln = getattr(obj, "logical_name", getattr(obj, "name", "?"))
            if isinstance(ln, (list, tuple)) and len(ln) == 6:
                ln = ".".join(str(x) for x in ln)
            else:
                ln = str(ln)
            attr_count = getattr(obj, "attribute_count", 2)
            return {
                "index": index,
                "objectType": type_name,
                "objectTypeRaw": raw_type,
                "logicalName": ln,
                "description": getattr(obj, "description", "") or type_name,
                "version": getattr(obj, "version", 0),
                "attributeCount": attr_count,
            }
        except Exception as e:
            return {"index": index, "logicalName": "?",
                    "objectType": "Unknown", "objectTypeRaw": 0,
                    "description": str(e), "version": 0, "attributeCount": 2}

    def set_breaker_obis(self, obis: str):
        self.breaker_obis = obis

    def read_breaker_state(self, obis: str = None) -> Dict:
        if not self.is_connected():
            return {"meter_id": self.meter_id, "success": False,
                    "error": "Non connecté", "port": self.port}
        obis = obis or self.breaker_obis
        try:
            self.hdlc_trace.clear()
            obj = gx_objects.GXDLMSDisconnectControl(obis)
            with self._read_lock:
                self.reader.read(obj, 2)
            state = "FERME" if obj.outputState else "OUVERT"
            return {"meter_id": self.meter_id, "success": True,
                    "state": state, "output_state": obj.outputState,
                    "breaker_obis": obis, "port": self.port,
                    "hdlc_frames": self.hdlc_trace.get_frames()}
        except Exception as e:
            return {"meter_id": self.meter_id, "success": False,
                    "error": str(e), "port": self.port}

    def control_breaker(self, action: str, obis: str = None) -> Dict:
        if not self.is_connected():
            return {"meter_id": self.meter_id, "success": False,
                    "error": "Non connecté", "port": self.port}
        if action not in ("open", "close"):
            return {"meter_id": self.meter_id, "success": False,
                    "error": "action doit être 'open' ou 'close'", "port": self.port}
        obis = obis or self.breaker_obis
        try:
            self.hdlc_trace.clear()
            obj = gx_objects.GXDLMSDisconnectControl(obis)
            method_index = 1 if action == "open" else 2
            with self._read_lock:
                data = self.client.method(obj, method_index, 0, DataType.INT8)
                reply = GXReplyData()
                self.reader.readDLMSPacket(data, reply)
            time.sleep(2)
            verify = self.read_breaker_state(obis)
            new_state = verify.get("state", "INCONNU")
            return {"meter_id": self.meter_id, "success": True,
                    "action": action, "new_state": new_state,
                    "output_state": verify.get("output_state"),
                    "breaker_obis": obis, "port": self.port,
                    "hdlc_frames": self.hdlc_trace.get_frames()}
        except Exception as e:
            return {"meter_id": self.meter_id, "success": False,
                    "error": str(e), "port": self.port}

    def discover_meter_info(self) -> Dict:
        try:
            s = serial.Serial(port=self.port, baudrate=300, bytesize=serial.SEVENBITS,
                               parity=serial.PARITY_EVEN, stopbits=serial.STOPBITS_ONE, timeout=3)
            s.write(b"/?!\r\n")
            time.sleep(0.5)
            resp = s.read(50)
            s.close()
            if not resp:
                return {"success": False, "meter_serial": None, "manufacturer": None,
                        "model": None, "error": "Aucune réponse"}
            parts = resp.decode("ascii", errors="ignore").strip().split()
            mfr = parts[0].replace("/?!", "") if parts else None
            sn = parts[1] if len(parts) >= 2 else None
            model = parts[2] if len(parts) >= 3 else None
            return {"success": True, "meter_serial": sn,
                    "manufacturer": mfr, "model": model}
        except Exception as e:
            return {"success": False, "error": str(e)}

# ─── DLMSServiceManager ──────────────────────────────────────────────────────
class DLMSServiceManager:
    """Les compteurs sont identifiés par leur NUMÉRO DE SÉRIE DLMS ; le port n'est
    qu'un détail de câblage retrouvé automatiquement (registre + sonde parallèle)."""

    def __init__(self):
        global _manager_ref
        self.connections: Dict[str, MeterConnection] = {}
        self.port_to_meter: Dict[str, str] = {}
        self.serial_to_meter: Dict[str, str] = {}
        self.meter_info: Dict[str, dict] = {}
        self.meter_to_pos: Dict[str, int] = {}
        self.pos_to_meter: Dict[int, str] = {}
        self.workers: Dict[str, 'WorkerDLMS'] = {}
        self._pending_ports: set = set()
        # RLock : connect_single appelle disconnect_single sous le même verrou
        # (avec un Lock simple, c'était un blocage définitif).
        self._lock = threading.RLock()
        _manager_ref = self
        logger.info("DLMSServiceManager initialisé")

    # ── ports occupés (connectés ou en cours de connexion) ──
    def busy_ports(self) -> set:
        with self._lock:
            return set(self.port_to_meter.keys()) | set(self._pending_ports)

    # ── recherche d'une connexion ──
    def _find_mid_by_serial(self, serial_no) -> Optional[str]:
        sn = norm_serial(serial_no)
        if not sn:
            return None
        with self._lock:
            for mid, conn in self.connections.items():
                if same_serial(conn.numero_serie, sn):
                    return mid
        return None

    def get_connection(self, mid: str) -> Optional[MeterConnection]:
        return self.connections.get(mid)

    def get_connection_by_serial(self, serial_no) -> Optional[MeterConnection]:
        mid = self._find_mid_by_serial(serial_no)
        return self.connections.get(mid) if mid else None

    def get_connection_any(self, key) -> Optional[MeterConnection]:
        """key = meter_id OU numéro de série."""
        if key in self.connections:
            return self.connections[key]
        return self.get_connection_by_serial(key)

    def get_connection_by_port(self, port: str) -> Optional[MeterConnection]:
        mid = self.port_to_meter.get(port)
        return self.connections.get(mid) if mid else None

    def _get_connection_for_target(self, target: Dict) -> Optional[MeterConnection]:
        return (self.get_connection_by_serial(target.get("numero_serie"))
                or self.get_connection_any(target.get("meter_id"))
                or self.get_connection_by_port(target.get("port")))

    # ── résolution des ports ──
    def resolve_ports(self, serials) -> Dict[str, Optional[str]]:
        return mreg.resolve_ports(serials, self.busy_ports())

    # ── connexion ──
    def connect_single(self, cfg: Dict) -> Dict:
        mid = cfg.get("meter_id")
        expected = norm_serial(cfg.get("numero_serie") or cfg.get("meter_serial"))
        port = cfg.get("port")
        if not mid:
            return {"success": False, "error": "meter_id requis"}
        if not expected and not port:
            # Ni n° de série ni port : on ne prend JAMAIS « le premier port ». On sonde les ports
            # libres et on n'accepte que s'il n'y a qu'UN compteur branché et non utilisé.
            logger.warning(f"[{mid}] Aucun n° de série fourni — recherche du compteur branché "
                           f"(envoyez numero_serie pour cibler un compteur précis)")
            found = [r for r in mreg.scan_ports(exclude=self.busy_ports())
                     if r.get("success") and r.get("meter_serial")]
            if not found:
                return {"meter_id": mid, "success": False, "error_code": "NO_METER",
                        "error": "Aucun compteur détecté sur les ports série libres"}
            if len(found) > 1:
                listing = ", ".join(f"{r['meter_serial']} ({r['port']})" for r in found)
                return {"meter_id": mid, "success": False, "error_code": "AMBIGUOUS_METER",
                        "error": f"Plusieurs compteurs détectés ({listing}) : numero_serie requis "
                                 f"pour choisir lequel connecter",
                        "detected": [{"port": r["port"], "numero_serie": r["meter_serial"]} for r in found]}
            expected, port = norm_serial(found[0]["meter_serial"]), found[0]["port"]
            logger.info(f"[{mid}] un seul compteur détecté : n° {expected} sur {port}")

        to_disconnect = []
        with self._lock:
            if expected:
                other = self._find_mid_by_serial(expected)
                if other:
                    conn = self.connections[other]
                    if other == mid and conn.is_connected():
                        return {"meter_id": mid, "success": True, "already_connected": True,
                                "message": "Déjà connecté", "port": conn.port,
                                "numero_serie": conn.numero_serie}
                    to_disconnect.append(other)
            if mid in self.connections and mid not in to_disconnect:
                to_disconnect.append(mid)
            if not expected and port in self.port_to_meter and self.port_to_meter[port] != mid:
                to_disconnect.append(self.port_to_meter[port])
        for m in to_disconnect:               # hors verrou
            self.disconnect_single(m)

        # ── quel port pour ce n° de série ? ──
        if expected:
            found = mreg.resolve_port(expected, self.busy_ports())
            if found:
                port = found
            elif port and port not in self.busy_ports():
                logger.warning(f"[{mid}] n° {expected} introuvable par scan — essai sur {port}")
            else:
                return {"meter_id": mid, "success": False, "error_code": "METER_NOT_FOUND",
                        "error": f"Compteur n° {expected} introuvable sur les ports série"
                                 f"{self._detected_str()}"}

        result = self._connect_on_port(mid, port, cfg, expected)

        # mauvais compteur sur le port : on scanne une fois et on retente sur le bon port
        if expected and not result.get("success") and result.get("error_code") == "WRONG_METER":
            retry_port = mreg.resolve_port(expected, self.busy_ports() | {port})
            if retry_port and retry_port != port:
                logger.info(f"[{mid}] reprise sur {retry_port}")
                result = self._connect_on_port(mid, retry_port, cfg, expected)
            else:
                result["error"] = (f"Compteur n° {expected} introuvable sur les ports série "
                                   f"({result.get('error')}){self._detected_str()}")
                result["error_code"] = "METER_NOT_FOUND"
        return result

    def _detected_str(self) -> str:
        """Ce que la sonde a réellement lu sur les ports au dernier scan (succès et échecs)."""
        txt = mreg.describe_last_scan(mreg.list_serial_ports())
        return txt or ". Aucun compteur détecté"

    def _connect_on_port(self, mid: str, port: str, cfg: Dict, expected: Optional[str]) -> Dict:
        with self._lock:
            self._pending_ports.add(port)
        try:
            conn = MeterConnection(
                meter_id=mid, port=port,
                system_title=cfg.get("systemTitle"),
                block_cipher_key=cfg.get("blockCipherKey"),
                auth_key=cfg.get("authKey"),
                inv_counter_ln=cfg.get("invCounterLn", "0.0.43.1.0.255"),
                expected_serial=expected,
            )
            if cfg.get("breakerObis"):
                conn.set_breaker_obis(cfg["breakerObis"])
            if cfg.get("clockObis"):
                conn.set_clock_obis(cfg["clockObis"])
            result = conn.connect(expected)
            if result.get("success"):
                with self._lock:
                    self.connections[mid] = conn
                    self.port_to_meter[port] = mid
                    if conn.numero_serie:
                        self.serial_to_meter[conn.numero_serie] = mid
                    self.meter_info[mid] = {
                        "port": port,
                        "connected_at": time.time(),
                        "position": cfg.get("position"),
                        "numero_serie": conn.numero_serie,
                    }
                    if cfg.get("position") is not None:
                        self.meter_to_pos[mid] = cfg["position"]
                        self.pos_to_meter[cfg["position"]] = mid
                result.update({"port": port, "meter_id": mid})
                emit_connection_status(mid, port, True,
                                       position=cfg.get("position"),
                                       numero_serie=conn.numero_serie)
            return result
        except Exception as e:
            return {"meter_id": mid, "success": False, "error": str(e), "port": port}
        finally:
            with self._lock:
                self._pending_ports.discard(port)

    def disconnect_single(self, mid: str) -> Dict:
        """Idempotent : un compteur déjà déconnecté n'est pas une erreur."""
        with self._lock:                       # retrait des tables : instantané
            conn = self.connections.pop(mid, None)
            if conn is None:
                return {"meter_id": mid, "success": True, "already_disconnected": True,
                        "message": "Compteur déconnecté"}
            port = conn.port
            if self.port_to_meter.get(port) == mid:
                del self.port_to_meter[port]
            for sn in [k for k, v in self.serial_to_meter.items() if v == mid]:
                del self.serial_to_meter[sn]
            self.meter_info.pop(mid, None)
            self.meter_to_pos.pop(mid, None)
            for p, m in list(self.pos_to_meter.items()):
                if m == mid:
                    self.pos_to_meter.pop(p, None)
        # fermeture physique HORS verrou : ne bloque ni les autres compteurs ni /api/status
        return conn.disconnect()

    def get_status(self) -> Dict:
        status = {}
        for mid, conn in list(self.connections.items()):
            status[mid] = {
                "connected": conn.is_connected(),   # pas de lecture sur le fil à chaque appel
                "port": conn.port,
                "meter_id": mid,
                "breaker_obis": getattr(conn, "breaker_obis", BREAKER_OBIS),
                "clock_obis": getattr(conn, "clock_obis", CLOCK_OBIS_DEFAULT),
                "numero_serie": getattr(conn, "numero_serie", None),
                "position": self.meter_to_pos.get(mid),
            }
        return status

    def get_all_connections(self) -> Dict[str, MeterConnection]:
        return self.connections.copy()

    def discover_meters(self) -> List[Dict]:
        """Sonde TOUS les ports libres en parallèle et lit le n° de série DLMS de chacun
        (la marque seule ne distingue pas deux compteurs identiques)."""
        t0 = time.time()
        found = mreg.scan_ports(exclude=self.busy_ports())
        out = []
        for r in found:
            if r.get("success"):
                out.append({"port": r["port"], "meter_serial": r.get("meter_serial"),
                            "manufacturer": r.get("manufacturer"), "ident": r.get("ident"),
                            "raw_response": "", "in_use": False,
                            "duration_s": r.get("duration_s")})
        with self._lock:
            for mid, conn in self.connections.items():
                out.append({"port": conn.port, "meter_serial": conn.numero_serie,
                            "manufacturer": None, "ident": None, "raw_response": "",
                            "in_use": True, "meter_id": mid})
        logger.info(f"Découverte : {len(out)} compteur(s) en {time.time() - t0:.1f}s")
        return out

    def clear_all_slow_attrs(self):
        """Réinitialise le cache des attributs lents pour toutes les connexions actives."""
        for conn in self.connections.values():
            conn.clear_slow_attrs()

# ─── WorkerDLMS ──────────────────────────────────────────────────────────────
class WorkerDLMS:
    def __init__(self, worker_id: str, port: str):
        self.worker_id = worker_id
        self.port = port
        self.meter_connection: Optional[MeterConnection] = None
        self.is_connected = False
        self.running = True
        self.meter_id = None
        self.discovered_info = None
        logger.info(f"Worker {worker_id} initialisé pour {port}")

    def discover_meter(self) -> Dict:
        return {"success": False, "error": "La découverte nécessite une connexion avec clés"}

    def handle_connect(self, params: Dict) -> Dict:
        mid = params.get("meter_id") or f"meter_{self.port.replace('/', '_')}"
        if self.meter_connection and self.is_connected:
            self.meter_connection.disconnect()
            self.is_connected = False
            self.meter_id = None
        self.meter_connection = MeterConnection(
            meter_id=mid, port=self.port,
            system_title=params.get("systemTitle"),
            block_cipher_key=params.get("blockCipherKey"),
            auth_key=params.get("authKey"),
            worker_id=self.worker_id,
        )
        result = self.meter_connection.connect()
        self.is_connected = result.get("success", False)
        if self.is_connected:
            self.meter_id = mid
        else:
            self.meter_connection = None
        return result

    def handle_disconnect(self) -> Dict:
        if not self.meter_connection:
            return {"success": False, "error": "Aucun compteur connecté"}
        r = self.meter_connection.disconnect()
        self.is_connected = False
        self.meter_id = None
        self.meter_connection = None
        return r

    def handle_read(self, params: Dict) -> Dict:
        if not self.meter_connection or not self.is_connected:
            return {"success": False, "error": "Non connecté"}
        return self.meter_connection.read_single(params.get("command", {}))

    def handle_read_multiple(self, params: Dict) -> List[Dict]:
        if not self.meter_connection or not self.is_connected:
            return [{"success": False, "error": "Non connecté"}]
        commands = params.get("commands", [])
        if not commands:
            return [{"success": False, "error": "Aucune commande"}]
        return self.meter_connection.read_multiple(commands, bulk_mode=bool(params.get("bulk_mode", False)))

    def handle_write(self, params: Dict) -> Dict:
        if not self.meter_connection or not self.is_connected:
            return {"success": False, "error": "Non connecté"}
        return self.meter_connection.write_single(params.get("command", {}))

    def handle_write_multiple(self, params: Dict) -> List[Dict]:
        if not self.meter_connection or not self.is_connected:
            return [{"success": False, "error": "Non connecté"}]
        commands = params.get("commands", [])
        if not commands:
            return [{"success": False, "error": "Aucune commande"}]
        return self.meter_connection.write_multiple(commands)

    def handle_read_all_attributes(self, params: Dict) -> Dict:
        if not self.meter_connection or not self.is_connected:
            return {"success": False, "error": "Non connecté"}
        objects = params.get("objects", [])
        if not objects:
            return {"success": False, "error": "Aucun objet à lire"}
        return self.meter_connection.read_all_attributes_parallel(objects)

    def handle_scan(self, params: Dict) -> Dict:
        if not self.meter_connection or not self.is_connected:
            return {"success": False, "error": "Non connecté"}
        return self.meter_connection.scan_objects_async()

    def handle_breaker_state(self, params: Dict) -> Dict:
        if not self.meter_connection or not self.is_connected:
            return {"success": False, "error": "Non connecté"}
        return self.meter_connection.read_breaker_state(params.get("breaker_obis"))

    def handle_breaker_control(self, params: Dict) -> Dict:
        if not self.meter_connection or not self.is_connected:
            return {"success": False, "error": "Non connecté"}
        return self.meter_connection.control_breaker(
            params.get("action"), params.get("breaker_obis"))

    def run(self):
        logger.info(f"Worker {self.worker_id} démarré")
        while self.running:
            time.sleep(1)

    def stop(self):
        self.running = False
        if self.meter_connection:
            try:
                self.meter_connection.disconnect()
            except Exception:
                pass