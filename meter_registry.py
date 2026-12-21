"""
meter_registry.py
Identification des compteurs par NUMÉRO DE SÉRIE DLMS (OBIS 0.0.96.1.0.255)
et non plus par la marque (la réponse Mode-E "/?!" est identique pour tous les
compteurs Inhemeter).

Fournit :
  - probe_port()      : lit IC + n° de série d'un port SANS clés (association publique),
                        en lisant chaque trame HDLC dès qu'elle est complète
                        (plus d'attente fixe de 3-5 s par trame).
  - scan_ports()      : sonde tous les ports libres EN PARALLÈLE.
  - MeterRegistry     : table persistante  n° de série <-> port.
  - resolve_port()    : retrouve le port d'un compteur à partir de son n° de série.
"""
import json
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, Iterable, List, Optional

import serial
import serial.tools.list_ports

try:
    import config as _cfg
except Exception:  # config.py facultatif
    _cfg = None


def _c(name, default):
    return getattr(_cfg, name, default) if _cfg else default


logger = logging.getLogger("MeterRegistry")

# Cache EN MÉMOIRE par défaut : rien n'est mémorisé entre deux démarrages (la tête optique peut
# changer de compteur à tout moment). Un fichier n'est écrit que si DLMS_REGISTRY_FILE est défini.
REGISTRY_FILE = os.environ.get("DLMS_REGISTRY_FILE") or _c("REGISTRY_FILE", None)
SCAN_MAX_WORKERS = int(_c("SCAN_MAX_WORKERS", 8))
IDENT_TIMEOUT = float(_c("PROBE_IDENT_TIMEOUT", 2.0))     # attente réponse /?!
FRAME_TIMEOUT = float(_c("PROBE_FRAME_TIMEOUT", 4.0))     # attente max d'UNE trame HDLC (SNRM/AARQ)
READ_FRAME_TIMEOUT = float(_c("PROBE_READ_TIMEOUT", 5.0))  # attente max GET IC / GET SERIAL
ACK_DELAY = float(_c("MODE_E_ACK_DELAY", 0.5))            # ACK -> changement de vitesse
POST_BAUD_DELAY = float(_c("POST_BAUD_DELAY", 1.0))       # après changement de vitesse (valeur d'origine)
IDENT_SETTLE = float(_c("IDENT_SETTLE", 0.3))             # pause entre réponse /?! et ACK
SNRM_ATTEMPTS = int(_c("SNRM_ATTEMPTS", 2))
AARQ_ATTEMPTS = int(_c("AARQ_ATTEMPTS", 2))
RETRY_SETTLE = float(_c("PROBE_RETRY_SETTLE", 3.0))       # pause avant de retenter un compteur resté en session HDLC
RETRY_IDENT_ATTEMPTS = int(_c("PROBE_RETRY_IDENT_ATTEMPTS", 3))

BAUD_MAP = {"0": 300, "1": 600, "2": 1200, "3": 2400, "4": 4800, "5": 9600, "6": 19200}

# Trames HDLC (client public 16, serveur 1) — identiques à votre version d'origine
SNRM = bytes.fromhex("7ea0070321930f017e")
AARQ = bytes.fromhex(
    "7EA02B032110FBAFE6E600601DA109060760857405080101"
    "BE10040E0100000006" "5F1F0400401E5DFFFF91237E"
)
GET_IC = bytes.fromhex("7EA01903213 26FD8E6E600C001C100010000 2B0100FF0200 7D8F7E".replace(" ", ""))
GET_SERIAL = bytes.fromhex("7EA019032154 5FDEE6E600C001C100010000600100FF0200 89A07E".replace(" ", ""))
DISC = bytes.fromhex("7EA00703215303C77E")


# ─── Construction de trames HDLC (numéros de séquence dynamiques) ─────────────
def _fcs16(data: bytes) -> int:
    """CRC-16/X-25 utilisé par HDLC (HCS / FCS)."""
    crc = 0xFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            crc = (crc >> 1) ^ 0x8408 if crc & 1 else crc >> 1
    return crc ^ 0xFFFF


def build_frame(control: int, info: bytes = b"", dst: int = 0x03, src: int = 0x21) -> bytes:
    """Trame HDLC client public (0x21) -> serveur (0x03), adresses sur 1 octet."""
    n = 2 + 2 + 1 + 2 + (len(info) + 2 if info else 0)
    head = bytes([0xA0, n, dst, src, control])
    out = head + _fcs16(head).to_bytes(2, "little")
    if info:
        out += info
        out += _fcs16(out).to_bytes(2, "little")
    return b"\x7e" + out + b"\x7e"


LLC = bytes.fromhex("E6E600")
AARQ_INFO = LLC + bytes.fromhex("601DA109060760857405080101BE10040E010000000" "65F1F0400401E5DFFFF")
GET_IC_INFO = LLC + bytes.fromhex("C001C100010000" "2B0100FF0200")
GET_SERIAL_INFO = LLC + bytes.fromhex("C001C100010000" "600100FF0200")


class _Hdlc:
    """Suit N(S)/N(R) comme un vrai client : le N(R) de chaque trame est déduit de la
    trame reçue, au lieu d'être figé (certains compteurs rejettent les séquences figées)."""

    def __init__(self, ser):
        self.ser, self.ns, self.nr = ser, 0, 0

    def _track(self, reply: bytes):
        s = reply.find(0x7E)
        if s >= 0 and len(reply) > s + 5 and reply[s + 5] & 1 == 0:      # trame I reçue
            self.nr = (((reply[s + 5] >> 1) & 7) + 1) & 7

    def send_i(self, info: bytes, timeout: float, attempts: int = 1) -> bytes:
        frame = build_frame((self.nr << 5) | 0x10 | (self.ns << 1), info)
        reply = b""
        for _ in range(max(1, attempts)):
            reply = _send_frame(self.ser, frame, timeout)
            if len(reply) >= 8:
                break
        if len(reply) < 8:
            return reply
        self.ns = (self.ns + 1) & 7
        self._track(reply)
        full = reply
        # réponse segmentée (bit S du champ format, ex. 0xA8) : on acquitte (RR) et on lit la suite
        last = reply
        for _ in range(16):
            st = last.find(0x7E)
            if st < 0 or len(last) <= st + 1 or not (last[st + 1] & 0x08):
                break
            last = _send_frame(self.ser, build_frame((self.nr << 5) | 0x11), timeout)
            if len(last) < 8:
                break
            self._track(last)
            full += last
        return full


# ─── Utilitaires ─────────────────────────────────────────────────────────────
def norm_serial(value) -> Optional[str]:
    """Normalise un n° de série (None si vide)."""
    if value is None:
        return None
    s = str(value).replace("\x00", "").strip()
    return s or None


def same_serial(a, b) -> bool:
    a, b = norm_serial(a), norm_serial(b)
    if not a or not b:
        return False
    a, b = a.upper(), b.upper()
    return a == b or a.lstrip("0") == b.lstrip("0")


_port_locks: Dict[str, threading.RLock] = {}
_port_locks_guard = threading.Lock()


def port_lock(port: str) -> threading.RLock:
    """Un verrou par port : jamais deux ouvertures simultanées du même port."""
    with _port_locks_guard:
        if port not in _port_locks:
            _port_locks[port] = threading.RLock()
        return _port_locks[port]


def _read_until(ser, terminator: bytes, timeout: float) -> bytes:
    buf = bytearray()
    end = time.time() + timeout
    while time.time() < end:
        n = ser.in_waiting
        if n:
            buf.extend(ser.read(n))
            if terminator in buf:
                break
        else:
            time.sleep(0.005)
    return bytes(buf)


def _read_hdlc(ser, timeout: float) -> bytes:
    """Lit UNE trame HDLC et rend la main dès qu'elle est complète
    (longueur lue dans l'en-tête) au lieu d'attendre toute la fenêtre."""
    buf = bytearray()
    end = time.time() + timeout
    while time.time() < end:
        n = ser.in_waiting
        if n:
            buf.extend(ser.read(n))
        else:
            time.sleep(0.005)
        while True:
            s = buf.find(0x7E)
            if s < 0 or len(buf) - s < 3:
                break
            if (buf[s + 1] & 0xF0) != 0xA0:      # fanion de fin / bruit : on avance
                del buf[:s + 1]
                continue
            total = (((buf[s + 1] & 0x07) << 8) | buf[s + 2]) + 2
            if len(buf) - s >= total:
                return bytes(buf[s:s + total])
            break
    return bytes(buf)


def _send_frame(ser, frame: bytes, timeout: float) -> bytes:
    ser.reset_input_buffer()
    ser.write(frame)
    ser.flush()
    return _read_hdlc(ser, timeout)


def _parse_get_value(reply: bytes, type_tag: int):
    """Cherche la réponse GET (C4 01 C1 00 <type>) et renvoie les octets qui suivent."""
    marker = bytes([0xC4, 0x01, 0xC1, 0x00, type_tag])
    i = reply.find(marker)
    return (i + len(marker)) if i >= 0 else None


def _parse_ic(reply: bytes) -> Optional[int]:
    pos = _parse_get_value(reply, 0x06)            # double-long-unsigned
    if pos is not None and len(reply) >= pos + 4:
        return int.from_bytes(reply[pos:pos + 4], "big")
    for i in range(len(reply) - 5):                # repli : ancienne méthode
        if reply[i] == 0x06:
            return int.from_bytes(reply[i + 1:i + 5], "big")
    return None


def _parse_serial(reply: bytes) -> Optional[str]:
    candidates = []
    for tag in (0x09, 0x0A):                       # octet-string / visible-string
        pos = _parse_get_value(reply, tag)
        if pos is not None:
            candidates.append(pos)
    candidates += [i + 1 for i in range(len(reply) - 2) if reply[i] in (0x09, 0x0A)]
    for p in candidates:
        if p >= len(reply):
            continue
        ln = reply[p]
        data = reply[p + 1:p + 1 + ln]
        if ln and len(data) == ln:
            try:
                txt = data.decode("ascii")
                if txt.replace("\x00", "").strip().isprintable():
                    return norm_serial(txt)
            except UnicodeDecodeError:
                return data.hex().upper()
    return None


# ─── Sonde d'un port ─────────────────────────────────────────────────────────
def probe_port(port: str, want_ic: bool = True, read_serial: bool = True,
               ident_attempts: int = 1) -> Dict:
    """
    Ouvre le port, négocie le Mode-E, ouvre une association PUBLIQUE (sans clés),
    lit le n° de série (et l'Invocation Counter), ferme proprement.
    Retour : {port, success, meter_serial, invocation_counter, manufacturer,
              ident, duration_s, error}
    """
    t0 = time.time()
    res = {"port": port, "success": False, "meter_serial": None,
           "invocation_counter": None, "manufacturer": None, "ident": None,
           "error": None}
    ser = None
    in_session = False          # True dès que le compteur est passé en HDLC (vitesse changée)
    with port_lock(port):
        try:
            ser = serial.Serial(port=port, baudrate=300, bytesize=serial.SEVENBITS,
                                parity=serial.PARITY_EVEN, stopbits=serial.STOPBITS_ONE,
                                timeout=0)
            echo = b"/?!\r\n"
            ident = b""
            for k in range(max(1, ident_attempts)):
                ser.reset_input_buffer()
                ser.write(echo)
                ser.flush()
                raw = _read_until(ser, b"\n", IDENT_TIMEOUT)
                if raw.startswith(echo):                       # certains adaptateurs font écho
                    raw = raw[len(echo):]
                    if b"\n" not in raw:
                        raw += _read_until(ser, b"\n", IDENT_TIMEOUT)
                idx = raw.find(b"/")
                ident = raw[idx:] if idx >= 0 else b""
                if len(ident) >= 5 and ident[1:2] != b"?":
                    break
                if k + 1 < ident_attempts:
                    time.sleep(1.0)                            # le compteur finit de quitter une session précédente
            if len(ident) < 5 or ident[1:2] == b"?":
                res["error"] = "Aucun compteur (pas de réponse Mode-E)"
                return res
            logger.info(f"[{port}] ident Mode-E reçu : {ident!r}")
            res["ident"] = ident.decode("ascii", errors="ignore").strip()
            res["manufacturer"] = ident[1:4].decode("ascii", errors="ignore")
            baud_char = chr(ident[4])
            bitrate = BAUD_MAP.get(baud_char, 9600)

            time.sleep(IDENT_SETTLE)
            ser.write(bytes([0x06, ord("2"), ord(baud_char), ord("2"), 13, 10]))
            ser.flush()
            in_session = True
            time.sleep(ACK_DELAY)
            ser.baudrate = bitrate
            ser.parity = serial.PARITY_NONE      # parité AVANT les bits de données
            ser.bytesize = serial.EIGHTBITS
            ser.stopbits = serial.STOPBITS_ONE
            time.sleep(POST_BAUD_DELAY)

            snrm_reply = b""
            for attempt in range(1, SNRM_ATTEMPTS + 1):
                snrm_reply = _send_frame(ser, SNRM, FRAME_TIMEOUT)
                if len(snrm_reply) >= 8:
                    break
                logger.warning(f"[{port}] SNRM essai {attempt}/{SNRM_ATTEMPTS} sans réponse "
                               f"(reçu : {snrm_reply.hex() or 'rien'}, {bitrate} bauds)")
            if len(snrm_reply) < 8:
                res["error"] = f"SNRM sans réponse (reçu : {snrm_reply.hex() or 'rien'})"
                return res
            logger.info(f"[{port}] UA reçu : {snrm_reply.hex()}")
            hd = _Hdlc(ser)
            aarq_reply = hd.send_i(AARQ_INFO, FRAME_TIMEOUT, attempts=AARQ_ATTEMPTS)
            if len(aarq_reply) < 10:
                res["error"] = (f"AARQ sans réponse (UA reçu : {snrm_reply.hex()} ; "
                                f"AARQ reçu : {aarq_reply.hex() or 'rien'})")
                return res

            if want_ic:
                ic_reply = hd.send_i(GET_IC_INFO, READ_FRAME_TIMEOUT, attempts=2)
                res["invocation_counter"] = _parse_ic(ic_reply)
                if res["invocation_counter"] is None:
                    logger.warning(f"[{port}] réponse GET IC inexploitable : {ic_reply.hex() or 'rien'}")
            if read_serial:
                sn_reply = hd.send_i(GET_SERIAL_INFO, READ_FRAME_TIMEOUT, attempts=2)
                res["meter_serial"] = _parse_serial(sn_reply)
                if not res["meter_serial"]:
                    logger.warning(f"[{port}] réponse GET SERIAL inexploitable : {sn_reply.hex() or 'rien'}")

            try:
                ser.write(DISC)
                ser.flush()
                _read_hdlc(ser, 0.5)
            except Exception:
                pass

            if read_serial and not res["meter_serial"]:
                # Certains compteurs (ex. Holley HLY) ne supportent pas l'OBIS série standard
                # → on continue quand même si l'IC est disponible
                logger.warning(f"[{port}] N° de série illisible — connexion sans serial autorisée")
            if want_ic and res["invocation_counter"] is None:
                res["error"] = "Invocation Counter introuvable"
                return res
            res["success"] = True
            return res
        except Exception as e:
            res["error"] = str(e)
            logger.debug(f"probe_port({port}) : {e}", exc_info=True)
            return res
        finally:
            res["duration_s"] = round(time.time() - t0, 2)
            if ser is not None and in_session:
                # Sans DISC le compteur reste en session HDLC (à la vitesse rapide) et ignore le
                # "/?!" suivant à 300 bauds : on le libère toujours, même après un échec.
                try:
                    ser.reset_input_buffer()
                    ser.write(DISC)
                    ser.flush()
                    _read_hdlc(ser, 0.5)
                except Exception:
                    pass
            if ser is not None:
                try:
                    ser.close()
                except Exception:
                    pass
            # laisse le temps au compteur de retomber en 300 bauds (Wasion WSE : ~18s)
            time.sleep(18)


# ─── Registre persistant ─────────────────────────────────────────────────────
class MeterRegistry:
    """n° de série -> {port, ident, manufacturer, last_seen}"""

    def __init__(self, path: Optional[str] = REGISTRY_FILE):
        self.path = path
        self._lock = threading.RLock()
        self._data: Dict[str, Dict] = {}
        self._load()

    def _load(self):
        try:
            if self.path and os.path.exists(self.path):
                with open(self.path, encoding="utf-8") as f:
                    self._data = json.load(f)
        except Exception as e:
            logger.warning(f"Registre illisible ({e}) — repart à vide")
            self._data = {}

    def _save(self):
        if not self.path:
            return
        try:
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self._data, f, indent=2, ensure_ascii=False)
            os.replace(tmp, self.path)
        except Exception as e:
            logger.warning(f"Sauvegarde du registre impossible : {e}")

    def update(self, serial_no, port: str, ident: str = None, manufacturer: str = None):
        sn = norm_serial(serial_no)
        if not sn or not port:
            return
        with self._lock:
            # un port ne peut appartenir qu'à un seul compteur
            for other, info in list(self._data.items()):
                if other != sn and info.get("port") == port:
                    info["port"] = None
            entry = self._data.setdefault(sn, {})
            entry.update({"port": port, "last_seen": time.time()})
            if ident:
                entry["ident"] = ident
            if manufacturer:
                entry["manufacturer"] = manufacturer
            self._save()

    def forget_port(self, port: str):
        with self._lock:
            changed = False
            for info in self._data.values():
                if info.get("port") == port:
                    info["port"] = None
                    changed = True
            if changed:
                self._save()

    def port_for(self, serial_no) -> Optional[str]:
        sn = norm_serial(serial_no)
        if not sn:
            return None
        with self._lock:
            for key, info in self._data.items():
                if same_serial(key, sn):
                    return info.get("port")
        return None

    def serial_for(self, port: str) -> Optional[str]:
        with self._lock:
            for key, info in self._data.items():
                if info.get("port") == port:
                    return key
        return None

    def snapshot(self) -> Dict[str, Dict]:
        with self._lock:
            return json.loads(json.dumps(self._data))


registry = MeterRegistry()
_scan_lock = threading.Lock()

# Résultat du DERNIER scan, port par port (ce qui est réellement branché MAINTENANT).
# Le registre n'est qu'un cache d'indices pour aller vite : il ne décide jamais de l'identité
# d'un compteur (la tête optique peut changer de compteur à tout moment).
_last_scan: Dict[str, Dict] = {}


def describe_last_scan(ports: Iterable[str] = None) -> str:
    """Texte lisible : ce que la sonde a lu sur chaque port au dernier scan (succès ET échecs)."""
    wanted = set(ports) if ports is not None else None
    parts = []
    for port, r in sorted(_last_scan.items()):
        if wanted is not None and port not in wanted:
            continue
        if r.get("success"):
            parts.append(f"{r.get('meter_serial')} ({port})")
        else:
            parts.append(f"{port} : {r.get('error') or 'échec'}")
    return ". Dernier scan : " + " ; ".join(parts) if parts else ""


def probe_with_retry(port: str, want_ic: bool = False) -> Dict:
    """Seconde tentative si un compteur a répondu au Mode-E mais que la suite a échoué
    (compteur resté en session HDLC, trame perdue…). Pause d'abord, et plusieurs `/?!`.
    Les deux erreurs sont conservées : la 2e ne doit pas masquer la vraie cause."""
    r1 = probe_port(port, want_ic)
    if r1.get("success") or not r1.get("ident"):
        return r1
    logger.info(f"[{port}] compteur présent mais lecture échouée ({r1.get('error')}) — "
                f"nouvel essai dans {RETRY_SETTLE:.0f}s")
    time.sleep(RETRY_SETTLE)
    r2 = probe_port(port, want_ic, ident_attempts=RETRY_IDENT_ATTEMPTS)
    if r2.get("success"):
        return r2
    r2["ident"] = r2.get("ident") or r1.get("ident")
    r2["manufacturer"] = r2.get("manufacturer") or r1.get("manufacturer")
    r2["error"] = f"{r1.get('error')} | 2e essai : {r2.get('error')}"
    return r2


# ─── Scan parallèle ──────────────────────────────────────────────────────────
def list_serial_ports() -> List[str]:
    try:
        return [p.device for p in serial.tools.list_ports.comports()]
    except Exception:
        return []


def scan_ports(ports: Optional[Iterable[str]] = None,
               exclude: Iterable[str] = (),
               want_ic: bool = False) -> List[Dict]:
    """Sonde tous les ports EN PARALLÈLE (durée ≈ celle du port le plus lent).
    Met à jour le registre pour chaque compteur identifié."""
    excl = set(exclude)
    for old in [k for k in _last_scan if k not in set(list_serial_ports())]:
        _last_scan.pop(old, None)
    targets = [p for p in (list(ports) if ports is not None else list_serial_ports())
               if p not in excl]
    if not targets:
        return []
    results: List[Dict] = []
    ex = ThreadPoolExecutor(max_workers=min(SCAN_MAX_WORKERS, len(targets)))
    try:
        futs = {ex.submit(probe_with_retry, p, want_ic): p for p in targets}
        for fut in as_completed(futs, timeout=60):
            p = futs[fut]
            try:
                r = fut.result()
            except Exception as e:
                r = {"port": p, "success": False, "error": str(e)}
            results.append(r)
            _last_scan[p] = {"success": bool(r.get("success") and r.get("meter_serial")),
                             "meter_serial": r.get("meter_serial"), "error": r.get("error"),
                             "time": time.time()}
            if r.get("success") and r.get("meter_serial"):
                registry.update(r["meter_serial"], p, r.get("ident"), r.get("manufacturer"))
            else:
                # Quoi qu'il arrive (aucun compteur, lecture échouée…), l'ancien compteur
                # mémorisé sur ce port n'est plus une information fiable : on l'oublie.
                registry.forget_port(p)
    except Exception as e:
        logger.warning(f"scan_ports : {e}")
    finally:
        ex.shutdown(wait=False)
    results.sort(key=lambda r: r["port"])
    return results


def resolve_ports(serials: Iterable[str], busy_ports: Iterable[str] = ()) -> Dict[str, Optional[str]]:
    """Pour chaque n° de série, renvoie son port (registre d'abord ; un SEUL scan
    parallèle si au moins un compteur est inconnu ou introuvable)."""
    busy = set(busy_ports)
    wanted = [norm_serial(s) for s in serials if norm_serial(s)]
    present = set(list_serial_ports())
    out: Dict[str, Optional[str]] = {}
    missing = []
    for sn in wanted:
        p = registry.port_for(sn)
        if p and p in present and p not in busy:
            out[sn] = p
        else:
            missing.append(sn)
    if missing:
        with _scan_lock:
            # un autre thread a peut-être déjà scanné pendant l'attente
            still = []
            for sn in missing:
                p = registry.port_for(sn)
                if p and p in present and p not in busy:
                    out[sn] = p
                else:
                    still.append(sn)
            if still:
                logger.info(f"Scan des ports pour retrouver : {still}")
                scan_ports(exclude=busy)
                for sn in still:
                    p = registry.port_for(sn)
                    out[sn] = p if (p in present and p not in busy) else None
    return out


def resolve_port(serial_no, busy_ports: Iterable[str] = ()) -> Optional[str]:
    sn = norm_serial(serial_no)
    return resolve_ports([sn], busy_ports).get(sn) if sn else None
