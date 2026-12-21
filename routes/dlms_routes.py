"""
routes/dlms_routes.py - Routes API REST.
Gestion des connexions par meter_id, déconnexion automatique sur conflit de port.
Ajout de la route /api/discover pour la découverte automatique des compteurs.
Ajout de /api/identify pour identifier un compteur via lecture du serial DLMS.
Version avec WebSocket pour les ports et le statut de connexion.
Ajout du paramètre bulk_mode sur /api/read pour accélérer la lecture globale
(exclusion des objets volumineux / lents lors des lectures en lot).

=== IDENTIFICATION PAR NUMÉRO DE SÉRIE ===
Deux compteurs de même marque (ex. Inhemeter) ont la même réponse Mode-E : seul le
numéro de série DLMS (0.0.96.1.0.255) les distingue. Toutes les routes acceptent donc
"numero_serie" (prioritaire sur meter_id, lui-même prioritaire sur port). Le port est
retrouvé automatiquement (registre meter_registry + sonde parallèle) et le n° de série
est re-vérifié avant la connexion : une commande ne part jamais vers un autre compteur.

=== CORRECTIF ===
Ajout de la route /api/clear-slow-cache : à appeler juste avant de lancer
une lecture globale pour réinitialiser la liste des "attributs lents" et
donner une nouvelle chance à tous les codes OBIS (notamment les registres
historiques de facturation qui peuvent être lents une fois, sans l'être
systématiquement).
"""
import time
import json
import os
import logging
import threading
import binascii
import re
import serial
import serial.tools.list_ports
from concurrent.futures import ThreadPoolExecutor, as_completed
from flask import jsonify, request

import meter_registry as mreg
from meter_registry import norm_serial, same_serial

logger = logging.getLogger("DLMSRoutes")

try:
    from dlms_service import emit_available_ports, emit_connection_status
except ImportError:
    def emit_available_ports(ports):
        pass
    def emit_connection_status(meter_id, port, connected, **kwargs):
        pass

_dlms_manager = None

def set_dlms_manager(manager):
    """Injecte l'unique gestionnaire DLMS initialisé par app.py."""
    global _dlms_manager
    _dlms_manager = manager

def get_manager():
    """Retourne le gestionnaire partagé; ne bascule jamais en faux mode démo."""
    if _dlms_manager is None:
        raise RuntimeError("Gestionnaire DLMS non initialisé. Vérifiez app.py et dlms_service.py.")
    return _dlms_manager

# ─── MOCK ────────────────────────────────────────────────────────────────────
class MockDLMSManager:
    def __init__(self):
        self.connections  = {}
        self.port_to_meter = {}

    def connect_single(self, cfg):
        mid  = cfg.get("meter_id", "meter_demo")
        port = cfg.get("port", "/dev/ttyUSB0")
        self.connections[mid] = _MockConn(mid, port)
        self.port_to_meter[port] = mid
        return {
            "success": True,
            "meter_id": mid,
            "port": port,
            "message": "Connexion simulée (mode démo)",
            "invocation_counter": 1234,
            "numero_serie": "DEMO-001",
        }

    def disconnect_single(self, mid):
        conn = self.connections.pop(mid, None)
        if conn and conn.port in self.port_to_meter:
            del self.port_to_meter[conn.port]
        return {"success": True, "meter_id": mid, "message": "Déconnecté"}

    def get_connection(self, mid):
        return self.connections.get(mid)

    def get_connection_by_port(self, port):
        for mid, conn in self.connections.items():
            if conn.port == port:
                return conn
        return None

    def get_connection_by_serial(self, serial_no):
        for conn in self.connections.values():
            if same_serial(getattr(conn, "numero_serie", None), serial_no):
                return conn
        return None

    def get_connection_any(self, key):
        return self.connections.get(key) or self.get_connection_by_serial(key)

    def busy_ports(self):
        return set(self.port_to_meter.keys())

    def resolve_ports(self, serials):
        return {sn: "/dev/ttyUSB0" for sn in serials}

    def get_status(self):
        return {mid: {"connected": True, "port": c.port, "meter_id": mid}
                for mid, c in self.connections.items()}

    def discover_meters(self):
        return [{"port": "/dev/ttyUSB0", "meter_serial": "DEMO-001", "manufacturer": "DEMO"}]

    def identify_meters(self, system_title, block_cipher_key, auth_key):
        return [{"port": "/dev/ttyUSB0", "success": True, "meter_serial": "DEMO-001"}]

    # ─── CORRECTIF : no-op pour le mock, mais méthode présente pour éviter
    # une erreur 500 si la route est appelée en mode démo ───────────────────
    def clear_all_slow_attrs(self):
        pass

class _MockConn:
    def __init__(self, mid, port):
        self.meter_id = mid
        self.port     = port
        self.numero_serie = "DEMO-001"

    def is_connected(self):
        return True

    def read_multiple(self, commands, bulk_mode=False):
        return [{
            "meter_id": self.meter_id,
            "code_obis": c.get("codeObis"),
            "nom": c.get("nom", c.get("codeObis")),
            "success": True,
            "value": f"DEMO_{c.get('codeObis', '?')}",
        } for c in commands]

    def read_single(self, command):
        return {
            "meter_id": self.meter_id,
            "code_obis": command.get("codeObis"),
            "success": True,
            "value": f"DEMO_{command.get('codeObis', '?')}",
        }

    def write_single(self, command):
        return {
            "meter_id": self.meter_id,
            "success": True,
            "code_obis": command.get("codeObis"),
            "value": command.get("value"),
        }

    def invoke_method(self, obis, classe, method_index, param=0):
        return {
            "meter_id": self.meter_id,
            "success": True,
            "code_obis": obis,
            "method_index": method_index,
            "param": param,
        }

    def read_breaker_state(self):
        return {"meter_id": self.meter_id, "success": True, "state": "FERME",
                "output_state": True, "breaker_obis": "mock", "port": self.port}

    def control_breaker(self, action):
        new_state = "FERME" if action == "close" else "OUVERT"
        return {"meter_id": self.meter_id, "success": True, "action": action,
                "new_state": new_state, "output_state": action == "close",
                "breaker_obis": "mock", "port": self.port}

    def scan_objects(self):
        return {"success": True, "meter_id": self.meter_id, "port": self.port,
                "objects": [], "count": 0}

# ─── Helpers port ────────────────────────────────────────────────────────────
# Aucune association compteur <-> port n'est stockée : le port d'un compteur est lu en direct
# sur la connexion active (la tête optique peut passer d'un compteur à un autre).
MAX_PAR  = 5
CONN_TMO = 30

# Seuls ces alias udev sont autorisés dans le laboratoire.
FIXED_OPTICAL_PORTS = [f"/dev/optique_GS2E{i}" for i in range(1, 5)]

def _live_ports():
    """Liste uniquement les alias optiques fixes qui existent réellement."""
    return [port for port in FIXED_OPTICAL_PORTS if os.path.exists(port)]

def _meter_serial(meter):
    return norm_serial(meter.get("numero_serie") or meter.get("meter_serial"))

def _assign_ports(meters_cfg, used_ports=None):
    """Associe chaque compteur à SON port.
    - avec numero_serie : port retrouvé via le registre / un seul scan parallèle ;
      si le compteur est introuvable, port=None (jamais « le premier port libre »).
    - sans numero_serie : ancien comportement (port demandé sinon premier libre)."""
    mgr = get_manager()
    taken = set(used_ports or [])
    all_ports = _live_ports()
    serials = [_meter_serial(m) for m in meters_cfg]
    resolved = mgr.resolve_ports([sn for sn in serials if sn]) if any(serials) else {}
    taken |= {p for p in resolved.values() if p}
    available = [p for p in all_ports if p not in taken]
    assignments = []
    for idx, meter in enumerate(meters_cfg):
        mid = meter.get("meter_id", f"meter_{int(time.time())}_{idx}")
        sn = serials[idx]
        if sn:
            port = resolved.get(sn)
        else:
            preferred = meter.get("port")
            port = preferred if preferred in available else (available[0] if available else None)
            if port in available:
                available.remove(port)
        assignments.append((meter, port, mid))
    return assignments

def _connect_one(meter, port, mid, idx):
    mgr = get_manager()
    try:
        st  = meter.get("systemTitle")
        bck = meter.get("blockCipherKey")
        ath = meter.get("authKey")
        sn  = _meter_serial(meter)
        if not (st and bck and ath):
            return mid, {"success": False, "error": "systemTitle, blockCipherKey et authKey requis"}
        if not port and not sn:
            return mid, {"success": False, "error": "Aucun port disponible"}
        result = mgr.connect_single({
            "meter_id": mid, "port": port, "numero_serie": sn,
            "systemTitle": st, "blockCipherKey": bck, "authKey": ath,
            "position": meter.get("position", idx + 1),
        })
        return mid, result
    except Exception as e:
        return mid, {"success": False, "error": str(e)}

def _resolve_conn(mgr, data):
    """Trouve LA connexion visée. Priorité : numero_serie > meter_id > port.
    Renvoie (conn, None) ou (None, (réponse_json, code_http))."""
    sn  = norm_serial(data.get("numero_serie") or data.get("meter_serial"))
    mid = data.get("meter_id")
    port = data.get("port")
    conn = None
    if sn:
        conn = mgr.get_connection_by_serial(sn)
    if conn is None and mid:
        conn = mgr.get_connection(mid)
        known = getattr(conn, "numero_serie", None) if conn else None
        if conn is not None and sn and known and not same_serial(known, sn):
            return None, (jsonify({
                "success": False, "error_code": "SERIAL_MISMATCH",
                "error": f"{mid} est connecté sur le compteur n° {known}, pas n° {sn}. Commande refusée."}), 409)
    if conn is None and mid:
        conn = mgr.get_connection_by_port(mid)          # meter_id contenant en fait un nom de port
    if conn is None and port and not sn and not mid:
        conn = mgr.get_connection_by_port(port)
    if conn is None:
        what = f"n° {sn}" if sn else (mid or f"port {port}")
        return None, (jsonify({"success": False, "error": f"Compteur {what} non connecté"}), 404)
    return conn, None

# ─── Fonction d'extraction de numéro de série améliorée ────────────────────
def extract_serial_from_response(raw_response: str) -> str:
    """
    Extrait un numéro de série à partir de la réponse brute.
    Cherche d'abord une séquence de chiffres d'au moins 5 caractères.
    Sinon, renvoie None.
    """
    if not raw_response:
        return None
    # Chercher une séquence de chiffres (>= 5)
    match = re.search(r'\b(\d{5,})\b', raw_response)
    if match:
        return match.group(1)
    return None

# ─── Enregistrement des routes et des événements WebSocket ──────────────────
def register_routes(app, socketio, connections, worker_manager):
    """Enregistre les routes HTTP et les gestionnaires d'événements SocketIO."""
    # Les ports Linux (/dev/ttyUSB0) passés dans l'URL donnent "//dev/ttyUSB0" : sans ceci Flask
    # fusionne les "/" et répond par une redirection au lieu de trouver la connexion.
    app.url_map.merge_slashes = False

    @socketio.on('request_ports')
    def handle_request_ports():
        try:
            ports = [{"port": p, "description": "Alias optique GS2E", 
                      "manufacturer": "", "available": True}
                     for p in _live_ports()]
            emit_available_ports(ports)
        except Exception as e:
            logger.error(f"Erreur lors de l'énumération des ports: {e}")
            socketio.emit('available_ports', {"error": str(e)})

    @socketio.on('subscribe_connection_status')
    def handle_subscribe_connection_status():
        mgr = get_manager()
        status = mgr.get_status()
        for mid, info in status.items():
            emit_connection_status(mid, info.get("port"), info.get("connected", False),
                                   position=info.get("position"),
                                   numero_serie=info.get("numero_serie"))

    @app.after_request
    def cors(response):
        response.headers["Access-Control-Allow-Origin"]  = "*"
        response.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization, Accept"
        response.headers["Access-Control-Allow-Methods"] = "GET, POST, PUT, DELETE, OPTIONS, PATCH"
        return response

    @app.route("/api/health")
    def health():
        return jsonify({"success": True, "status": "running", "version": "2.0.0",
                        "demo_mode": isinstance(get_manager(), MockDLMSManager)})

    @app.route("/api/system/health")
    def system_health():
        return jsonify({"success": True, "status": "running"})

    @app.route("/api/ports")
    def get_ports():
        try:
            ports = [{"device": p, "description": "Alias optique GS2E",
                      "manufacturer": ""} for p in _live_ports()]
            return jsonify({"success": True, "ports": ports, "count": len(ports)})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/available-ports")
    def available_ports():
        try:
            ports = [{"port": p, "description": "Alias optique GS2E", 
                      "manufacturer": "", "available": True}
                     for p in _live_ports()]
            emit_available_ports(ports)
            return jsonify({"success": True, "ports": ports})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/test-port", methods=["POST"])
    def test_port():
        try:
            data = request.json or {}
            port = data.get("port")
            if not port:
                return jsonify({"success": False, "error": "port requis"}), 400
            if port not in FIXED_OPTICAL_PORTS:
                return jsonify({"success": False, "error": "Port refusé : seuls les alias /dev/optique_GS2E1 à /dev/optique_GS2E4 sont autorisés."}), 400
            if not os.path.exists(port):
                return jsonify({"success": False, "error": f"Alias optique absent : {port}"}), 404
            r = mreg.probe_port(port, want_ic=False, read_serial=True)
            if r.get("success"):
                mreg.registry.update(r["meter_serial"], port, r.get("ident"), r.get("manufacturer"))
            return jsonify({"success": True, "has_meter": bool(r.get("success") or r.get("ident")),
                            "meter_serial": r.get("meter_serial"),
                            "manufacturer": r.get("manufacturer"),
                            "ident": r.get("ident"), "error": r.get("error"),
                            "duration_s": r.get("duration_s")})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/status")
    def get_status():
        mgr = get_manager()
        return jsonify({
            "success": True,
            "connections": mgr.get_status(),
            "connections_count": len(mgr.connections),
            "demo_mode": isinstance(mgr, MockDLMSManager),
        })

    @app.route("/api/check-connection/<path:meter_id>")
    def check_connection(meter_id):
        try:
            mgr = get_manager()
            # le frontend peut passer un meter_id, un n° de série OU un nom de port (COM3…)
            conn = mgr.get_connection_any(meter_id) or mgr.get_connection_by_port(meter_id)
            connected = conn.is_connected() if conn else False
            return jsonify({"success": True, "meter_id": meter_id,
                            "connected": connected,
                            "port": getattr(conn, "port", None)})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/check-connection//<path:port_rest>")
    def check_connection_abs_port(port_rest):
        """Port Linux absolu : encodeURIComponent('/dev/ttyUSB0') -> /api/check-connection//dev/ttyUSB0"""
        return check_connection("/" + port_rest)

    @app.route("/api/workers")
    def get_workers():
        """État EN DIRECT de chaque port série présent (aucune liste figée) : compteur connecté
        dessus, n° de série lu, présence physique d'un compteur."""
        mgr = get_manager()
        wlist = []
        for port in _live_ports():
            conn = mgr.get_connection_by_port(port)
            scan = mreg._last_scan.get(port, {})
            sn = getattr(conn, "numero_serie", None) if conn else (scan.get("meter_serial") if scan.get("success") else None)
            wlist.append({
                "port": port,
                "worker_id": "worker_" + port.replace("/", "_").replace(":", "_"),
                "running": True,
                "connected": bool(conn and conn.is_connected()),
                "meter_id": conn.meter_id if conn else None,
                "discovered_meter_serial": sn,
                "has_physical_meter": bool(conn or scan.get("success")),
            })
        return jsonify({"success": True, "workers": wlist, "count": len(wlist)})

    @app.route("/api/all-meter-ports")
    def all_meter_ports():
        """Associations ACTUELLES (connexions ouvertes), jamais mémorisées."""
        mgr = get_manager()
        return jsonify({"success": True, "associations": {
            mid: {"port": c.port, "numero_serie": getattr(c, "numero_serie", None)}
            for mid, c in list(mgr.connections.items())}})

    @app.route("/api/meter-port/<meter_id>")
    def get_meter_port(meter_id):
        conn = get_manager().get_connection_any(meter_id)
        port = conn.port if conn else None
        return jsonify({"success": True, "port": port, "has_association": port is not None,
                        "numero_serie": getattr(conn, "numero_serie", None) if conn else None})

    @app.route("/api/meter-port/assign", methods=["POST"])
    def assign_meter_port():
        """Conservé pour compatibilité avec le frontend : rien n'est mémorisé, le lien
        compteur <-> port est lu en direct sur la connexion."""
        data = request.json or {}
        mid, port = data.get("meter_id"), data.get("port")
        if not mid or not port:
            return jsonify({"success": False, "error": "meter_id et port requis"}), 400
        conn = get_manager().get_connection_any(mid)
        emit_connection_status(mid, conn.port if conn else port, bool(conn),
                               position=data.get("position"),
                               numero_serie=getattr(conn, "numero_serie", None) if conn else None)
        return jsonify({"success": True, "persisted": False})

    @app.route("/api/meter-port/<meter_id>", methods=["DELETE"])
    def remove_meter_port(meter_id):
        return jsonify({"success": True, "persisted": False})

    @app.route("/api/discover", methods=["GET"])
    def discover():
        try:
            mgr = get_manager()
            meters = mgr.discover_meters()
            for m in meters:
                if not m.get("meter_serial") or m.get("meter_serial") == "Meter":
                    raw = m.get("raw_response", "")
                    if raw:
                        try:
                            raw_ascii = bytes.fromhex(raw).decode("ascii", errors="ignore").strip()
                            serial_extracted = extract_serial_from_response(raw_ascii)
                            if serial_extracted:
                                m["meter_serial"] = serial_extracted
                        except:
                            pass
            return jsonify({"success": True, "meters": meters, "count": len(meters)})
        except Exception as e:
            logger.error(f"/api/discover : {e}")
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/identify", methods=["POST", "GET"])
    def identify_meters():
        """Lit le n° de série de chaque port libre, EN PARALLÈLE et SANS clés
        (les clés ne sont plus nécessaires pour identifier un compteur)."""
        try:
            mgr = get_manager()
            t0 = time.time()
            if isinstance(mgr, MockDLMSManager):
                results = mgr.identify_meters(None, None, None)
            else:
                results = []
                for port in _live_ports():
                    if port in mgr.busy_ports():
                        continue
                    try:
                        r = mreg.probe_with_retry(port, want_ic=True)
                    except Exception as probe_error:
                        r = {"success": False, "error": str(probe_error)}
                    results.append({"port": port, "success": bool(r.get("success")),
                                    "meter_serial": r.get("meter_serial"),
                                    "manufacturer": r.get("manufacturer"),
                                    "ident": r.get("ident"), "error": r.get("error")})
            return jsonify({"success": True, "results": results, "count": len(results),
                            "duration": round(time.time() - t0, 1)})
        except Exception as e:
            logger.error(f"/api/identify : {e}")
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/registry")
    def get_registry():
        """Table n° de série -> port (mise à jour à chaque scan / connexion)."""
        return jsonify({"success": True, "registry": mreg.registry.snapshot()})

    @app.route("/api/connect", methods=["POST"])
    def connect():
        try:
            data = request.json or {}
            mgr  = get_manager()
            requested_port = data.get("port")
            if requested_port and requested_port not in FIXED_OPTICAL_PORTS:
                return jsonify({"success": False, "error": "Port refusé : utilisez /dev/optique_GS2E1 à /dev/optique_GS2E4."}), 400
            if "meters" in data:
                meters_cfg = data["meters"]
                if not meters_cfg:
                    return jsonify({"success": False, "error": "Liste vide"}), 400
                t0      = time.time()
                assigns = _assign_ports(meters_cfg, set(mgr.port_to_meter.keys()))
                results = {}
                with ThreadPoolExecutor(max_workers=MAX_PAR) as ex:
                    futs = {ex.submit(_connect_one, m, p, mid, i): mid
                            for i, (m, p, mid) in enumerate(assigns)}
                    for fut in as_completed(futs):
                        mid, res = fut.result()
                        results[mid] = res
                        if res.get("success"):
                            connections[mid] = {"port": res.get("port"),
                                                "connected": True,
                                                "connected_at": time.time()}
                            res["meter_id"] = mid
                elapsed   = time.time() - t0
                connected = sum(1 for r in results.values() if r.get("success"))
                return jsonify({"success": True, "total": len(meters_cfg),
                                "connected": connected,
                                "duration": round(elapsed, 1),
                                "results": results})

            st  = data.get("systemTitle", "")
            bck = data.get("blockCipherKey", "")
            ath = data.get("authKey", "")
            if not (st and bck and ath):
                return jsonify({"success": False,
                                "error": "systemTitle, blockCipherKey et authKey requis"}), 400
            mid = data.get("meter_id", f"meter_{int(time.time())}")
            sn  = _meter_serial(data)
            # Le port est résolu (et vérifié) par le gestionnaire à partir du n° de série.
            result = mgr.connect_single({
                "meter_id": mid, "port": data.get("port"), "numero_serie": sn,
                "systemTitle": st, "blockCipherKey": bck, "authKey": ath,
                "position": data.get("position"),
            })
            if result.get("success"):
                port = result.get("port")
                connections[mid] = {"port": port, "connected": True,
                                    "connected_at": time.time()}
                result.update({"port": port, "meter_id": mid})
            return jsonify(result)
        except Exception as e:
            logger.error(f"/api/connect : {e}")
            import traceback
            traceback.print_exc()
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/connect/async", methods=["POST"])
    def connect_async():
        try:
            data       = request.json or {}
            meters_cfg = data.get("meters", [])
            if not meters_cfg:
                return jsonify({"success": False, "error": "Liste vide"}), 400
            task_id = f"connect_{int(time.time())}"
            mgr     = get_manager()
            def bg():
                socketio.emit("connection_started",
                              {"task_id": task_id, "total": len(meters_cfg)})
                used    = set(mgr.port_to_meter.keys())
                assigns = _assign_ports(meters_cfg, used)
                results = {}
                with ThreadPoolExecutor(max_workers=MAX_PAR) as ex:
                    futs = {ex.submit(_connect_one, m, p, mid, i): (mid, m.get("position", i + 1))
                            for i, (m, p, mid) in enumerate(assigns)}
                    for fut in as_completed(futs):
                        mid, pos = futs[fut]
                        _, res   = fut.result()
                        results[mid] = res
                        if res.get("success"):
                            connections[mid] = {"port": res.get("port"),
                                                "connected": True,
                                                "connected_at": time.time()}
                            res["meter_id"] = mid
                        socketio.emit("connection_progress",
                                      {"task_id": task_id, "meter_id": mid,
                                       "position": pos, "success": res.get("success"),
                                       "error": res.get("error"), "port": res.get("port"),
                                       "completed": len(results), "total": len(meters_cfg)})
                connected = sum(1 for r in results.values() if r.get("success"))
                socketio.emit("connection_completed",
                              {"task_id": task_id, "success": True,
                               "total": len(meters_cfg), "connected": connected,
                               "results": results})
            threading.Thread(target=bg, daemon=True).start()
            return jsonify({"success": True, "task_id": task_id,
                            "total": len(meters_cfg)})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/disconnect", methods=["POST"])
    def disconnect():
        try:
            data = request.json or {}
            mgr  = get_manager()
            def disc_one(mid):
                result = mgr.disconnect_single(mid)
                connections.pop(mid, None)
                return mid, result
            def run(ids):
                results = {}
                with ThreadPoolExecutor(max_workers=max(1, min(MAX_PAR, len(ids) or 1))) as ex:
                    futs = {ex.submit(disc_one, mid): mid for mid in ids}
                    for fut in as_completed(futs):
                        mid, res = fut.result()
                        results[mid] = res
                return results

            if data.get("targets"):
                ids = []
                for t in data["targets"]:
                    c = mgr.get_connection_any(t)
                    ids.append(c.meter_id if c else t)
                return jsonify({"success": True, "results": run(ids)})

            if any(data.get(k) for k in ("numero_serie", "meter_serial", "meter_id", "port")):
                # Cible précise (n° de série > meter_id > port) : on ne déconnecte QUE ce compteur.
                conn, err = _resolve_conn(mgr, data)
                if err:
                    # introuvable : déjà déconnecté (ou serveur redémarré) -> pas une erreur
                    if err[1] == 404:
                        return jsonify({"success": True, "already_disconnected": True,
                                        "message": "Compteur déconnecté"})
                    return err
                _, res = disc_one(conn.meter_id)
                return jsonify(res)

            # Aucun sélecteur : déconnexion explicite de tous les compteurs
            return jsonify({"success": True, "results": run(list(mgr.connections.keys()))})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/clear-slow-cache", methods=["POST"])
    def clear_slow_cache():
        """Réinitialise la liste des codes OBIS marqués « lents » (avant une lecture globale)."""
        try:
            data = request.json or {}
            mgr = get_manager()
            if any(data.get(k) for k in ("numero_serie", "meter_serial", "meter_id", "port")):
                conn, err = _resolve_conn(mgr, data)
                if err:
                    return err
                conn.clear_slow_attrs() if hasattr(conn, "clear_slow_attrs") else None
                return jsonify({"success": True,
                                "message": f"Cache réinitialisé pour {conn.meter_id}"})
            mgr.clear_all_slow_attrs()
            return jsonify({"success": True,
                            "message": "Cache des lectures lentes réinitialisé pour toutes les connexions"})
        except Exception as e:
            logger.error(f"/api/clear-slow-cache : {e}")
            return jsonify({"success": False, "error": str(e)}), 500

    def _targets_conns(mgr, data):
        """[(clé, conn|None)] pour 'targets' (meter_id OU n° de série), sinon la cible
        unique, sinon toutes les connexions. Renvoie (liste, erreur)."""
        targets = data.get("targets") or []
        if targets:
            return [(t, mgr.get_connection_any(t)) for t in targets], None
        if any(data.get(k) for k in ("numero_serie", "meter_serial", "meter_id", "port")):
            conn, err = _resolve_conn(mgr, data)
            if err:
                return None, err
            return [(conn.meter_id, conn)], None
        return [(mid, c) for mid, c in list(mgr.connections.items())], None

    @app.route("/api/read", methods=["POST"])
    def read():
        try:
            data      = request.json or {}
            commands  = data.get("commands", [])
            bulk_mode = bool(data.get("bulk_mode", False))
            mgr       = get_manager()
            pairs, err = _targets_conns(mgr, data)
            if err:
                return err
            results = {}

            def read_one(key, conn):
                if conn is None:
                    return key, {"error": f"Compteur {key} non trouvé"}
                return key, conn.read_multiple(commands, bulk_mode=bulk_mode)

            # un compteur = un port = un thread : les compteurs sont lus en parallèle
            with ThreadPoolExecutor(max_workers=max(1, min(MAX_PAR, len(pairs)))) as ex:
                futs = [ex.submit(read_one, k, c) for k, c in pairs]
                for fut in as_completed(futs):
                    k, res = fut.result()
                    results[k] = res
            # Publication MQTT des résultats réussis
            try:
                import app as _app
                if _app._mqtt_available and _app.compteur_mqtt:
                    for meter_key, res_list in results.items():
                        conn = mgr.get_connection_any(meter_key)
                        port = getattr(conn, "port", "") if conn else ""
                        # extraire juste le nom du symlink (ex: "optique_GS2E2")
                        port_name = port.replace("/dev/", "") if port else meter_key
                        donnees = {}
                        for r in (res_list if isinstance(res_list, list) else []):
                            if isinstance(r, dict) and r.get("success"):
                                donnees[r.get("code_obis", "?")] = r.get("value")
                        if donnees:
                            _app.compteur_mqtt.publier_donnees(port_name, "direct", donnees)
            except Exception as _mqtt_err:
                logger.warning("Publication MQTT échouée : %s", _mqtt_err)

            return jsonify({"success": True, "results": results})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/write", methods=["POST"])
    def write():
        try:
            data     = request.json or {}
            commands = data.get("commands", [])
            mgr      = get_manager()
            pairs, err = _targets_conns(mgr, data)
            if err:
                return err
            results = {}

            def write_one(key, conn):
                if conn is None:
                    return key, {"error": f"Compteur {key} non trouvé"}
                return key, [conn.write_single(cmd) for cmd in commands]

            with ThreadPoolExecutor(max_workers=max(1, min(MAX_PAR, len(pairs)))) as ex:
                futs = [ex.submit(write_one, k, c) for k, c in pairs]
                for fut in as_completed(futs):
                    k, res = fut.result()
                    results[k] = res
            return jsonify({"success": True, "results": results})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/breaker", methods=["GET", "POST"])
    def breaker():
        mgr = get_manager()
        try:
            if request.method == "GET":
                data = dict(request.args)
                if not any(data.get(k) for k in ("numero_serie", "meter_serial", "meter_id", "port")):
                    return jsonify({"success": False,
                                    "error": "numero_serie, meter_id ou port requis"}), 400
                conn, err = _resolve_conn(mgr, data)
                if err:
                    return err
                res = conn.read_breaker_state()
                res.setdefault("numero_serie", getattr(conn, "numero_serie", None))
                return jsonify(res)

            data   = request.json or {}
            action = data.get("action")
            if action not in ("open", "close"):
                return jsonify({"success": False,
                                "error": "action doit être 'open' ou 'close'"}), 400
            if not (data.get("targets") or any(data.get(k) for k in
                                                ("numero_serie", "meter_serial", "meter_id", "port"))):
                return jsonify({"success": False,
                                "error": "numero_serie, meter_id, port ou targets requis"}), 400
            pairs, err = _targets_conns(mgr, data)
            if err:
                return err
            results = {}

            def breaker_one(key, conn):
                if conn is None:
                    return key, {"error": f"Compteur {key} non trouvé"}
                res = conn.control_breaker(action)
                res.setdefault("numero_serie", getattr(conn, "numero_serie", None))
                return key, res

            with ThreadPoolExecutor(max_workers=max(1, min(MAX_PAR, len(pairs)))) as ex:
                futs = [ex.submit(breaker_one, k, c) for k, c in pairs]
                for fut in as_completed(futs):
                    k, res = fut.result()
                    results[k] = res
            return jsonify({"success": True, "results": results})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/scan", methods=["POST"])
    def scan():
        try:
            data = request.json or {}
            conn, err = _resolve_conn(get_manager(), data)
            if err:
                return err
            def run_scan():
                try:
                    conn.scan_objects()
                except Exception as e:
                    logger.error(f"Scan async {conn.meter_id} : {e}")
            threading.Thread(target=run_scan, daemon=True).start()
            return jsonify({"success": True,
                            "message": "Scan démarré en arrière-plan",
                            "meter_id": conn.meter_id,
                            "numero_serie": getattr(conn, "numero_serie", None)})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/action", methods=["POST"])
    def action():
        try:
            data = request.json or {}
            obis = data.get("obis") or data.get("codeObis")
            class_id = data.get("classId", 0)
            method_index = data.get("methodIndex", 1)
            param = data.get("param", 0)
            classe = data.get("classe", "DATA")
            if not obis:
                return jsonify({"success": False, "error": "obis requis"}), 400
            if not any(data.get(k) for k in ("numero_serie", "meter_serial", "meter_id")):
                return jsonify({"success": False, "error": "numero_serie ou meter_id requis"}), 400

            conn, err = _resolve_conn(get_manager(), data)
            if err:
                return err

            if class_id == 70:
                action_type = "open" if method_index == 1 else "close"
                result = conn.control_breaker(action_type, obis)
                return jsonify({
                    "success": result.get("success", False),
                    "error": result.get("error"),
                    "new_state": result.get("new_state"),
                    "output_state": result.get("output_state"),
                    "numero_serie": getattr(conn, "numero_serie", None),
                    "invokeId": 1,
                })

            try:
                val = int(param) if param and str(param).lstrip('-').isdigit() else param
            except (ValueError, TypeError):
                val = param or 0

            if hasattr(conn, "invoke_method"):
                result = conn.invoke_method(obis, classe, method_index, val)
            else:
                result = conn.write_single({"codeObis": obis, "classe": classe,
                                            "value": val, "attrIndex": 2})
            if result.get("success"):
                return jsonify({"success": True, "invokeId": 1,
                                "returnParam": result.get("returnParam"),
                                "new_state": result.get("new_state"),
                                "value": result.get("value"),
                                "numero_serie": getattr(conn, "numero_serie", None)})
            return jsonify({"success": False,
                            "error": result.get("error", "Action échouée")}), 400
        except Exception as e:
            logger.error(f"/api/action : {e}")
            return jsonify({"success": False, "error": str(e)}), 500

    @app.route("/api/method", methods=["POST"])
    def invoke_method_route():
        try:
            data         = request.json or {}
            obis         = data.get("obis") or data.get("codeObis")
            classe       = data.get("classe", "DATA")
            method_index = int(data.get("methodIndex", 1))
            param        = data.get("param", 0)
            if not obis:
                return jsonify({"success": False, "error": "obis requis"}), 400
            conn, err = _resolve_conn(get_manager(), data)
            if err:
                return err
            if not hasattr(conn, "invoke_method"):
                return jsonify({"success": False, "error": "invoke_method non supporté"}), 501
            try:
                param = int(param) if str(param).lstrip('-').isdigit() else param
            except (ValueError, TypeError):
                pass
            return jsonify(conn.invoke_method(obis, classe, method_index, param))
        except Exception as e:
            logger.error(f"/api/method : {e}")
            return jsonify({"success": False, "error": str(e)}), 500