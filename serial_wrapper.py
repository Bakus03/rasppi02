"""
serial_wrapper.py
Wrapper PySerial compatible Gurux — émission HDLC temps réel via WebSocket.
"""
import serial
import time
import binascii


class DummyContext:
    def __enter__(self): return self
    def __exit__(self, *_): return False


class PySerialWrapper:
    def __init__(self, port):
        self.port       = port
        self.serial     = None
        self._is_open   = False
        self._baudRate  = 300
        self._dataBits  = 7
        self._parity    = serial.PARITY_EVEN
        self._stopBits  = serial.STOPBITS_ONE
        self.timeout    = 60
        self.eop        = None
        self.hdlc_trace = None

    # ── Propriétés ──────────────────────────────────────────────────────────

    @property
    def baudRate(self):
        return self._baudRate

    @baudRate.setter
    def baudRate(self, v):
        self._baudRate = v
        if self.serial and self._is_open:
            self.serial.baudrate = v

    @property
    def dataBits(self):
        return self._dataBits

    @dataBits.setter
    def dataBits(self, v):
        self._dataBits = v
        if self.serial and self._is_open:
            self.serial.bytesize = {7: serial.SEVENBITS, 8: serial.EIGHTBITS}.get(v, serial.EIGHTBITS)

    @property
    def parity(self):
        return self._parity

    @parity.setter
    def parity(self, v):
        MAP = {0: serial.PARITY_NONE, 1: serial.PARITY_ODD, 2: serial.PARITY_EVEN}
        if isinstance(v, str):
            p = v
        else:
            p = MAP.get(int(v) if hasattr(v, "value") else v, serial.PARITY_NONE)
        self._parity = p
        if self.serial and self._is_open:
            self.serial.parity = p

    @property
    def stopBits(self):
        return self._stopBits

    @stopBits.setter
    def stopBits(self, v):
        MAP = {1: serial.STOPBITS_ONE, 2: serial.STOPBITS_TWO}
        if isinstance(v, (int, float)) and v in (1, 1.5, 2):
            s = v
        else:
            s = MAP.get(int(v) if hasattr(v, "value") else v, serial.STOPBITS_ONE)
        self._stopBits = s
        if self.serial and self._is_open:
            self.serial.stopbits = s

    # ── Ouverture / fermeture ────────────────────────────────────────────────

    def open(self):
        BS = {7: serial.SEVENBITS, 8: serial.EIGHTBITS}
        self.serial = serial.Serial(
            port=self.port,
            baudrate=self._baudRate,
            bytesize=BS.get(self._dataBits, serial.SEVENBITS),
            parity=self._parity,
            stopbits=self._stopBits,
            timeout=self.timeout,
        )
        self._is_open = True

    def close(self):
        if self.serial and self._is_open:
            self.serial.close()
            self._is_open = False

    def isOpen(self):
        return self._is_open

    # ── Émission trame ───────────────────────────────────────────────────────

    def _emit(self, direction: str, data: bytes):
        if not data:
            return
        if self.hdlc_trace:
            self.hdlc_trace.add_frame(direction, data)
        else:
            ts  = time.strftime("%H:%M:%S")
            hex_str = " ".join(f"{b:02X}" for b in data)
            print(f"{direction}: {ts}    {hex_str}")

    # ── Écriture ─────────────────────────────────────────────────────────────

    def write(self, data):
        if isinstance(data, str):
            data = data.encode("ascii")
        elif isinstance(data, (list, bytearray)):
            data = bytes(data)
        if data:
            self._emit("TX", data)
        n = self.serial.write(data)
        self.serial.flush()
        return n

    def send(self, data, receiver=None):
        return self.write(data)

    def read(self, size=1):
        data = self.serial.read(size)
        return list(data) if data else []

    def inWaiting(self):
        """Nombre d'octets disponibles dans le buffer d'entree.
        Requis par dlms_service._send_with_retry / _send_mode_e_identification,
        qui appellent media.inWaiting() (convention Gurux) au lieu de
        serial.in_waiting (convention pyserial)."""
        if self.serial and self._is_open:
            return self.serial.in_waiting
        return 0

    # ── Réception ────────────────────────────────────────────────────────────

    def receive(self, args):
        data       = bytearray()
        start      = time.time()
        wait_s     = getattr(args, "waitTime", self.timeout * 1000) / 1000.0
        eop        = getattr(args, "eop", None)

        eop_byte = None
        if eop is not None:
            if isinstance(eop, str) and len(eop) == 1:
                eop_byte = ord(eop)
            elif isinstance(eop, int):
                eop_byte = eop
            elif isinstance(eop, bytes):
                eop_byte = eop[0]

        if eop_byte is not None:
            hdlc_mode     = (eop_byte == 0x7E)
            found_opening = False
            while True:
                if self.serial.in_waiting > 0:
                    b = self.serial.read(1)
                    if b:
                        data.extend(b)
                        if b[0] == eop_byte:
                            if hdlc_mode:
                                if not found_opening:
                                    found_opening = True
                                elif len(data) > 1:
                                    break
                            else:
                                break
                if time.time() - start > wait_s:
                    break
                time.sleep(0.001)
        else:
            count    = getattr(args, "count", None) or getattr(args, "Count", None) or 1
            received = self.serial.read(count)
            if received:
                data.extend(received)

        if data:
            self._emit("RX", bytes(data))

        if hasattr(args, "reply"):
            args.reply = data if data else None
        return len(data) > 0

    # ── Utilitaires ──────────────────────────────────────────────────────────

    def resetByteCounters(self): pass
    def getBytesSent(self): return 0
    def getBytesReceived(self): return 0
    def getSynchronous(self): return DummyContext()

    def resetSynchronousBuffer(self):
        if self.serial and self._is_open:
            self.serial.reset_input_buffer()
            self.serial.reset_output_buffer()