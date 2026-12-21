"""
dlms_reader.py - Lecteur DLMS bas niveau — timeouts, Mode-E IEC 62056-21, multi-blocs.
"""
import time
import logging
from gurux_common.io import Parity, StopBits
from gurux_common    import ReceiveParameters, TimeoutException
from gurux_dlms      import GXByteBuffer, GXReplyData, GXDLMSException
from gurux_dlms.enums import InterfaceType, DataType
from gurux_net import GXNet

logger = logging.getLogger("DLMSReader")
MAX_RETRIES = 3

class GXDLMSReader:
    def __init__(self, client, media, trace, invocationCounter):
        self.replyBuff         = bytearray(8 + 1024)
        self.waitTime          = 10000   # 30s pour les lectures lourdes
        self.trace             = trace
        self.media             = media
        self.invocationCounter = invocationCounter
        self.client            = client
        self.maxRetries        = MAX_RETRIES   # ajustable (ex. 1 pour les lectures de repli en lecture globale)

    def readDLMSPacket(self, data, reply=None):
        if not reply:
            reply = GXReplyData()
        if isinstance(data, bytearray):
            self._readDLMSPacket2(data, reply)
        elif data:
            for it in data:
                reply.clear()
                self._readDLMSPacket2(it, reply)

    def _readDLMSPacket2(self, data, reply):
        if not data:
            return
        notify = GXReplyData()
        reply.error = 0
        eop = 0x7E
        if self.client.interfaceType == InterfaceType.WRAPPER and isinstance(self.media, GXNet):
            eop = None
        p = ReceiveParameters()
        p.eop      = eop
        p.allData  = True
        p.waitTime = self.waitTime
        p.Count    = 5 if eop is not None else 8
        self.media.eop = eop
        rd = GXByteBuffer()
        with self.media.getSynchronous():
            if not reply.isStreaming():
                self.media.send(data)
            pos = 0
            try:
                while not self.client.getData(rd, reply, notify):
                    if notify.data.size != 0:
                        if not notify.isMoreData():
                            notify.clear()
                        continue
                    if not p.eop:
                        p.count = self.client.getFrameSize(rd)
                    while not self.media.receive(p):
                        pos += 1
                        if pos >= self.maxRetries:
                            raise TimeoutException("Compteur ne répond pas.")
                        logger.warning(f"Pas de réponse, renvoi tentative {pos}/{self.maxRetries}…")
                        self.media.send(data, None)
                    rd.set(p.reply)
                    p.reply = None
            except Exception as e:
                raise e
            if reply.error != 0:
                raise GXDLMSException(reply.error)

    def readDataBlock(self, data, reply):
        if not data:
            return True
        if isinstance(data, list):
            for it in data:
                reply.clear()
                self.readDataBlock(it, reply)
            return reply.error == 0
        else:
            self.readDLMSPacket(data, reply)
            blocks = 0
            while reply.isMoreData():
                blocks += 1
                data = None if reply.isStreaming() else self.client.receiverReady(reply)
                self.readDLMSPacket(data, reply)
            if blocks:
                sz = reply.data.size if hasattr(reply.data, "size") else "?"
                logger.info(f"readDataBlock : {blocks} blocs supplémentaires, data.size={sz}")

    def initializeOpticalHead(self):
        if self.client.interfaceType != InterfaceType.HDLC_WITH_MODE_E:
            return
        p = ReceiveParameters()
        p.allData  = True
        p.eop      = "\n"
        p.waitTime = self.waitTime
        with self.media.getSynchronous():
            self.media.send("/?!\r\n")
            if not self.media.receive(p):
                raise Exception("Pas de réponse du compteur à /?!")
            if not p.reply or len(p.reply) == 0:
                raise Exception("Réponse vide reçue")
            if "/?!\r\n".encode() == p.reply:
                p.reply = None
                if not self.media.receive(p):
                    raise Exception("Pas de réponse après écho")
        if not p.reply or p.reply[0] != ord("/"):
            raise Exception("Réponse invalide : " + str(p.reply))
        baudrate_char = chr(p.reply[4])
        BAUD_MAP = {"0": 300, "1": 600, "2": 1200, "3": 2400,
                    "4": 4800, "5": 9600, "6": 19200}
        bitrate = BAUD_MAP.get(baudrate_char, 9600)
        logger.info(f"Baudrate compteur : {bitrate} (char='{baudrate_char}')")
        ack = bytearray([0x06, ord("2"), ord(baudrate_char), ord("2"), 13, 10])
        p.reply = None
        with self.media.getSynchronous():
            self.media.send(ack)
            time.sleep(1.5)
            p.waitTime = 200
            self.media.receive(p)
            self.media.dataBits = 8
            self.media.parity   = Parity.NONE
            self.media.stopBits = StopBits.ONE
            self.media.baudRate = bitrate
            time.sleep(3)

    def readList(self, list_):
        """Lit plusieurs attributs en UNE requête GET-with-list (gurux readList).
        list_ = [(objet, index_attribut), ...]. Lève une exception si la réponse
        est incomplète : l'appelant se replie alors sur des lectures unitaires."""
        if not list_:
            return
        data = self.client.readList(list_)
        reply = GXReplyData()
        values = []
        for it in data:
            self.readDataBlock(it, reply)
            if reply.value:
                values.extend(reply.value)
            reply.clear()
        if len(values) != len(list_):
            raise ValueError("Invalid reply. Read items count do not match.")
        self.client.updateValues(list_, values)

    def read(self, item, attributeIndex):
        data  = self.client.read(item, attributeIndex)[0]
        reply = GXReplyData()
        self.readDataBlock(data, reply)
        if item.getDataType(attributeIndex) == DataType.NONE:
            item.setDataType(attributeIndex, reply.valueType)
        return self.client.updateValue(item, attributeIndex, reply.value)