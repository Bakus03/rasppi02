"""
secure_client.py
Client DLMS sécurisé étendu (GMAC / AES-128-GCM).
"""
from gurux_dlms.enums.Authentication import Authentication
from gurux_dlms.enums.InterfaceType  import InterfaceType
from gurux_dlms.secure.GXDLMSSecureClient import GXDLMSSecureClient
from gurux_dlms.IGXCryptoNotifier    import IGXCryptoNotifier
from gurux_dlms.GXDLMSTranslator     import GXDLMSTranslator
from gurux_dlms.GXByteBuffer         import GXByteBuffer


class GXDLMSSecureClient2(GXDLMSSecureClient, IGXCryptoNotifier):
    """Client DLMS sécurisé — authentification HIGH_GMAC + chiffrement AES-GCM."""

    def __init__(
        self,
        useLogicalNameReferencing=False,
        clientAddress=16,
        serverAddress=1,
        forAuthentication=Authentication.NONE,
        password=None,
        interfaceType=InterfaceType.HDLC,
    ):
        GXDLMSSecureClient.__init__(
            self,
            useLogicalNameReferencing,
            clientAddress,
            serverAddress,
            forAuthentication,
            password,
            interfaceType,
        )
        self.__translator = GXDLMSTranslator()

    def onPduEventHandler(self, sender, complete, data):
        if complete:
            pass

    def onKey(self, sender, args):
        pass

    def onCrypto(self, sender, args):
        pass
