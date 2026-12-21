import os
import glob
import subprocess

PORTS_DEFINIS = [
    "optique_GS2E1",
    "optique_GS2E2",
    "optique_GS2E3",
    "optique_GS2E4",
    "optique_GS2E5",
    "optique_GS2E2_CPT1",
    "optique_GS2E2_CPT2",
    "optique_GS2E2_CPT3",
    "optique_GS2E2_CPT4"
]

FICHIER_CONFIG = "/etc/udev/rules.d/99-ports-serie.rules"

# =========================================
# Infos périphérique
# =========================================
def get_device_info(port):
    result = subprocess.run(
        ['udevadm', 'info', '--query=property', '--name', port],
        capture_output=True, text=True
    )
    props = {}
    for line in result.stdout.splitlines():
        if '=' in line:
            k, v = line.split('=', 1)
            props[k] = v
    return {
        "serial": props.get("ID_SERIAL", "UNKNOWN"),
        "path": props.get("ID_PATH", None),
        "kernel": os.path.basename(port)
    }

# =========================================
# Détection des ports réels
# =========================================
def detecter_ports_reels():
    return sorted(glob.glob('/dev/ttyUSB*') + glob.glob('/dev/ttyACM*'))

# =========================================
# Lire règles existantes
# =========================================
def lire_regles():
    regles = {}
    if not os.path.exists(FICHIER_CONFIG):
        return regles
    with open(FICHIER_CONFIG, "r") as f:
        for ligne in f:
            ligne = ligne.strip()
            if 'SYMLINK+=' in ligne:
                nom = ligne.split('SYMLINK+=')[1].split('"')[1]
                regles[nom] = ligne
    return regles

# =========================================
# Créer règle udev
# =========================================
def creer_regle(nom, info):
    if info["serial"] != "UNKNOWN":
        identifiant = f'ENV{{ID_SERIAL}}=="{info["serial"]}"'
    elif info["path"]:
        identifiant = f'ENV{{ID_PATH}}=="{info["path"]}"'
    else:
        print(" Aucun identifiant fiable")
        return None
    return f'SUBSYSTEM=="tty", {identifiant}, SYMLINK+="{nom}", MODE="0660", GROUP="dialout"'

# =========================================
# Sauvegarder les règles
# =========================================
def sauvegarder(regles):
    if os.path.exists(FICHIER_CONFIG):
        os.system(f"cp {FICHIER_CONFIG} {FICHIER_CONFIG}.bak")
    with open(FICHIER_CONFIG, "w") as f:
        for regle in regles:
            f.write(regle.strip() + "\n")
    os.chmod(FICHIER_CONFIG, 0o644)
    subprocess.run(["udevadm", "control", "--reload-rules"])
    subprocess.run(["udevadm", "trigger"])
    subprocess.run(["udevadm", "settle"])

# =========================================
# Setup principal
# =========================================
def setup_gs2e_ports():
    if os.geteuid() != 0:
        print(" Lance avec sudo UNE FOIS")
        return

    ports_reels = detecter_ports_reels()
    if not ports_reels:
        print(" Aucun périphérique détecté")
        return

    regles_existantes = lire_regles()
    noms_disponibles = PORTS_DEFINIS.copy()
    regles_nouvelles = []

    for port in ports_reels:
        info = get_device_info(port)
        deja = False
        nom_fix = None

        for nom, ligne in regles_existantes.items():
            if info["serial"] in ligne or (info["path"] and info["path"] in ligne):
                deja = True
                nom_fix = nom
                break

        if deja:
            print(f" /dev/{nom_fix} déjà configuré")
            continue

        nom_fix = next((n for n in noms_disponibles if n not in regles_existantes), None)
        if not nom_fix:
            print(f" Plus de noms dispo pour {port}")
            continue

        regle = creer_regle(nom_fix, info)
        if regle:
            regles_nouvelles.append(regle)
            noms_disponibles.remove(nom_fix)
            print(f" {port} → /dev/{nom_fix}")

    if regles_nouvelles:
        sauvegarder(list(regles_existantes.values()) + regles_nouvelles)
        print("🎯 Configuration terminée")

# =========================================
# Classe pour backend 
# =========================================
class SerialPortDetector:

    @staticmethod
    def setup_ports():
        setup_gs2e_ports()

    @staticmethod
    def list_ports():
        """
        Format attendu par ton API Flask
        """
        ports = []
        for nom in PORTS_DEFINIS:
            path = f"/dev/{nom}"
            if os.path.exists(path):
                ports.append({
                    "device": path,
                    "name": nom
                })
        return ports

    @staticmethod
    def detect_ports():
        """
        Liste simple des ports existants
        """
        return [f"/dev/{nom}" for nom in PORTS_DEFINIS if os.path.exists(f"/dev/{nom}")]

# =========================================
# CLI
# =========================================
if __name__ == "__main__":
    setup_gs2e_ports()
    print("Ports détectés :", SerialPortDetector.detect_ports())