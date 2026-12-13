#!/usr/bin/env bash
# Prepara TODO lo secreto del despliegue, en tu ordenador (aquí están keytool y openssl):
# certificados con la IP de AWS, contraseñas y claves, y dos "paquetes para pegar".
#
# Uso (desde la raíz del repo):
#   ./scripts/preparar_cloud.sh <IP pública (Elastic IP) de la EC2 WM-Central> [IP:puerto de Kafka] [carpeta]
#   ./scripts/preparar_cloud.sh 184.194.154.93
#
# Genera en la carpeta (por defecto "desplegar/", que NUNCA se sube a Git):
#   certs/            certificados (los de clave privada solo van al servidor)
#   cloud.env         contraseñas de la parte cloud -> será el ".env" del servidor
#   lab.env           lo que necesitan los PCs del laboratorio (direcciones, claves, truststore)
#   pegar_en_aws.txt  un bloque que se pega en la terminal de la EC2 y deja allí .env y certs/
#   pegar_en_lab.txt  un bloque que se pega en un PC del laboratorio y deja lab.env y certs/
#
# ¿Por qué "pegar"? Las EC2 se manejan con EC2 Instance Connect (la terminal del navegador), que
# no sube ficheros. Se empaquetan (tar), se pasan a texto (base64) y se pegan; en el otro lado
# se deshace. Los secretos van solo por tu portapapeles: ni a GitHub ni a Docker Hub.
set -euo pipefail

IP="${1:?Uso: $0 <IP pública de la EC2 WM-Central> [IP:puerto Kafka] [carpeta]}"
KAFKA="${2:-18.211.92.44:9092}"
DIR="${3:-desplegar}"
RAIZ="$(cd "$(dirname "$0")/.." && pwd)"

if [ -e "$DIR/cloud.env" ]; then
    # Regenerar cambiaría las contraseñas y los certificados: habría que volver a copiar todo al
    # servidor Y a los laboratorios. Mejor que sea una decisión consciente.
    echo "Ya existe $DIR/cloud.env. Si de verdad quieres empezar de cero: rm -rf $DIR" >&2
    exit 1
fi
mkdir -p "$DIR/certs"
chmod 700 "$DIR"

# 1) Secretos aleatorios (openssl rand: generador criptográfico). Nada inventado a mano.
export KS_PASS="$(openssl rand -hex 24)"         # protege la clave privada de la Central
export TS_PASS="$(openssl rand -hex 24)"         # integridad del truststore de las WS
REGISTRY_API_KEY="$(openssl rand -hex 32)"       # la piden todas las llamadas al Registry
API_CENTRAL_KEY="$(openssl rand -hex 32)"        # la pide API_Central para las escrituras de WM_W

# 2) Certificados con la IP pública en el SAN (los scripts que ya usábamos en local)
"$RAIZ/scripts/generar_certs_central.sh" "$IP" "$DIR/certs" > /dev/null
"$RAIZ/scripts/generar_cert_registry.sh" "$IP" "$DIR/certs" > /dev/null

# 3) Ficheros de configuración
cat > "$DIR/cloud.env" <<EOF
# .env de la parte cloud (EC2 WM-Central). Lo lee docker compose. NO subir a Git.
KAFKA_BROKER=$KAFKA
KEYSTORE_PASSWORD=$KS_PASS
REGISTRY_API_KEY=$REGISTRY_API_KEY
API_CENTRAL_KEY=$API_CENTRAL_KEY
# Validez del token de las WS en segundos (3600 = 1 h; 120 para enseñar la caducidad en la demo)
TOKEN_DURACION_S=3600
EOF
cat > "$DIR/lab.env" <<EOF
# Configuración de los PCs del laboratorio. Uso: docker compose --env-file lab.env -f compose-ws.yml ...
CENTRAL_IP=$IP
KAFKA_IP=$KAFKA
REGISTRY_URL=https://$IP:8443
REGISTRY_API_KEY=$REGISTRY_API_KEY
TRUSTSTORE_PATH=/certs/ws-truststore.p12
TRUSTSTORE_PASSWORD=$TS_PASS
API_CENTRAL_URL=http://$IP:3000
API_CENTRAL_KEY=$API_CENTRAL_KEY
EOF
chmod 600 "$DIR/cloud.env" "$DIR/lab.env"

# 4) Paquetes para pegar. COPYFILE_DISABLE y --no-mac-metadata: que el tar del Mac no meta
#    ficheros ocultos "._*" ni atributos que el tar de Linux no entiende. ustar: formato simple.
#    Se comprime con gzip aparte (no con tar -z): el tar del Mac rellena su salida hasta 10 KB.
empaquetar() {   # <directorio de trabajo> <ficheros...>
    local d="$1"; shift
    (cd "$d" && COPYFILE_DISABLE=1 tar --no-mac-metadata --format ustar -cf - "$@") | gzip -9 | base64 | fold -w 76
}
TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/aws/certs" "$TMP/lab/certs"
cp "$DIR/cloud.env" "$TMP/aws/.env"
cp "$DIR/certs/central-keystore.p12" "$DIR/certs/registry-cert.pem" "$DIR/certs/registry-key.pem" "$TMP/aws/certs/"
cp "$DIR/lab.env" "$TMP/lab/lab.env"
cp "$DIR/certs/ws-truststore.p12" "$TMP/lab/certs/"

{
    echo "cd ~/UA_SD && mkdir -p certs && base64 -d <<'FIN_WM' | tar xzf - && chmod 600 .env certs/* && ls -l .env certs"
    empaquetar "$TMP/aws" .env certs/central-keystore.p12 certs/registry-cert.pem certs/registry-key.pem
    echo "FIN_WM"
} > "$DIR/pegar_en_aws.txt"
{
    echo "mkdir -p ~/wm-lab/certs && cd ~/wm-lab && base64 -d <<'FIN_WM' | tar xzf - && ls -l lab.env certs"
    empaquetar "$TMP/lab" lab.env certs/ws-truststore.p12
    echo "FIN_WM"
} > "$DIR/pegar_en_lab.txt"
chmod 600 "$DIR/pegar_en_aws.txt" "$DIR/pegar_en_lab.txt"

echo "Listo en '$DIR/' (fuera de Git). Certificados válidos para $IP, Kafka en $KAFKA."
echo "  Servidor:     pbcopy < $DIR/pegar_en_aws.txt   y pegarlo en la terminal de la EC2 WM-Central"
echo "  Laboratorio:  $DIR/pegar_en_lab.txt (o copiar lab.env y certs/ws-truststore.p12 en un USB)"
echo "Guarda una copia de '$DIR/': sin ella no se pueden configurar más PCs del laboratorio."
