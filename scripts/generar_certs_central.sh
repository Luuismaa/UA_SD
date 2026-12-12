#!/usr/bin/env bash
# Genera los ficheros TLS del socket Monitor <-> Central con keytool (viene con el JDK).
#
# Uso:
#   export KS_PASS='contraseña del keystore'      # protege la clave privada de la Central
#   export TS_PASS='contraseña del truststore'    # protege el truststore de las WS
#   ./scripts/generar_certs_central.sh <IP pública de la Central> [carpeta de salida, por defecto certs]
#
# Genera en la carpeta de salida (que NUNCA se sube a Git):
#   central-keystore.p12  -> SECRETO. Clave privada + certificado. Solo para el servidor de la Central.
#   central.crt           -> Público. El certificado de la Central.
#   ws-truststore.p12     -> Público. Certificados en los que confían las WS (de momento, el de la Central).
#
# Las contraseñas se leen de variables de entorno (-storepass:env): así no aparecen en el historial
# de la terminal ni en la lista de procesos.
set -euo pipefail

IP_CENTRAL="${1:?Uso: $0 <IP pública de la Central> [carpeta de salida]}"
SALIDA="${2:-certs}"
: "${KS_PASS:?Define KS_PASS (contraseña del keystore)}"
: "${TS_PASS:?Define TS_PASS (contraseña del truststore)}"

mkdir -p "$SALIDA"

# 1) Par de claves RSA 2048 + certificado autofirmado (válido 1 año), dentro del keystore.
#    SAN (Subject Alternative Name): direcciones para las que vale el certificado. El Monitor
#    comprueba que la dirección a la que conecta está aquí: la IP de AWS, y localhost para probar en local.
keytool -genkeypair -alias wm-central -keyalg RSA -keysize 2048 -validity 365 \
        -storetype PKCS12 -keystore "$SALIDA/central-keystore.p12" -storepass:env KS_PASS \
        -dname "CN=wm-central, OU=SD, O=UA, L=Alicante, C=ES" \
        -ext "SAN=ip:${IP_CENTRAL},ip:127.0.0.1,dns:localhost,dns:wm-central"

# 2) Sacar el certificado PÚBLICO (sin la clave privada) a un fichero de texto (-rfc = formato PEM)
keytool -exportcert -alias wm-central -rfc \
        -keystore "$SALIDA/central-keystore.p12" -storepass:env KS_PASS \
        -file "$SALIDA/central.crt"

# 3) Meter ese certificado en el truststore de las WS (-noprompt: sin preguntar "¿confiar?")
#    Más adelante se añade aquí también el certificado del Registry con otro -importcert.
keytool -importcert -noprompt -alias wm-central -file "$SALIDA/central.crt" \
        -storetype PKCS12 -keystore "$SALIDA/ws-truststore.p12" -storepass:env TS_PASS

echo "Listo en '$SALIDA/'. Comprobar con:"
echo "  keytool -list -v -keystore $SALIDA/central-keystore.p12 -storepass:env KS_PASS"
