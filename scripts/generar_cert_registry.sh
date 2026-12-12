#!/usr/bin/env bash
# Genera el certificado HTTPS de WM_Registry con openssl y lo añade al truststore de las WS.
#
# Uso (después de scripts/generar_certs_central.sh, que crea el truststore):
#   export TS_PASS='contraseña del truststore'    # la misma que se usó para la Central
#   ./scripts/generar_cert_registry.sh <IP pública del Registry> [carpeta de salida, por defecto certs]
#
# Genera en la carpeta de salida (que NUNCA se sube a Git):
#   registry-key.pem   -> SECRETO. Clave privada del Registry (Node la lee de TLS_KEY).
#   registry-cert.pem  -> Público. Certificado del Registry (Node lo lee de TLS_CERT).
#   ws-truststore.p12  -> Se le añade el certificado del Registry (alias wm-registry), junto al de la Central.
#
# Node usa ficheros PEM (texto) y no PKCS12 como Java: por eso aquí se usa openssl y no keytool.
set -euo pipefail

IP_REGISTRY="${1:?Uso: $0 <IP pública del Registry> [carpeta de salida]}"
SALIDA="${2:-certs}"
: "${TS_PASS:?Define TS_PASS (contraseña del truststore de las WS)}"

mkdir -p "$SALIDA"

# 1) Clave privada RSA 2048 + certificado autofirmado (1 año) en un solo comando.
#    -nodes: la clave privada no se cifra con contraseña (Node la lee al arrancar sin preguntar);
#            por eso se protege con permisos y montándola de solo lectura.
#    subjectAltName (SAN): el HttpClient de Java del Monitor SIEMPRE comprueba que la IP a la que
#    conecta está aquí. Sin SAN, rechaza el certificado aunque confíe en él.
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
        -keyout "$SALIDA/registry-key.pem" -out "$SALIDA/registry-cert.pem" \
        -subj "/CN=wm-registry/OU=SD/O=UA/L=Alicante/C=ES" \
        -addext "subjectAltName=IP:${IP_REGISTRY},IP:127.0.0.1,DNS:localhost,DNS:wm-registry"

# Solo el propietario puede leer la clave privada
chmod 600 "$SALIDA/registry-key.pem"

# 2) Meter el certificado en el truststore de las WS. Si ya había uno de una ejecución anterior,
#    se borra antes: keytool no deja importar dos veces el mismo alias.
if keytool -list -alias wm-registry -keystore "$SALIDA/ws-truststore.p12" -storepass:env TS_PASS >/dev/null 2>&1; then
    keytool -delete -alias wm-registry -keystore "$SALIDA/ws-truststore.p12" -storepass:env TS_PASS
fi
keytool -importcert -noprompt -alias wm-registry -file "$SALIDA/registry-cert.pem" \
        -storetype PKCS12 -keystore "$SALIDA/ws-truststore.p12" -storepass:env TS_PASS

echo "Listo en '$SALIDA/'. El truststore de las WS contiene ahora:"
keytool -list -keystore "$SALIDA/ws-truststore.p12" -storepass:env TS_PASS | grep -i trustedCertEntry
