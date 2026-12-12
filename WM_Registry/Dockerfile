FROM node:22-slim

WORKDIR /app

# Herramientas mínimas por si better-sqlite3 necesita compilar binario nativo
RUN apt-get update && apt-get install -y --no-install-recommends python3 make g++ \
    && rm -rf /var/lib/apt/lists/*

COPY package.json package-lock.json ./
RUN npm ci --omit=dev

COPY appRegistry.js ./

# Configuración por variables de entorno (nada fijo en el código):
#   PUERTO            puerto HTTPS (por defecto 8443, abierto en el Security Group de AWS)
#   RUTA_DB           SQLite compartida con la Central (/data/central.db). Volumen común con wm-central:
#                     la BD la crea la Central; si no existe, el Registry sale con error.
#   REGISTRY_API_KEY  clave común que piden todas las peticiones (obligatoria, con -e o --env-file)
#   TOKEN_DURACION_S  validez del token en segundos (por defecto 3600)
#   TLS_CERT, TLS_KEY certificado y clave privada (scripts/generar_cert_registry.sh). NO van en la
#                     imagen (es pública): se montan de solo lectura -> -v /home/ubuntu/certs:/certs:ro

EXPOSE 8443

CMD ["node", "appRegistry.js"]