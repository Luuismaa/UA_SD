# Imagen de WM_Registry (Node.js + Express sobre HTTPS)
#   docker build -f WM_Registry/Dockerfile -t wm-registry ./WM_Registry

FROM node:20-alpine
WORKDIR /app

RUN apk add --no-cache openssl

COPY package*.json ./
RUN npm install --omit=dev

COPY appRegistry.js estaciones.json ./

RUN mkdir -p /app/certs /data && \
    openssl req -x509 -newkey rsa:2048 -nodes \
      -keyout /app/certs/key.pem \
      -out /app/certs/cert.pem \
      -days 365 \
      -subj "/CN=wm-registry"

ENV PORT=8443 \
    FICHERO_DATOS=/data/estaciones.json \
    SSL_KEY_PATH=/app/certs/key.pem \
    SSL_CERT_PATH=/app/certs/cert.pem \
    TOKEN_TTL_S=3600

EXPOSE 8443

CMD ["npm", "start"]