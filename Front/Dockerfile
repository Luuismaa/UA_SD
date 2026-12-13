FROM node:20-alpine
WORKDIR /app

COPY package.json server.js ./
COPY public ./public

# PUERTO: puerto HTTP del servidor del Front
# API_CENTRAL_URL: URL de API_Central accesible desde el NAVEGADOR (ej. http://<IP_PUBLICA_AWS>:3000)
ENV PUERTO=8081 \
    API_CENTRAL_URL=""

EXPOSE 8081
CMD ["node", "server.js"]