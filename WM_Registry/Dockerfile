FROM node:22-slim

WORKDIR /app

# Herramientas mínimas por si better-sqlite3 necesita compilar binario nativo
RUN apt-get update && apt-get install -y --no-install-recommends python3 make g++ \
    && rm -rf /var/lib/apt/lists/*

COPY package.json package-lock.json ./
RUN npm ci --omit=dev

COPY appRegistry.js ./

EXPOSE 8443

CMD ["node", "appRegistry.js"]