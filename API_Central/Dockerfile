# Imagen de API_Central. Se construye DESDE LA RAÍZ del repo (necesita el pom padre):
#   docker build -f API_Central/Dockerfile -t wm-api-central .

# ---- Etapa 1: compilar con Maven + JDK 17 (solo sirve para generar el jar) ----
FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY . .
# -pl API_Central -am: compila API_Central y lo que necesite, nada más
RUN mvn -q -B -pl API_Central -am package

# ---- Etapa 2: ejecutar con solo el JRE 17 (imagen final, más ligera) ----
# No Alpine: la librería nativa de SQLite necesita glibc
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /src/API_Central/target/API_Central.jar app.jar

# La BD es la MISMA que la de la Central y el Registry: en el despliegue se monta aquí el mismo
# volumen Docker que usan ellos (D2). La API no la crea: si no está, responde 503
RUN mkdir -p /data

# Parámetros por variables de entorno (nada fijo en el código):
#   PUERTO           puerto HTTP de la API (abrirlo en el Security Group: lo usa el Front desde el navegador)
#   RUTA_DB          la SQLite compartida
#   API_CENTRAL_KEY  clave de las escrituras de WM_W (obligatoria, sin valor por defecto). Se pasa al
#                    arrancar con -e o --env-file, nunca escrita aquí ni en Git
#   TZ               zona horaria de las fechas (latidos, auditoría), la misma que la Central
ENV PUERTO=3000 \
    RUTA_DB=/data/central.db \
    TZ=Europe/Madrid
EXPOSE 3000

CMD ["java", "-jar", "app.jar"]
