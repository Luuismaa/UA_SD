# Imagen de WM_W. Se construye DESDE LA RAÍZ del repo (necesita el pom padre y common):
#   docker build -f WM_W/Dockerfile -t wm-w .

# ---- Etapa 1: compilar con Maven + JDK 17 ----
FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY . .
RUN mvn -q -B -pl WM_W -am package -DskipTests

# ---- Etapa 2: ejecutar solo con JRE 17 ----
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /src/WM_W/target/WM_W.jar app.jar

ENV OPENWEATHER_API_KEY="" \
    CIUDAD="Alicante,ES" \
    INTERVALO_S="0"

CMD exec java -jar app.jar "$OPENWEATHER_API_KEY" "$CIUDAD" "$INTERVALO_S"