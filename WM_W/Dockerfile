FROM maven:3.9-eclipse-temurin-17 AS builder

WORKDIR /build
COPY . .
RUN mvn -B -DskipTests -pl WM_W -am package

FROM eclipse-temurin:17-jre-alpine

WORKDIR /app
COPY --from=builder /build/WM_W/target/WM_W.jar app.jar

# El fichero ciudades.txt no se incluye en la imagen; debe montarse por volumen
ENV FICHERO_CIUDADES=/app/ciudades.txt

ENTRYPOINT ["java", "-jar", "app.jar"]