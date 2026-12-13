FROM maven:3.9-eclipse-temurin-17 AS builder

WORKDIR /build
COPY . .
RUN mvn -B -DskipTests -pl WM_W -am package

FROM eclipse-temurin:17-jre

WORKDIR /app
COPY --from=builder /build/WM_W/target/WM_W.jar app.jar

# La carpeta /clima debe montarse por volumen (contiene ciudades.txt)
ENV FICHERO_CIUDADES=/clima/ciudades.txt

ENTRYPOINT ["java", "-jar", "app.jar"]