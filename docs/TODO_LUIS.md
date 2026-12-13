# To-do de Luis (Release 2)

En orden: cada bloque desbloquea al siguiente o a Jaime. Las referencias "§" son secciones de [DISENO_R2.md](DISENO_R2.md).

- 🔴 Imprescindible: lo mira la guía de corrección.
- 🟡 Si da tiempo.

Tiempo estimado total: unas 15 h. Hay 14 h entre sábado y domingo, más las pruebas y la memoria, así que **vamos justos**. Si algo se retrasa, se recortan primero los 🟡.

---

## SÁBADO

### Bloque 0. Preparación (15 min)
- [ ] Trabajar en la rama `luis` con lo último de `develop` (`git merge develop`).
- [ ] Commit de `docs/DISENO_R2.md` y `docs/TODO_LUIS.md`. Avisar a Jaime para que lea las secciones 6, 8, 10 y 11.

### Bloque 1. `Cifrado.java` en `common` (1 h) 🔴 → desbloquea a Jaime
- [ ] `MensajeNoComprensibleException`.
- [ ] `generarClave()`, `cifrar(texto, clave)`, `descifrar(mensaje, clave)`, `estaCifrado(mensaje)` (§4).
- [ ] Prueba: cifrar y descifrar da el original; con otra clave → excepción; con un byte alterado → excepción; el mismo texto dos veces da cifrados distintos.
- [ ] Subir a `develop` y avisar a Jaime.

**Hecho cuando:** Jaime puede usarla desde el Engine y el Monitor.

### Bloque 2. TLS en los sockets (1 h) 🔴
- [ ] `SocketServer`: opción TLS con `SSLServerSocketFactory`, keystore desde `KEYSTORE_PATH` y `KEYSTORE_PASSWORD`.
- [ ] `SocketClient`: opción TLS con truststore (la usará el Monitor de Jaime).
- [ ] `keytool`: keystore de la Central (con la IP de AWS en el SAN), exportar su certificado y crear el truststore de las WS.
- [ ] Dockerfile y CMD de la Central: variables nuevas y keystore montado como volumen (nunca en la imagen).

**Hecho cuando:** un cliente TLS conecta e intercambia tramas, y un cliente sin TLS falla.

### Bloque 3. Migración de la BD (45 min) 🔴 → desbloquea el Registry
- [x] `BaseDatos.inicializar()`: `PRAGMA journal_mode=WAL` y `busy_timeout=3000`.
- [x] Añadir las columnas nuevas de `estacion` solo si faltan (`PRAGMA table_info`) y crear `estado_ws`, `clima`, `componente` y `auditoria` (§3).
- [x] Quitar las estaciones de `datos_iniciales.sql`.
- [x] La Central muestra solo las estaciones con `registrada = 1`.
- [x] Métodos nuevos: leer credenciales de una WS, guardar y borrar la clave AES, marcar como revocada.
- [ ] Avisar a Jaime: el Registry ya puede escribir en `estacion`.

### Bloque 4. Auditoría (45 min) 🔴
- [x] Clase `Auditoria.registrar(actor, ip, accion, resultado, descripcion)`: hace un INSERT y saca una línea por consola. **Nunca lanza excepciones** y nunca recibe secretos.

### Bloque 5. `AUTH` y `REAUTH` con token (1 h 30 min) 🔴
- [x] `ManejadorMonitor`: aceptar `AUTH#id#token` y `REAUTH#id#token`, con las comprobaciones de §5 en orden.
- [x] Reutilizar la clave si ya existe (D12) o generar una nueva → `AUTH_OK#id#clave`. Rechazos con `AUTH_KO#id#motivo`.
- [x] La ubicación se lee de la BD (ya no viene en el `AUTH`). Si la WS se registró después de arrancar la Central, se carga en ese momento.
- [x] Después del AUTH, todos los mensajes van con `ENC#`: descifrar `LATIDO`, `FUGA`, `FUGA_RESUELTA` y `CLAVE_OK`.
- [x] Guardar la IP del Monitor y auditar cada AUTH (OK y KO) con la IP.

**Hecho cuando:** con una WS dada de alta, el `AUTH` correcto recibe la clave, y un token malo, caducado o de una WS no registrada recibe su `AUTH_KO`.

### Bloque 6. Cifrado en Kafka (1 h 30 min) 🔴
- [x] `ordenesRiego`: cifrar con la clave de la WS. Si no tiene clave, no se envía y se registra.
- [x] Al consumir, aplicar las reglas de §7: `ENC#` obligatorio en `inicioRiego`, `estadoRiegoWS` y `finRiego`; en `solicitarRiego`, `MANUAL` cifrado o un FO en claro.
- [x] Si falla el descifrado: `estado_ws.error`, el mensaje *"Imposible conectar con WS X. Mensajes no comprensibles."* y la auditoría, **solo al cambiar de estado**. Al recuperarse: *"comunicación restablecida"*. (De momento el error vive en memoria y sale en el panel; se escribe en `estado_ws` en el bloque 8.)
- [x] WM_FO: añadir su IP a `SOLICITUD` (§7). La Central acepta 4 o 5 campos.
- [x] Auditar `SOLICITUD_RIEGO` (con la IP del FO), `RIEGO_AUTORIZADO` / `DENEGADO`, `INICIO`, `FIN` y `FUGA`.

### Bloque 7. Causas de fuera de servicio y revocación (1 h 30 min) 🔴
- [x] `Estacion`: conjunto de causas (`MANUAL`, `CLIMA`, `REVOCADA`). Está FUERA_SERVICIO si hay alguna. `activar` solo quita `MANUAL`.
- [x] Botón "Revocar claves" en el panel web (`PanelWeb` + `panel.html`). 🟡 También en la ventana Swing.
- [x] Secuencia de revocación de §12, y `CLAVE_OK` → el `ACTIVAR` que estuviera pendiente.

**Objetivo del sábado por la noche:** con el Monitor y el Engine de Jaime → alta en el Registry → AUTH → riego cifrado → revocar → REAUTH.

---

## DOMINGO

### Bloque 8. Estado para API_Central (45 min) 🔴
- [x] La Central escribe en `estado_ws` en cada cambio de estado y en cada telemetría.
- [x] Latido en `componente`: `CENTRAL` cada segundo y `KAFKA` con su estado.

### Bloque 9. API_Central, módulo Maven nuevo (2 h 30 min) 🔴 → desbloquea WM_W y el Front
- [x] Módulo `API_Central` en el pom padre, con `HttpServer` como en `PanelWeb`, `org.json` y cabecera CORS.
- [x] Primero lo mínimo: `GET /api/estaciones`, `PUT /api/clima/{id}` 🔒 y `GET /api/sistema`.
- [x] Después: `GET /api/clima`, `/api/riegos`, `/api/operarios`, `/api/auditoria` y `DELETE /api/clima/{id}` 🔒 (§9).
- [x] Códigos de estado: `400`, `401`, `404` y `503` si falla la BD. Si el `PUT` trae `error`, se conserva la alerta anterior (D14).
- [x] Dockerfile y prueba con `curl`. (La imagen completa se construye cuando Docker Hub funcione: hace falta `docker login`.)

### Bloque 10. Reacción de la Central al clima (1 h) 🔴
- [x] Cada segundo: leer `clima` y aplicar los cambios (§10). Si la WS está regando, `BLOQUEAR` cuando llegue su FIN. Mientras haya alerta, las `SOLICITUD` se deniegan.
- [x] Leer en `componente` el estado de WM_W y OpenWeather y mostrar sus mensajes en el panel.
- [x] Recoger las altas y bajas que hace el Registry (cambios de `registrada`). (Hecho en el bloque 3: `sincronizar` cada 2 s.)

### Bloque 11. Despliegue en AWS (2 h) 🔴
- [x] `compose-cloud.yml`: central, registry, api-central y front con el volumen compartido. Los secretos van en un `.env` en el servidor (no en Git) y los certificados montados. Ensayado en local con una BD de la R1 (migra sola).
- [x] `scripts/preparar_cloud.sh`: certificados con la IP de AWS, secretos aleatorios y paquetes para pegar en AWS y en el laboratorio.
- [x] CI: añadir `wm-api-central`, `wm-registry`, `wm-w` y `wm-front` al workflow (linux/amd64).
- [x] `GUIA_DESPLIEGUE.md` reescrita para la R2.
- [x] Merge de `develop` a `master` y las 7 imágenes en verde en Actions.
- [x] En AWS (guía, sección 2): puertos 8443, 3000 y 8081 en el Security Group, copia de seguridad de `central.db`, clonar, pegar secretos y `compose up`.
- [x] Prueba completa contra AWS desde fuera con `compose-ws.yml` (WS-99, luego dada de baja): alta, AUTH TLS, riego, clima, clave estropeada y revocación + REAUTH.

### Bloque 12. Pruebas y memoria (con Jaime) 🔴
- [ ] Matriz de caídas de T4 con `docker kill`.
- [ ] Memoria: justificación de AES-GCM, despliegue cloud paso a paso y capturas.
- [ ] `prompts/`: añadir los prompts de la R2.
