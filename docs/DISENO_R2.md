# Diseño Release 2 (API REST y Seguridad)

Contratos entre módulos. Si algo de aquí cambia, se avisa al otro antes de tocar código.

---

## 1. Decisiones

| # | Decisión | Por qué |
|---|---|---|
| D1 | **Registry en Node.js + Express. WM_W en Java** (módulo Maven, `HttpClient` + `org.json`). **API_Central en Java, como módulo Maven aparte** (su propio jar y su propio contenedor: si cae la Central, API_Central sigue funcionando). Front: **pendiente** (solo depende del contrato de la sección 9). Central, Monitor, Engine y FO siguen en Java. | Cada módulo en el lenguaje que mejor domina su autor. Como se comunican por HTTP + JSON, el lenguaje de cada uno es independiente: esa es la gracia de REST. |
| D2 | **Una sola SQLite compartida** (modo WAL) por Central, Registry y API_Central, en el mismo EC2 y con un volumen Docker común. Seguimos en **AWS**. | El Registry escribe los tokens y la Central los comprueba. API_Central lee el estado sin hablar con la Central. En Railway no se puede compartir un volumen entre servicios. |
| D3 | WM_W hace `PUT /api/clima/{idWS}` cada 4 s con el estado completo. API_Central lo guarda en la BD y la Central lee la tabla cada segundo. | Es idempotente y se recupera solo. La Central nunca llama a los módulos nuevos, así que sus caídas no le afectan. |
| D4 | **Token opaco** de 32 bytes aleatorios. Se guarda su hash SHA-256, con caducidad configurable (`TOKEN_DURACION_S`: 3600 s; 120 s en la demo). | Baja y revocación inmediatas. Si roban la BD, los hashes no sirven. |
| D5 | Credencial del Registry: **una clave común** (`REGISTRY_API_KEY`) en la cabecera `Authorization: Bearer ...`. | Simple y fácil de probar en Postman. |
| D6 | Socket Monitor ↔ Central con **TLS** (`SSLServerSocket`), con las mismas tramas STX/ETX/LRC por encima. | El token y la clave AES viajan por ahí. `SSLSocket` es un `Socket`, así que `ConexionesTramas` no cambia. |
| D7 | **AES-256-GCM**, IV aleatorio de 12 bytes por mensaje. | AEAD: confidencialidad + integridad + detecta una clave errónea con `AEADBadTagException`. Viene en el JDK. Lo usa TLS 1.3. |
| D8 | Los mensajes cifrados llevan el **prefijo `ENC#`**, también en el topic `solicitarRiego` que comparten FO y Engine. | Decidido por Luis. **Regla de seguridad:** en claro solo se acepta `SOLICITUD` de un FO (`FO-xx`). Cualquier mensaje que diga venir de una WS y llegue sin cifrar se rechaza y se audita. |
| D9 | Opción en el menú del Engine para **estropear y restaurar su clave**. | Demostrar la incidencia por clave distinta en un solo extremo y que el sistema se recupera solo. |
| D10 | Tabla `auditoria` en la BD. El FO añade su IP a `SOLICITUD`. | Kafka no da la IP de quien envía. |
| D11 | Tres causas de fuera de servicio: `bloqueoManual`, `alertaClima`, `revocada`. La WS está disponible solo si las tres son falsas. | Las tres pueden coincidir. |
| D12 | La clave AES se **guarda en la BD y se reutiliza al reconectar**. Se genera nueva solo en el primer AUTH, tras revocar o con `REAUTH` desde el menú. | Si la Central se reinicia a mitad de un riego, puede seguir descifrando la telemetría y el FIN (sin riegos huérfanos). |
| D13 | El Monitor guarda su token en un fichero dentro de un volumen. | Si cae el Monitor, vuelve sin depender del Registry. |
| D14 | Si cae WM_W u OpenWeather, **se mantiene la última alerta conocida** y se avisa. | *Fail-safe*: si no se sabe si hiela, no se riega. |
| D15 | El Monitor envía `CLAVE#...` al Engine al conectarse y cada vez que la clave cambia. | Si el Engine se reinicia, recupera la clave solo. |
| D16 | Timeouts en todas las llamadas HTTP: 3 s de conexión y 5 s de petición. | No quedarse colgado si el otro lado no responde. |
| D17 | SQLite con `journal_mode=WAL` y `busy_timeout=3000`. Un error de BD se registra y no tumba el proceso. | Tres procesos escriben en el mismo fichero. |
| D18 | Al revocar se borra **solo la clave AES**; el token se mantiene. | Es lo que pide el enunciado. La WS puede volver aunque el Registry esté caído. |
| D19 | Monitor → Engine **sin TLS**. | Van en el mismo `compose-ws`, por la red interna de Docker, que no se expone fuera del PC. La guía pide cifrar lo que va entre la Central y la WS. |
| D20 | Las peticiones de **escritura** de API_Central (las de WM_W) piden `Authorization: Bearer <API_CENTRAL_KEY>`. Las de lectura (Front) son públicas. | Si no, cualquiera podría inventarse una alerta de helada y parar el riego. |

---

## 2. Despliegue

```
AWS EC2 "Kafka"                    AWS EC2 "Central" (docker compose, volumen wm-data → /data/central.db)
┌──────────────┐                  ┌───────────────────────────────────────────────────────────────┐
│ Kafka :9092  │◄─────────────────│ wm-central      :5050 socket TLS · :8080 panel de la Central  │
└──────────────┘                  │ wm-registry     :8443 HTTPS                                   │
       ▲                          │ wm-api-central  :3000 HTTP (REST)                             │
       │                          │ wm-front        :8081 HTTP (página web)                       │
       │                          └───────────────────────────────────────────────────────────────┘
       │                                   ▲ socket TLS / HTTPS             ▲ HTTP
PC LAB 2: WM_WS_M + WM_WS_E (1..n)  ───────┘                               │
PC LAB 1: WM_FO (1..n) + WM_W  ────────────────────────────────────────────┘
```

Puertos que hay que abrir en el Security Group del EC2 "Central": 5050, 8080, 8443, 3000 y 8081.

---

## 3. Base de datos (SQLite compartida)

### Quién escribe y quién lee cada tabla

| Tabla | Escribe | Lee |
|---|---|---|
| `estacion` (alta y token) | **Registry** | Central, API_Central |
| `estacion` (clave AES, revocada, bloqueo) | **Central** | API_Central (nunca la clave) |
| `estado_ws` | **Central** | API_Central |
| `operario`, `riego` | **Central** | API_Central |
| `clima` | **API_Central** (lo que llega de WM_W) | Central, API_Central |
| `componente` (latidos) | Central (`CENTRAL`, `KAFKA`), API_Central (`WM_W`, `OPENWEATHER`) | API_Central, Central |
| `auditoria` | Central, Registry, API_Central | API_Central |

### Esquema (las columnas nuevas, marcadas con ★)

```sql
CREATE TABLE estacion (
  id             TEXT PRIMARY KEY,                -- WS-03
  ubicacion      TEXT NOT NULL,
  fuera_servicio INTEGER NOT NULL DEFAULT 0,      -- bloqueoManual (R1)
  registrada     INTEGER NOT NULL DEFAULT 0,      -- ★ 1 = dada de alta en el Registry
  fecha_alta     TEXT,                            -- ★ ISO-8601
  token_hash     TEXT,                            -- ★ SHA-256 del token, en hex
  token_expira   TEXT,                            -- ★ ISO-8601
  clave_aes      TEXT,                            -- ★ Base64 (D12). NULL = sin clave
  revocada       INTEGER NOT NULL DEFAULT 0       -- ★ 1 = claves revocadas, espera REAUTH
);

CREATE TABLE estado_ws (                          -- ★ foto del estado, la escribe la Central (≤ 1 s tras cada cambio)
  id_ws        TEXT PRIMARY KEY,
  estado       TEXT NOT NULL,                     -- DISPONIBLE, REGANDO, FUGA, FUERA_SERVICIO, DESCONECTADA
  causas_fs    TEXT,                              -- "MANUAL,CLIMA,REVOCADA" (las que haya)
  caudal       REAL, volumen REAL, operario TEXT,
  ip           TEXT,                              -- IP del Monitor (socket)
  error        TEXT,                              -- p. ej. "MENSAJES_NO_COMPRENSIBLES", o NULL
  actualizado  TEXT NOT NULL
);

CREATE TABLE clima (                              -- ★ lo escribe API_Central con lo que envía WM_W
  id_ws        TEXT PRIMARY KEY,
  ciudad       TEXT NOT NULL,
  temperatura  REAL,                              -- °C
  condicion    TEXT,                              -- "Rain", "Clear"... (weather[0].main)
  alerta       INTEGER NOT NULL DEFAULT 0,        -- 1 = helada o lluvia
  motivo       TEXT,                              -- "HELADA", "LLUVIA" o NULL
  error        TEXT,                              -- "OPENWEATHER_NO_DISPONIBLE", "CIUDAD_NO_ENCONTRADA" o NULL
  actualizado  TEXT NOT NULL
);

CREATE TABLE componente (                         -- ★ latidos para detectar caídas
  nombre        TEXT PRIMARY KEY,                 -- CENTRAL, KAFKA, WM_W, OPENWEATHER
  ok            INTEGER NOT NULL,
  ultimo_latido TEXT NOT NULL,
  detalle       TEXT
);

CREATE TABLE auditoria (                          -- ★ solo INSERT, nunca UPDATE ni DELETE
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  fecha       TEXT NOT NULL,                      -- ISO-8601 con zona: 2026-12-12T10:31:07+01:00
  actor       TEXT NOT NULL,                      -- WS-03, FO-02, CENTRAL, REGISTRY, WM_W
  ip          TEXT,
  accion      TEXT NOT NULL,                      -- ver lista abajo
  resultado   TEXT NOT NULL,                      -- OK, KO, INFO, ERROR
  descripcion TEXT                                -- nunca tokens, claves ni contraseñas
);
```

- **Migración:** la BD que ya está en AWS se actualiza con `ALTER TABLE estacion ADD COLUMN ...`. Las estaciones de la R1 quedan con `registrada = 0`, así que tienen que darse de alta en el Registry. Sirve para enseñar que "una WS no registrada no puede autenticarse".
- `datos_iniciales.sql`: se quitan las estaciones y se dejan los operarios.
- **Altas y bajas en caliente:** el Registry no avisa a la Central. La Central lee las estaciones con `registrada = 1` cada 2 s y actualiza su lista: un alta aparece en el panel en ≤ 2 s y una baja desaparece (si la WS sigue conectada, la conexión se corta en el bloque 5).
- **Foto del estado (bloque 8):** la Central escribe `estado_ws` y sus latidos de `componente` **una vez por segundo, en una sola transacción**, desde un hilo propio. Solo reescribe las filas de las WS que han cambiado (`actualizado` = hora del último cambio) y borra las de WS que ya no tiene (bajas). Así un bloqueo de la BD nunca frena a Kafka ni a los sockets, y la API nunca ve una foto a medias.
  - `CENTRAL`: `ok = 1` siempre; lo que cuenta es `ultimo_latido`. Si tiene más de 5 s, la Central está caída y **el resto de la foto (estados y `KAFKA`) está desfasado**: el Front debe decirlo.
  - `KAFKA`: lo comprueba la Central cada 2 s pidiendo la descripción del clúster (timeout 1,5 s). `ultimo_latido` = hora de esa comprobación; `detalle` = el motivo.
  - Si la BD está bloqueada más de 3 s, esa foto se pierde, se avisa una vez y la siguiente lo reescribe todo.
- **Baja:** `registrada = 0` y `token_hash`, `token_expira` y `clave_aes` a NULL. No se borra la fila, porque `riego` la referencia.
- **Acciones de auditoría:** `ARRANQUE` (Central), `ALTA`, `BAJA`, `RENOVAR_TOKEN`, `AUTH`, `REAUTH`, `REVOCACION`, `ERROR_DESCIFRADO`, `SOLICITUD_RIEGO`, `RIEGO_AUTORIZADO`, `RIEGO_DENEGADO`, `INICIO_RIEGO`, `FIN_RIEGO`, `FUGA`, `FUGA_RESUELTA`, `CAMBIO_ESTADO`, `BLOQUEO`, `ACTIVACION`, `ALERTA_CLIMA`, `CANCELACION_ALERTA`, `DESCONEXION`, `ERROR`.

---

## 4. Cifrado (clase compartida `common/.../Cifrado.java`, la hace Luis primero)

```
Mensaje cifrado = "ENC#" + Base64( IV[12 bytes] ‖ texto cifrado ‖ tag[16 bytes] )
Algoritmo        = Cipher.getInstance("AES/GCM/NoPadding")   ← nunca "AES" a secas (sería ECB)
Clave            = 32 bytes de SecureRandom (KeyGenerator AES 256), viaja en Base64
Texto en claro   = el mismo mensaje de la R1 (p. ej. "TELEMETRIA#WS-03#12.4#186.0")
```

API de la clase:
```java
static String generarClave();                               // Base64 de una clave nueva
static String cifrar(String texto, String claveB64);        // → "ENC#..."
static String descifrar(String mensaje, String claveB64)    // ← "ENC#..."
        throws MensajeNoComprensibleException;              // tag incorrecto, Base64 roto o sin "ENC#"
static boolean estaCifrado(String mensaje);                 // empieza por "ENC#"
```

---

## 5. Socket Monitor ↔ Central (TLS)

Igual que en la R1 (ENQ/ACK, tramas, latido cada 1 s, timeout de 3 s), con estos cambios:

| Mensaje | Sentido | Cifrado | Significado |
|---|---|---|---|
| `AUTH#WS-03#<token>` | M → C | No (va dentro de TLS) | Autenticación automática, también al reconectar. La ubicación ya no va aquí: sale del Registry. |
| `REAUTH#WS-03#<token>` | M → C | No | **Solo desde el menú.** Siempre genera una clave nueva. Es la única forma de volver tras una revocación. |
| `AUTH_OK#WS-03#<claveB64>` | C → M | No (entrega de la clave dentro de TLS) | Aceptada. Si la WS ya tenía clave y es un `AUTH`, se devuelve la misma (D12). |
| `AUTH_KO#WS-03#<motivo>` | C → M | No | `NO_REGISTRADA`, `TOKEN_INVALIDO`, `TOKEN_CADUCADO`, `REVOCADA`, `ID_DUPLICADO`, `FORMATO_INVALIDO` |
| `ENC#` + `LATIDO#WS-03` | M → C | **Sí** | Cada segundo |
| `ENC#` + `FUGA#WS-03` / `FUGA_RESUELTA#WS-03` | M → C | **Sí** | Como en la R1 |
| `ENC#` + `CLAVE_OK#WS-03` | M → C | **Sí** | El Engine ya tiene la clave. Si venía de una revocación, se le quita la causa `REVOCADA`. La Central envía al Engine `ACTIVAR` si no le queda ninguna causa o `BLOQUEAR` si le queda alguna (así el Engine siempre acaba como lo tiene apuntado la Central). |
| `ENC#` + `REVOCADA#WS-03` | C → M | **Sí**, con la clave antigua | La Central lo envía **sin esperar ACK** y cierra la conexión. Al Monitor le llega donde esperaba el ACK de su `LATIDO`: `enviarMensaje` lanza `TramaInesperadaException` (es una `IOException`) y `getTexto()` da el aviso cifrado. Si no lo lee, al reconectar con `AUTH` recibe `AUTH_KO#...#REVOCADA`. |

**Comprobaciones del AUTH, por orden:** ¿`registrada = 1`? → ¿`SHA-256(token) = token_hash`? → ¿`token_expira` todavía no ha pasado? → si es `AUTH`, ¿`revocada = 0`? → ¿no hay otra conexión con ese ID? → `AUTH_OK`.

**`REAUTH` desde el menú:** el Monitor cierra su conexión actual (EOT), abre una nueva y envía `REAUTH`.

**Además (bloque 5):**
- Si la Central tiene un fallo interno durante el AUTH (p. ej. la BD no responde), **no envía `AUTH_KO`**: cierra la conexión. El Monitor lo trata como "Central no disponible" y reintenta.
- Si la WS se da de baja en el Registry con el Monitor conectado, la Central **cierra la conexión** (≤ 2 s). Al reconectar, el Monitor recibe `AUTH_KO#...#NO_REGISTRADA`.
- Un mensaje que no se puede descifrar se ignora (no cuenta su contenido, pero sí como latido) y se audita `ERROR_DESCIFRADO` una vez al empezar y otra al arreglarse.
- `CLAVE_OK` llega en cada conexión (D15), no solo tras un `REAUTH`: el `ACTIVAR`/`BLOQUEAR` que provoca se puede repetir sin problema.

---

## 6. Socket Monitor ↔ Engine (local, sin TLS)

| Mensaje | Sentido | Significado |
|---|---|---|
| `IDWS#WS-03` | M → E | Como en la R1 |
| `CLAVE#<claveB64>` | M → E | Justo después de `IDWS` y cada vez que la clave cambia (en lugar de un `SALUD`). El Engine responde `OK`. |
| `SIN_CLAVE` | M → E | Claves revocadas: el Engine deja de cifrar y muestra *"Claves revocadas"*. Responde `OK`. |
| `SALUD` → `OK` / `KO` | M ⇄ E | Como en la R1 |

---

## 7. Kafka

La **clave del mensaje de Kafka** (idWS o idFO) sigue yendo **en claro**: el Engine filtra por ella antes de descifrar y la Central la usa para saber con qué clave descifrar.

| Topic | Sentido | ¿Cifrado? | Mensaje en claro (dentro de `ENC#` si va cifrado) |
|---|---|---|---|
| `solicitarRiego` | FO → C | No | `SOLICITUD#FO-12#WS-03#60#<ipFO>` ★ (se añade la IP) |
| `solicitarRiego` | E → C | **Sí** | `SOLICITUD#MANUAL#WS-03#60` |
| `ordenesRiego` | C → E | **Sí** | `INICIAR`, `PARAR`, `BLOQUEAR`, `ACTIVAR` (como en la R1) |
| `inicioRiego` | E → C | **Sí** | Como en la R1 |
| `estadoRiegoWS` | E → C | **Sí** | Como en la R1 |
| `finRiego` | E → C | **Sí** | Como en la R1 |
| `riegoPasosAutorizacion`, `estadoRiegoFO`, `resumenRiego`, `fugaRiego`, `estadoGlobalWS` | C → FO | No | Como en la R1 |

**Reglas en la Central:**
1. En `inicioRiego`, `estadoRiegoWS` y `finRiego`, solo se aceptan mensajes `ENC#`. Uno en claro se descarta y se audita.
2. En `solicitarRiego`:
   - Con `ENC#`: se descifra con la clave de `record.key()` y tiene que dar `SOLICITUD#MANUAL#<id igual a record.key()>`.
   - En claro: solo se acepta si el solicitante es `FO-xx`. Un `MANUAL` o un `CENTRAL` en claro se rechaza (posible suplantación).
   - Los riegos que pide el propio panel de la Central **ya no pasan por Kafka**: van a una cola interna del consumidor (`solicitarDesdeCentral`). Así nadie puede hacerse pasar por la Central publicando `SOLICITUD#CENTRAL#...`.
3. Si falla el descifrado: se audita `ERROR_DESCIFRADO`, `estado_ws.error = 'MENSAJES_NO_COMPRENSIBLES'` y el mensaje *"Imposible conectar con WS X. Mensajes no comprensibles."*, **solo al cambiar de estado**. Con el primer mensaje que vuelva a descifrarse bien: *"WS X: comunicación restablecida"*.
4. Una WS sin clave (revocada) no recibe órdenes, y sus mensajes se ignoran (se auditan una vez).
5. Un mensaje cifrado con la clave de WS-X que habla de otra estación (id interno ≠ `record.key()`) se rechaza y se audita.
6. Al arrancar, la Central carga las claves de la BD (D12): entiende al Engine aunque su Monitor todavía no se haya vuelto a autenticar.

**Reglas en el Engine:** si falla el descifrado de una orden → *"Mensajes con WM_Central no comprensibles"*, solo al cambiar de estado. Al volver a descifrar bien → *"Comunicación con WM_Central restablecida"*.

---

## 8. WM_Registry (HTTPS :8443)

Todas las peticiones piden `Authorization: Bearer <REGISTRY_API_KEY>`. Sin ella o con un valor incorrecto → `401`.

| Método y ruta | Cuerpo | Respuestas |
|---|---|---|
| `POST /estaciones` | `{"id":"WS-03","ubicacion":"Parque Central"}` | `201 {"id","ubicacion","token","expiraEn",...}` · `400` formato (id `WS-\d{2}`, ubicación sin `#`) · `409` ya registrada |
| `GET /estaciones` | — | `200 [{"id","ubicacion","creadoEn","expiraEn","tokenVigente"}]` (nunca el token ni su hash) |
| `GET /estaciones/{id}` | — | `200 {...}` · `404` |
| `PUT /estaciones/{id}/token` | `{"tokenActual":"..."}` | `200 {"token","expiraEn",...}` · `401` si `tokenActual` no coincide (aunque haya caducado vale, si coincide) · `404` |
| `DELETE /estaciones/{id}` | — | `200` · `404` |

- Las rutas y el puerto son los que ya usa la versión provisional de Jaime.
- Los datos se guardan en la **tabla `estacion` de la SQLite compartida** (sección 3), no en `estaciones.json`: la Central tiene que poder leer el hash del token.
- `PUT /estaciones/{id}/token` pide el token actual. Así, aunque alguien tenga la clave común, no puede quitarle el token a otra WS. Si se pierde el token: baja + alta.
- Cada operación se audita (actor = la WS, IP = `req.ip`).
- Certificado autofirmado con `openssl`. La **clave privada no va en el repositorio**: se monta en el contenedor.

---

## 9. API_Central (HTTP :3000, CORS activado)

Lectura pública (la usa el Front). Escritura con `Authorization: Bearer <API_CENTRAL_KEY>` (la usa WM_W).

| Método y ruta | Devuelve o hace |
|---|---|
| `GET /api/estaciones` | `[{"id","ubicacion","registrada","estado","causasFS":[],"caudal","volumen","operario","ip","error","estadoActualizado","token":{"estado":"VIGENTE\|CADUCADO\|SIN_TOKEN","expira"},"revocada","clima":{...}\|null}]`. Solo las registradas. Si la Central aún no ha escrito su foto, `estado = "DESCONECTADA"` con las causas guardadas en `estacion`. |
| `GET /api/estaciones/{id}` | Una estación · `404` si no está registrada · `400` si el id no es `WS-XX` |
| `GET /api/riegos?enCurso=true&limite=50` | `[{"id","idWS","solicitante","inicio","fin","enCurso","duracionS","volumen","motivo"}]`, los más recientes primero |
| `GET /api/operarios` | Operarios |
| `GET /api/clima` | Clima y alertas de cada WS |
| `GET /api/auditoria?limite=50&actor=WS-03` | Últimos eventos de auditoría, los más recientes primero (`actor` es opcional). `limite` de 1 a 500 |
| `GET /api/sistema` | `{"central":{"vivo","ultimoLatido"},"kafka":{"ok"},"wmw":{"vivo","ultimoLatido"},"openweather":{"ok"}}`. "Vivo" = latido de menos de 5 s (Central) o de menos de 15 s (WM_W). Si la Central no está viva, `kafka.ok` es `null` (nadie lo está comprobando). |
| `PUT /api/clima/{idWS}` 🔒 | Cuerpo `{"ciudad","temperatura","condicion","alerta","motivo","error"}` → `200 {"idWS","alerta","motivo","conservada"}`. `alerta` es `true/false` (o `1/0`) y es obligatoria si no hay `error`; con alerta, `motivo` = `HELADA` o `LLUVIA`. `error` = `null`, `OPENWEATHER_NO_DISPONIBLE` o `CIUDAD_NO_ENCONTRADA`. Actualiza los latidos de `WM_W` y `OPENWEATHER` (este, `ok = 0` solo con `OPENWEATHER_NO_DISPONIBLE`). Si llega `error`, **conserva la `alerta` y el `motivo` anteriores** (D14), y también la última temperatura y condición conocidas. Audita `ALERTA_CLIMA` / `CANCELACION_ALERTA` solo cuando la alerta cambia. |
| `DELETE /api/clima/{idWS}` 🔒 | La WS ya no está en el fichero de ciudades → se borra su fila (sin alerta) → `204`, o `404` si no había fila. Si tenía alerta, audita `CANCELACION_ALERTA`. |

- **Errores:** siempre `{"error": "..."}`. `400` petición mal formada, `401` sin clave o clave incorrecta (se audita con la IP), `404`, `405` método no permitido, `413` cuerpo de más de 16 KB, `503` la BD no responde.
- **CORS:** `Access-Control-Allow-Origin: *` en todas las respuestas, y `OPTIONS` (preflight) → `204`.
- **BD:** una conexión por petición; **no crea** el fichero ni las tablas (eso es de la Central). Si la Central aún no ha arrancado, la API responde `503` y empieza a funcionar sola cuando la BD existe. Las escrituras usan `BEGIN IMMEDIATE`, para que el `busy_timeout` de 3 s funcione aunque la transacción empiece leyendo.

---

## 10. Clima

### WM_W (Node)
- Fichero `ciudades.txt` con líneas como `WS-03=Alicante,ES`. Se edita desde el menú o a mano y **se relee en cada ciclo**, así que los cambios se aplican sin reiniciar.
- Cada 4 s (`setInterval`, nunca un bucle con esperas):
  1. Calcula las **ciudades distintas** (el plan gratuito admite 60 llamadas por minuto: como mucho 4 ciudades).
  2. `GET https://api.openweathermap.org/data/2.5/weather?q=<ciudad>&appid=<KEY>&units=metric`.
  3. Alerta si `main.temp < 0` (`HELADA`) o si `weather[0].main` es `Rain`, `Drizzle` o `Thunderstorm` (`LLUVIA`).
  4. Un `PUT /api/clima/{idWS}` por cada WS. Si OpenWeather falla: `PUT` con `error` y sin `alerta`.
  5. A las WS que se han quitado del fichero: `DELETE /api/clima/{idWS}`.
- Mensajes (solo al cambiar de estado): *"OpenWeather no disponible"* / *"…restablecida"*, *"API_Central no responde"* / *"…restablecida"*, *"Ciudad X no encontrada"*.

### Central (lee `clima` cada segundo y aplica los cambios)
```
para cada WS:
  si clima.alerta = 1 y no tiene la causa CLIMA:
      añadir causa CLIMA; auditar ALERTA_CLIMA
      si está REGANDO → no se corta; al llegar su FIN se envía BLOQUEAR
      si no           → BLOQUEAR ahora
      (mientras tenga la causa CLIMA, las SOLICITUD se deniegan: "Alerta meteorológica")
  si clima.alerta = 0 (o no hay fila) y tiene la causa CLIMA:
      quitar la causa CLIMA; auditar CANCELACION_ALERTA
      si no le queda ninguna otra causa → ACTIVAR
```
- Lo hace `LectorClima`, en un hilo propio, cada segundo. Si la BD falla, se mantienen las causas que haya.
- La causa `CLIMA` **no se guarda en la BD**: su memoria es la propia tabla `clima`. Tras reiniciar la Central, la primera lectura (en 1 s) vuelve a ponerla.
- Las órdenes (`BLOQUEAR`/`ACTIVAR`) solo se envían a WS con clave. Las demás las recibirán con el `CLAVE_OK` cuando se conecten (bloque 7).
- El mismo hilo lee los latidos `WM_W` y `OPENWEATHER` y avisa **solo al cambiar**, en el log, el panel y la auditoría: *"WM_W no envía datos del clima"* / *"…vuelve a enviar"* (vivo = PUT de hace menos de 15 s; si no llegan, también puede ser API_Central la que está caída) y *"OpenWeather no disponible"* / *"…restablecido"*. En los dos casos se mantiene la última alerta conocida (D14).

---

## 11. Monitor (cambios de la R2)

- **Argumentos y entorno nuevos:** `REGISTRY_URL`, `REGISTRY_API_KEY`, el truststore (con los certificados públicos del Registry y de la Central) y su contraseña, y el directorio del token (volumen).
- **Menú** (`compose-ws.yml` necesita `stdin_open` y `tty` en el monitor):
  1. Registrarse (`POST /estaciones`)
  2. Volver a autenticarse (`REAUTH`)
  3. Renovar el token (`PUT /estaciones/{id}/token`)
  4. Darse de baja (`DELETE /estaciones/{id}`)
  5. Ver el estado
- **Al arrancar:** si hay un token guardado → `AUTH` automático. Si no → *"WS no registrada: use la opción 1"*.
- **Según la respuesta al `AUTH`:**
  - `TOKEN_CADUCADO` → renueva el token en el Registry y reintenta solo. Si el Registry no responde → *"WM_Registry no responde"* y reintenta.
  - `REVOCADA` o `REVOCADA#` → *"Claves revocadas: vuelva a autenticarse desde el menú (opción 2)"*. **Deja de reconectarse solo.**
  - `NO_REGISTRADA` → *"WS no registrada: use la opción 1"*.

---

## 12. Revocación (opción en el panel de la Central)

1. BD: `clave_aes = NULL`, `revocada = 1`. Va primero: si la BD falla, no se hace nada y el panel lo dice.
2. Memoria: la WS se queda sin clave y con la causa `REVOCADA`. Se audita `REVOCACION`.
3. `BLOQUEAR` por Kafka, cifrado con la clave antigua (el Engine corta el riego si lo había y muestra "Fuera de servicio").
4. Si el Monitor está conectado: `REVOCADA#WS-03` por el socket, cifrado con la clave antigua, y se cierra la conexión. El riego que hubiera se cierra como en cualquier desconexión.
5. El Monitor envía `SIN_CLAVE` al Engine y deja de reconectarse solo.
6. Para volver: `REAUTH` desde el menú → clave nueva (la WS sigue `FUERA_SERVICIO` con la causa `REVOCADA`) → el Monitor envía `CLAVE#` al Engine → `CLAVE_OK` a la Central → se quita la causa `REVOCADA` → `ACTIVAR` (cifrado con la clave nueva) si no queda ninguna otra causa; si queda, `BLOQUEAR`.

No se revoca una WS que ya está revocada ni una que todavía no tiene clave, y no hay "revocar todas". El botón "Activar" solo quita la causa `MANUAL`: no sirve para saltarse una revocación ni una alerta de clima.

---

## 13. Configuración (nada fijo en el código)

| Módulo | Variables de entorno |
|---|---|
| Central | `PUERTO_SOCKETS`, `KAFKA_BROKER`, `RUTA_DB`, `PUERTO_WEB`, `KEYSTORE_PATH`, `KEYSTORE_PASSWORD` |
| Registry | `PUERTO`, `RUTA_DB`, `REGISTRY_API_KEY`, `TOKEN_DURACION_S`, `TLS_CERT`, `TLS_KEY` |
| API_Central | `PUERTO` (3000), `RUTA_DB`, `API_CENTRAL_KEY` (obligatoria, de 16 caracteres como mínimo: `openssl rand -hex 32`), `TZ` |
| Front | `PUERTO`, `API_CENTRAL_URL` |
| WM_W | `OPENWEATHER_API_KEY`, `API_CENTRAL_URL`, `API_CENTRAL_KEY`, `FICHERO_CIUDADES` |
| Monitor | Las de la R1 + `REGISTRY_URL`, `REGISTRY_API_KEY`, `TRUSTSTORE_PATH`, `TRUSTSTORE_PASSWORD`, `DIR_TOKEN` |
| Engine | Sin cambios |
| FO | Sin cambios. Detecta su IP solo (la de la interfaz con la que llega al broker); `FO_IP` opcional para forzarla |

**Fuera de Git** (`.gitignore`): `*.p12` con claves privadas, `*-key.pem`, `.env`. El truststore solo contiene certificados públicos, así que puede ir dentro de la imagen de la WS.

---

## 14. Orden de trabajo (lo que desbloquea al otro va primero)

| # | Quién | Entrega | Desbloquea |
|---|---|---|---|
| 1 | Luis | `Cifrado.java` + prueba | Engine y Monitor (Jaime) |
| 2 | Luis | TLS en `SocketServer`/`SocketClient` + keystore/truststore de la Central | `AUTH` del Monitor |
| 3 | Luis | Migración de la BD (sección 3) | Registry y API_Central |
| 4 | Jaime | Registry (sección 8) | Que el Monitor consiga un token |
| 5 | Luis | `AUTH`/`REAUTH` con token y clave (sección 5) | Prueba de principio a fin |
| 6 | Jaime | Menú del Monitor + `CLAVE#` al Engine + cifrado en el Engine | Riego cifrado |
| 7 | Luis | Cifrado en `KafkaCentralManager` + revocación + auditoría | — |
| 8 | Luis | API_Central (sección 9) + latido y `estado_ws` en la Central | WM_W y Front |
| 9 | Jaime | WM_W (sección 10) y Front | — |
| 10 | Luis | Reacción de la Central al clima (sección 10) | — |
