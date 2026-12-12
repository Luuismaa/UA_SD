# Plan Release 2 (API REST y Seguridad)

Viernes 11, sábado 12 y domingo 13 de diciembre de 2026, unas 7 h al día cada uno.
Corrección: semana del 14 de diciembre.

**Reparto**

| | Luis | Jaime |
|---|---|---|
| Módulos | WM_Central, API_Central, BD | WM_Registry, WM_WS_M, WM_WS_E, WM_W, Front |
| Seguridad | Servidor de autenticación (socket TLS), clave única por WS, revocación, cifrado del lado Central, auditoría | API del Registry sobre HTTPS, token caducable, menú de registro y reautenticación en el Monitor, cifrado del lado WS |
| Clima | Recibir la alerta, parar la WS al acabar el riego y restaurarla después | Consultar OpenWeather cada 4 s, ciudades editables en caliente, avisar a API_Central |
| Infra | Despliegue cloud (Central, API_Central, Registry, Front, Kafka, BD) | Dockerfiles de los módulos de laboratorio |

---

## Antes de empezar

- [ ] **Jaime: pedir hoy la API key de OpenWeather.** Una clave nueva puede tardar hasta un par de horas en activarse.
- [ ] Comprobar que el Learner Lab de AWS arranca y que las Elastic IP siguen siendo las del README.

## Puntos del código actual que condicionan el diseño

1. **La parte cloud está en AWS, no en Railway.** Seguimos en AWS: Central, API_Central y Registry tienen que compartir la misma
   SQLite, y eso solo funciona si están en la misma máquina con un volumen Docker común. En Railway no se puede compartir un
   volumen entre servicios.
2. **`PanelWeb` ya es medio API** (`/api/estado` y acciones). Se queda como interfaz propia de WM_Central, y ahí va el botón
   "Revocar claves". El Front es un módulo nuevo, de solo lectura, que consulta a API_Central.
3. **API_Central tiene que ser un proceso separado.** La guía exige que, si se cae, el riego siga funcionando.
4. **`solicitarRiego` lo usan el FO (sin cifrar) y el Engine (cifrado).** Hay que poder distinguir los dos casos.
5. **Por Kafka la Central no ve la IP de quien envía.** La auditoría pide la IP del FO, así que el FO la mete en el mensaje.
   La IP de la WS sí la conocemos, por el socket del Monitor.
6. **El plan gratuito de OpenWeather admite 60 llamadas por minuto.** Consultando cada 4 s, son 15 llamadas por minuto y ciudad:
   como mucho 4 ciudades distintas. WM_W consulta cada ciudad una sola vez aunque haya varias WS en ella.
7. **"Fuera de servicio" ya puede tener tres causas:** bloqueo manual, alerta de clima o revocación. La WS solo vuelve a estar
   disponible cuando no queda ninguna. Además, la alerta de clima deja terminar el riego en curso, mientras que el BLOQUEAR de
   la R1 lo corta en el acto.
8. **El Monitor no tiene menú**, y en `compose-ws.yml` le faltan `stdin_open` y `tty`.

---

## VIERNES: teoría, diseño y primeros pasos

| Hora | Qué | Quién |
|---|---|---|
| 0:00–2:30 | Teoría | Los dos |
| 2:30–4:30 | Diseño y contratos → `docs/DISENO_R2.md` | Los dos |
| 4:30–7:00 | Primeros pasos en paralelo | Por separado |

### Teoría

- **T1. REST y HTTPS (45 min):** recursos, verbos e idempotencia (PUT y DELETE sí, POST no), códigos de estado, JSON,
  servidor sin estado de sesión, CORS. Probar el ejemplo del tutorial durante 15 minutos.
- **T2. Criptografía (45 min):** cifrado simétrico frente a asimétrico. TLS paso a paso: certificado del servidor, acuerdo de
  una clave de sesión y, a partir de ahí, cifrado simétrico. Certificado autofirmado frente a CA, keystore y truststore en Java,
  y por qué `rejectUnauthorized:false` permite un ataque MITM. Modos de AES (ECB, CBC, GCM), qué es el IV y por qué GCM detecta
  una clave equivocada.
- **T3. Autenticación, tokens y auditoría (30 min):** token opaco frente a JWT, caducidad, guardar el token hasheado, cómo
  repartir la clave simétrica (por el canal TLS), revocación, y qué se registra en una auditoría y qué no (los secretos nunca).
- **T4. Resiliencia en la R2 (30 min):** recorrer la guía de corrección componente por componente: qué pasa si se cae y cómo se
  recupera.

### Decisiones de diseño (recomendación de partida, se cierran juntos)

| # | Decisión | Recomendación |
|---|---|---|
| D1 | Lenguaje de los módulos nuevos | Lo que es HTTP/JSON (Registry, API_Central, Front y WM_W) en **Node.js + Express**, como el tutorial. Lo que es sockets/Kafka sigue en Java. |
| D2 | Cómo se pasan datos Registry, Central y API_Central | **Comparten la SQLite** en modo WAL, en el mismo EC2 y con un volumen Docker común. |
| D3 | Cómo le llega una alerta de clima a la Central | WM_W hace un `PUT /api/clima/{idWS}` cada 4 s con el estado completo. API_Central lo guarda en la BD y la Central lee esa tabla cada segundo y aplica los cambios. Cualquiera de los tres puede caerse y el sistema se recupera solo. |
| D4 | Token | Token aleatorio con caducidad configurable; el Registry guarda solo su hash. Si al autenticarse en la Central sale `TOKEN_CADUCADO`, el Monitor pide uno nuevo al Registry. |
| D5 | Cómo se autentica quien usa el API del Registry | HTTPS con certificado autofirmado + cabecera `Authorization` con una clave de alta que llega por variable de entorno (sirve también desde Postman). El Monitor confía en el certificado del Registry mediante un truststore, sin desactivar la verificación. |
| D6 | Socket Monitor ↔ Central | **TLS** (`SSLServerSocket`), con el mismo protocolo de tramas por encima. `AUTH#id#token` → `AUTH_OK#id#<clave AES en Base64>`. |
| D7 | Algoritmo de cifrado | **AES-256-GCM**, IV aleatorio de 12 bytes por mensaje. Formato: `Base64(IV ‖ cifrado ‖ tag)`. La clave del mensaje Kafka (idWS) va en claro para que la Central sepa qué clave usar. Si el tag falla: "Mensajes no comprensibles". |
| D8 | Mensajes del FO y del Engine en el mismo topic | Prefijo que indique si va cifrado (`ENC#...`) o topic propio para las peticiones manuales del Engine. |
| D9 | Simular una clave cambiada en un solo extremo | Opción en el menú del Engine para estropear y restaurar la clave: el error se ve en los tres sitios y también la recuperación. |
| D10 | Auditoría | Tabla `auditoria` en SQLite (fecha, actor, IP, acción, descripción) servida por API_Central, más copia en el log. El FO incluye su IP en `SOLICITUD`. |
| D11 | Causas de fuera de servicio | Tres indicadores por WS (`bloqueoManual`, `alertaClima`, `revocada`). Disponible solo si los tres están a falso. |

**Resultado de la sesión:** los contratos que desbloquean a los dos: esquema de la BD, mensajes nuevos del socket, formato del
cifrado y endpoints del Registry y de API_Central.

### Primeros pasos (4:30–7:00)

- **Luis:** clase `common/Cifrado` (AES-GCM, compartida, para que Jaime la use el sábado). TLS opcional en
  `SocketServer`/`SocketClient`. Keystore y truststore con `keytool`. Migración del esquema de la BD.
- **Jaime:** esqueleto del Registry (Express sobre HTTPS: alta, baja, consulta y renovación de token). Primera llamada real a
  OpenWeather desde WM_W.

---

## SÁBADO: seguridad y clima de principio a fin

| Luis | Jaime |
|---|---|
| `ManejadorMonitor`: autenticar con token contra la BD, generar la clave AES de cada WS y enviarla. Cifrar los mensajes del socket después del AUTH. | Monitor: menú (registrarse, volver a autenticarse, darse de baja), cliente HTTPS con truststore y AUTH con token. |
| `KafkaCentralManager`: descifrar y cifrar con la clave de cada WS. Error "Imposible conectar con WS X. Mensajes no comprensibles." | Pasar la clave al Engine (`CLAVE#...` por su socket local). El Engine cifra, descifra y muestra sus errores. Opción D9. |
| Revocar claves: botón en el panel, la WS pasa a fuera de servicio y su Monitor recibe el aviso. | WM_W: fichero de ciudades y menú que se cambian sin reiniciar, consulta cada 4 s (`setInterval`/`scheduleAtFixedRate`, nunca `sleep`), errores "OpenWeather no disponible" y "API_Central no responde". |
| API_Central (Node): WS, riegos, operarios, clima, alertas, errores, auditoría y token enmascarado. La Central deja en la BD una foto de su estado y un latido con la hora. | Si hay tiempo: empezar el Front a partir de `panel.html`. |
| Lógica del clima en la Central: si la WS está regando, la deja terminar y luego la bloquea. Al cancelarse la alerta, la restaura. | |

**Objetivo del sábado por la noche:** todo funcionando en local con un compose, de principio a fin: registro → autenticación →
clave → riego cifrado → alerta de clima → revocación → volver a autenticarse.

---

## DOMINGO: Front, despliegue, resiliencia y memoria

| Hora | Qué |
|---|---|
| 0:00–2:00 | **Jaime:** Front (consulta API_Central cada segundo: colores, clima, alertas, operarios y errores). Dockerfiles de WM_W y del Front. **Luis:** compose cloud en EC2 (Central, API_Central, Registry y Front con volumen compartido), CI de las imágenes nuevas, puertos en el Security Group y despliegue. |
| 2:00–4:00 | **Los dos: matriz de caídas.** Matar Front, API_Central, WM_W, Registry, Central, Kafka, Monitor, Engine y FO, uno a uno. Comprobar que el riego sigue cuando debe, que salen los mensajes de error y de recuperación en todos los módulos y que la R1 no se ha roto. |
| 4:00–6:00 | **Memoria:** justificación de AES-GCM, guía de despliegue paso a paso, capturas, `prompts/`, README y guía de corrección rellenada. |
| 6:00–7:00 | **Ensayo de la defensa:** cada uno explica el módulo del otro. |

---

## Qué recortar si vamos con retraso

**Imprescindible:** Registry por HTTPS, token por TLS, cifrado AES en Kafka y socket, revocación, flujo de alertas
WM_W → API_Central → Central, Front, auditoría y despliegue.

**Extras que valoran (solo si sobra tiempo):** seguridad de Kafka (SSL/SASL/ACL), identificar la WS con certificado,
autenticación WS ↔ Central por REST.

Si no da tiempo, lo primero que cae es lo visual del Front, nunca la resiliencia.

## Lo que no se puede romper de la R1

- [ ] Ningún `sleep` en todo el proyecto.
- [ ] El FO espera 4 s entre peticiones del fichero.
- [ ] La Central da la WS por caída tras 3 s sin latido.
- [ ] La Central sigue funcionando sin Kafka.
- [ ] La Central cierra los riegos huérfanos.
- [ ] La Central recupera los riegos en curso al reiniciarse.
- [ ] El Engine guarda el riego en un archivo local.
- [ ] El Monitor se reconecta solo.
