# WaterManagement — Guía de despliegue (Release 2)

## Dónde va cada cosa

| Dónde | Qué | Dirección |
|---|---|---|
| **AWS** EC2 `Broker-Kafka` | Kafka | `18.211.92.44:9092` |
| **AWS** EC2 `WM-Central` (`compose-cloud.yml`) | WM_Central + WM_Registry + API_Central + Front + SQLite | `184.194.154.93`: **5050** socket TLS · **8080** panel de la Central · **8443** Registry (HTTPS) · **3000** API_Central · **8081** Front |
| **PC LAB 1** | WM_FO (1..n) + WM_W | FO → Kafka · WM_W → OpenWeather y API_Central |
| **PC LAB 2** | WM_WS (1..n) = Monitor + Engine | Monitor → Registry (HTTPS) y Central (TLS) · Engine → Kafka |

```
 PC LAB 1                                AWS                                           PC LAB 2
 WM_FO ─────────────► Kafka 18.211.92.44:9092 ◄──────────────────────────── Engine (WM_WS_E)
                                ▲                                                │ socket local
 WM_W ── OpenWeather            │                                                ▼
   └──── HTTP :3000 ──┐   EC2 WM-Central 184.194.154.93 (docker compose) ◄──── Monitor (WM_WS_M)
                      ├─► api-central :3000 ┐                          TLS :5050 │ HTTPS :8443
 Navegador ── :8081 ──┼─► front       :8081 │ volumen central-datos            │
 Navegador ── :8080 ──┼─► central :5050 :8080├─► /data/central.db (SQLite) ◄────┘
                      └─► registry :8443    ┘
```

Las IP son **Elastic IP**: no cambian aunque el Learner Lab apague y encienda las máquinas. Los certificados
TLS llevan la IP de la Central dentro: si la IP cambiase, habría que regenerarlos (sección 1).

**Qué hay en Git y qué no.** En el repo están el código, los Dockerfile, los compose y los scripts. **Nunca**
las contraseñas ni las claves privadas: esas se generan con `scripts/preparar_cloud.sh` en la carpeta
`desplegar/` (ignorada por Git) y se copian a mano al servidor y a los laboratorios.

---

## 1. Preparar los secretos (una vez, en el portátil)

Hace falta Java (keytool) y openssl. Desde la raíz del repo:
```bash
./scripts/preparar_cloud.sh 184.194.154.93
```
Crea `desplegar/` con:

| Fichero | Para qué |
|---|---|
| `certs/central-keystore.p12` | Clave privada + certificado de la Central (TLS del puerto 5050). **Secreto, solo servidor** |
| `certs/registry-key.pem`, `certs/registry-cert.pem` | Clave privada y certificado del Registry (HTTPS 8443). **La clave es secreta, solo servidor** |
| `certs/ws-truststore.p12` | Los dos certificados públicos: con él los Monitors saben que hablan con NUESTRA Central y NUESTRO Registry |
| `cloud.env` | Contraseñas de la parte cloud. En el servidor se llama `.env` |
| `lab.env` | Direcciones y claves que necesitan los PCs del laboratorio |
| `pegar_en_aws.txt` / `pegar_en_lab.txt` | Lo anterior empaquetado como texto, para pegarlo en una terminal (secciones 2 y 4) |

**Guarda una copia de `desplegar/`** (USB, por ejemplo). Si se pierde, hay que regenerar todo y volver a copiarlo.

---

## 2. Montar la parte cloud en AWS (una vez: paso de la R1 a la R2)

### 2.1 Imágenes en Docker Hub
Todo el código en **`master`** y push. En GitHub, pestaña **Actions**: los 7 trabajos en verde
(`luuiss/wm-central`, `wm-api-central`, `wm-registry`, `wm-front`, `wm-ws`, `wm-fo`, `wm-w`).

### 2.2 Abrir los puertos nuevos (consola de AWS)
**AWS Academy → Learner Lab → Start Lab** (esperar al punto verde) → **AWS** → **EC2 → Instancias** →
`WM-Central` → pestaña **Seguridad** → pulsar el grupo de seguridad (`default`) → **Editar reglas de entrada** →
**Agregar regla** tres veces:

| Tipo | Puerto | Origen |
|---|---|---|
| TCP personalizado | 8443 | 0.0.0.0/0 (Anywhere-IPv4) |
| TCP personalizado | 3000 | 0.0.0.0/0 |
| TCP personalizado | 8081 | 0.0.0.0/0 |

**Guardar reglas.** (Ya estaban 22, 9092, 5050 y 8080.)

### 2.3 Preparar la máquina
`WM-Central` → **Conectar → EC2 Instance Connect → Conectar** (se abre una terminal en el navegador):
```bash
sudo apt update && sudo apt install -y git docker-compose-v2
sudo docker compose version      # debe responder "Docker Compose version v2..."
df -h /                          # hacen falta unos 3 GB libres para las imágenes
```
Si `docker-compose-v2` no existe en esa versión de Ubuntu:
```bash
sudo mkdir -p /usr/local/lib/docker/cli-plugins
sudo curl -SL https://github.com/docker/compose/releases/download/v2.29.7/docker-compose-linux-x86_64 \
     -o /usr/local/lib/docker/cli-plugins/docker-compose
sudo chmod +x /usr/local/lib/docker/cli-plugins/docker-compose
```

### 2.4 Copia de seguridad de la BD de la R1
```bash
sudo docker stop central                       # parada limpia: SQLite vuelca todo al fichero
mkdir -p ~/backup && sudo cp /var/lib/docker/volumes/central-datos/_data/central.db* ~/backup/
ls -l ~/backup
```
No hace falta nada más: al arrancar, la Central de la R2 **migra sola** esa BD (añade las columnas nuevas).

### 2.5 Código, secretos y arranque
```bash
git clone https://github.com/Luuismaa/UA_SD.git ~/UA_SD
```
En el portátil: `pbcopy < desplegar/pegar_en_aws.txt`. En la terminal de AWS: **pegar** (Cmd+V / Ctrl+Shift+V)
y Enter. Debe listar `.env` y `certs/` con tres ficheros, todos `-rw-------`.
```bash
sudo docker rm central                         # el contenedor viejo de la R1 (el volumen con la BD se queda)
cd ~/UA_SD
sudo docker compose -f compose-cloud.yml pull  # descarga las 4 imágenes
sudo docker compose -f compose-cloud.yml up -d
sudo docker compose -f compose-cloud.yml ps    # central (healthy), registry, api-central y front "Up"
```
Docker avisa de que el volumen `central-datos` "ya existe y no lo creó compose": es lo esperado (es el de la R1).

### 2.6 Comprobar desde el portátil
- Panel de la Central: **http://184.194.154.93:8080**
- Front: **http://184.194.154.93:8081**
- API: **http://184.194.154.93:3000/api/sistema** → `"central":{"vivo":true}` y `"kafka":{"ok":true}`
- Registry: `curl --cacert desplegar/certs/registry-cert.pem https://184.194.154.93:8443/estaciones` → `401`
  (correcto: sin la clave no deja pasar). Con `-H "Authorization: Bearer <REGISTRY_API_KEY de lab.env>"` → `[...]`.

---

## 3. El día de la corrección: la parte cloud ya desplegada

1. **Start Lab** y esperar a que las dos EC2 estén **Running**. Los contenedores tienen `restart: unless-stopped`:
   arrancan solos al encenderse la máquina.
2. `WM-Central` → EC2 Instance Connect:
   ```bash
   cd ~/UA_SD && sudo docker compose -f compose-cloud.yml ps
   sudo docker compose -f compose-cloud.yml logs -f central     # la Central en directo (Ctrl+C sale, no la para)
   ```
3. Abrir el panel (:8080) y el Front (:8081) en el navegador.

---

## 4. PCs del laboratorio: preparar la carpeta (una vez por PC)

En cada PC: Docker instalado y una carpeta `~/wm-lab` con los secretos y los compose:
```bash
# 1) Secretos: pegar en la terminal el contenido de desplegar/pegar_en_lab.txt (o copiarlos de un USB)
#    -> deja ~/wm-lab/lab.env y ~/wm-lab/certs/ws-truststore.p12
# 2) Los compose del repo
cd ~/wm-lab
curl -O https://raw.githubusercontent.com/Luuismaa/UA_SD/master/compose-ws.yml
curl -O https://raw.githubusercontent.com/Luuismaa/UA_SD/master/compose-fo.yml   # PC 1
docker pull luuiss/wm-ws:latest; docker pull luuiss/wm-fo:latest; docker pull luuiss/wm-w:latest
```

---

## 5. PC LAB 2 — Estaciones de riego (Monitor + Engine)

Desde `~/wm-lab`. **Estación WS-01:**
```bash
ID_WS=WS-01 UBICACION="Parque Central" docker compose --env-file lab.env -f compose-ws.yml -p ws1 up -d
docker attach ws1-monitor-1        # menú del Monitor
```
- La primera vez: opción **1 (Registrarse)**. El Monitor se da de alta en el Registry por HTTPS, guarda el token en
  `~/wm-lab/tokens/` y se autentica en la Central por TLS. Las siguientes veces se autentica solo con el token guardado.
- Otras estaciones: cambiar `-p`, `ID_WS` y `UBICACION` (`-p ws2`, `ID_WS=WS-02`…).
- **Salir de un attach sin parar el contenedor: `Ctrl+P` y después `Ctrl+Q`.**
- Menú del Engine: `docker attach ws1-engine-1` (1 avería, 2 riego manual, 3 parar, 4 estropear/restaurar la clave).
- Logs: `docker compose -p ws1 logs -f monitor`. Parar: `docker compose -p ws1 down`.
- Probar desde un Mac con chip Apple: las imágenes son x86-64 (las del laboratorio); antes de `compose`,
  `export DOCKER_DEFAULT_PLATFORM=linux/amd64` y Docker Desktop las emula.

---

## 6. PC LAB 1 — Operarios (WM_FO) y clima (WM_W)

**WM_FO** (tiene ventana Swing: necesita la pantalla del PC). Linux, una vez por sesión: `xhost +local:docker`.
```bash
FO_ID=FO-01 docker compose --env-file lab.env -f compose-fo.yml -p fo1 up
```
(macOS: XQuartz y `-e DISPLAY=host.docker.internal:0`; Windows: VcXsrv y `-e DISPLAY=host.docker.internal:0.0`.)

**WM_W.** Añadir la clave de OpenWeather a `lab.env` (una línea `OPENWEATHER_API_KEY=...`). El fichero de ciudades va en
una **carpeta** `clima/` (WM_W reescribe el fichero desde su menú, y Docker no deja reemplazar un fichero montado suelto):
```bash
cd ~/wm-lab
curl -O https://raw.githubusercontent.com/Luuismaa/UA_SD/master/compose-w.yml
mkdir -p clima && curl -o clima/ciudades.txt https://raw.githubusercontent.com/Luuismaa/UA_SD/master/clima/ciudades.txt
docker compose -f compose-w.yml up -d
docker attach wm-w                 # menú de WM_W (salir sin pararlo: Ctrl+P y Ctrl+Q)
```
Las ciudades se cambian desde su menú (opción 2) o editando `clima/ciudades.txt`: se relee cada 4 s, sin reiniciar nada.

---

## 7. Actualizar la parte cloud (nueva versión del código)

1. Merge a `master` y push → esperar el verde en **Actions**.
2. En `WM-Central`:
   ```bash
   cd ~/UA_SD && git pull
   sudo docker compose -f compose-cloud.yml pull
   sudo docker compose -f compose-cloud.yml up -d      # solo recrea los contenedores cuya imagen ha cambiado
   ```
   La BD no se pierde (volumen `central-datos`). `.env` y `certs/` no se tocan (no están en Git). Kafka no se toca nunca.

---

## 8. Caídas: provocarlas y recuperarse (resiliencia)

En `WM-Central`, desde `~/UA_SD` (`DC="sudo docker compose -f compose-cloud.yml"`):

| Para simular | Orden | Para recuperar |
|---|---|---|
| Caída brusca de un componente cloud | `sudo docker kill wm-cloud-central-1` (o `-registry-1`, `-api-central-1`, `-front-1`) | `$DC up -d` |
| Reinicio | `$DC restart central` | — (vuelve solo) |

Ojo: `restart: unless-stopped` **no** relanza un contenedor parado con `docker kill` o `docker stop`: Docker lo
considera una parada hecha a propósito. Lo relanza si se cae solo o si se reinicia la máquina. Por eso, tras un kill,
`up -d`.

**En el laboratorio, para recuperar usar `start`, no `up -d`:**
```bash
docker compose -p ws1 kill monitor      # caída brusca (o engine)
docker compose -p ws1 start monitor     # vuelve el MISMO contenedor, con su ID_WS, y se autentica con su token
```
`up -d` sin repetir `ID_WS=... UBICACION=...` recrea el contenedor con los valores por defecto (sería WS-01).
Si se usa `up -d`, hay que escribir la orden completa de la sección 5.

---

## 9. Problemas frecuentes

| Síntoma | Causa / solución |
|---|---|
| Nada responde en AWS | El Learner Lab no está iniciado: `Start Lab` y esperar a que las EC2 estén Running |
| `compose up`: "Falta KEYSTORE_PASSWORD en .env" | No se ha pegado `pegar_en_aws.txt`, o no se está en `~/UA_SD` |
| Front o API no cargan desde el navegador | Puertos 8081 / 3000 sin abrir en el grupo de seguridad (2.2) |
| El Monitor: "Fallo TLS ... ¿el certificado no incluye esta IP en el SAN?" | Certificados generados con otra IP, o truststore de otra generación: repetir la sección 1 y copiar otra vez |
| El Monitor: "No se pudo conectar con WM_Registry" | Puerto 8443 cerrado, o `registry` caído (`$DC ps`) |
| El Monitor: `NO_REGISTRADA` | Esa WS no se ha dado de alta: opción 1 del menú |
| `registry` reiniciándose | Mirar `$DC logs registry`: normalmente faltan los certificados en `~/UA_SD/certs` |
| Front: "API_Central responde 503" | La BD aún no existe: la Central no ha arrancado todavía |
| `kafka` en estado `Restarting` (EC2 Broker-Kafka) | Falta de memoria: recrearlo con la orden de la sección 10 |
| Riego "La estación no ha respondido" justo tras reiniciar un Engine | Kafka tarda unos segundos en asignar el consumidor del Engine: esperar y repetir |

---

## 10. Montaje desde cero (referencia)

Solo si hubiera que volver a crear las máquinas. Ambas: **Ubuntu, t2.micro, grupo de seguridad `default`** con
entradas abiertas (0.0.0.0/0) en **22, 9092, 5050, 8080, 8443, 3000 y 8081**, y una **Elastic IP** en cada una.

En cada EC2 (Docker + 1 GB de swap, porque la t2.micro solo tiene 1 GB de RAM):
```bash
sudo apt update -y && sudo apt install -y docker.io docker-compose-v2 git && sudo systemctl enable --now docker
sudo fallocate -l 1G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile && sudo swapon /swapfile && echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
```

**Kafka** (en `Broker-Kafka`; `ADVERTISED_LISTENERS` debe llevar SU Elastic IP):
```bash
sudo docker run -d --name kafka --restart unless-stopped -p 9092:9092 \
  -e KAFKA_HEAP_OPTS="-Xmx256m -Xms256m" \
  -e ALLOW_PLAINTEXT_LISTENER=yes \
  -e KAFKA_CFG_NODE_ID=0 \
  -e KAFKA_CFG_PROCESS_ROLES=controller,broker \
  -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@localhost:9093 \
  -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://18.211.92.44:9092 \
  bitnamilegacy/kafka:3.7.0
```

**Parte cloud** (en `WM-Central`): secciones 2.5 y 2.6 (sin la copia de seguridad: la Central crea la BD vacía).

**CI/CD**: `.github/workflows/deploy.yml` construye las 7 imágenes (linux/amd64) en cada push a `master`
(secrets del repo `DOCKER_USERNAME` y `DOCKER_PASSWORD`).

**Plan B sin Docker** en un PC del laboratorio (Java 17): `mvn clean package` en un portátil y copiar los jar.
Exportar las variables de `lab.env` (`set -a; . ./lab.env; set +a`, con `TRUSTSTORE_PATH` apuntando al truststore) y:
`java -jar WM_WS_M.jar 6000 184.194.154.93:5050 WS-01 "Parque Central"` y `java -jar WM_WS_E.jar 18.211.92.44:9092 localhost:6000`.
