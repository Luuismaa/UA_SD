const fs = require("fs");
const https = require("https");
const crypto = require("crypto");
const express = require("express");
const Database = require("better-sqlite3");

// CONFIGURACIONES
const PUERTO = Number(process.env.PUERTO) || 8443;
const RUTA_DB = process.env.RUTA_DB || "/data/central.db";
const REGISTRY_API_KEY = process.env.REGISTRY_API_KEY;
const TOKEN_DURACION_S = Number(process.env.TOKEN_DURACION_S) || 3600;
// Los genera scripts/generar_cert_registry.sh (certificado con SAN). Se montan, nunca van en la imagen
const TLS_CERT = process.env.TLS_CERT || "/certs/registry-cert.pem";
const TLS_KEY = process.env.TLS_KEY || "/certs/registry-key.pem";
const TOKEN_TTL_MS = TOKEN_DURACION_S * 1000;
const REGEX_ID_WS = /^WS-\d{2}$/;

if (!REGISTRY_API_KEY) {
    console.error("ERR: Falta la variable REGISTRY_API_KEY");
    process.exit(1);
}
if (!fs.existsSync(TLS_KEY) || !fs.existsSync(TLS_CERT)) {
    console.error(`ERR: No se encuentran los certificados TLS en ${TLS_KEY} y ${TLS_CERT}`);
    process.exit(1);
}

/**
 * Comprueba al arrancar que la base de datos compartida ya tiene creadas
 * las tablas y columnas antes de aceptar peticiones.
 *
 * @param {import("better-sqlite3").Database} conexion - Instancia abierta de SQLite.
 */
function validarEsquemaBD(conexion) {
    const tablas = conexion
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('estacion', 'auditoria')")
        .all()
        .map((t) => t.name);

    if (!tablas.includes("estacion") || !tablas.includes("auditoria")) {
        throw new Error(
            "Faltan tablas obligatorias ('estacion' y/o 'auditoria'). " +
            "WM_Central debe migrar/crear la BD antes de arrancar WM_Registry."
        );
    }

    const colsEstacion = conexion.prepare("PRAGMA table_info(estacion)").all().map((c) => c.name);
    const requeridasEstacion = [
        "id",
        "ubicacion",
        "fuera_servicio",
        "registrada",
        "fecha_alta",
        "token_hash",
        "token_expira",
        "clave_aes",
        "revocada"
    ];
    const faltantesEstacion = requeridasEstacion.filter((c) => !colsEstacion.includes(c));
    if (faltantesEstacion.length > 0) {
        throw new Error(
            `La tabla 'estacion' no tiene el esquema del §3 (faltan: ${faltantesEstacion.join(", ")})`
        );
    }

    const colsAuditoria = conexion.prepare("PRAGMA table_info(auditoria)").all().map((c) => c.name);
    const requeridasAuditoria = ["id", "fecha", "actor", "ip", "accion", "resultado", "descripcion"];
    const faltantesAuditoria = requeridasAuditoria.filter((c) => !colsAuditoria.includes(c));
    if (faltantesAuditoria.length > 0) {
        throw new Error(
            `La tabla 'auditoria' no tiene el esquema del §3 (faltan: ${faltantesAuditoria.join(", ")})`
        );
    }
}

/**
 * Conexión a la base de datos SQLite compartida en modo WAL.
 * Exige que el fichero exista previamente para no crear una BD vacía sin esquema.
 *
 * @type {import("better-sqlite3").Database}
 */
let db;
try {
    db = new Database(RUTA_DB, { fileMustExist: true });
    db.pragma("journal_mode = WAL");
    db.pragma("busy_timeout = 3000");
    validarEsquemaBD(db);
} catch (error) {
    console.error("ERR: Base de datos SQLite inválida o ausente en " + RUTA_DB + ": " + error.message);
    process.exit(1);
}

/**
 * Devuelve la fecha en formato ISO-8601 con desplazamiento horario local
 * (ej. 2026-12-12T10:31:07+01:00).
 *
 * @param {Date} [fecha=new Date()] - Fecha a formatear.
 * @returns {string} Fecha formateada en ISO-8601 con zona horaria.
 */
function fechaIsoConZona(fecha = new Date()) {
    function pad(n) {
        return String(n).padStart(2, "0");
    }
    const offsetMin = -fecha.getTimezoneOffset();
    const signo = offsetMin >= 0 ? "+" : "-";
    const absMin = Math.abs(offsetMin);
    return `${fecha.getFullYear()}-${pad(fecha.getMonth() + 1)}-${pad(fecha.getDate())}` +
        `T${pad(fecha.getHours())}:${pad(fecha.getMinutes())}:${pad(fecha.getSeconds())}` +
        `${signo}${pad(Math.floor(absMin / 60))}:${pad(absMin % 60)}`;
}

/**
 * Comparación en tiempo constante para evitar ataques de temporización.
 *
 * @param {string} a - Primera cadena a comparar.
 * @param {string} b - Segunda cadena a comparar.
 * @returns {boolean} `true` si ambas cadenas coinciden exactamente; `false` en caso contrario.
 */
function compararSeguro(a, b) {
    if (typeof a !== "string" || typeof b !== "string") {
        return false;
    }
    const bufA = Buffer.from(a, "utf8");
    const bufB = Buffer.from(b, "utf8");
    if (bufA.length !== bufB.length) {
        return false;
    }
    return crypto.timingSafeEqual(bufA, bufB);
}

/**
 * Calcula el hash SHA-256 de un texto en formato hexadecimal.
 *
 * @param {string} texto - Cadena de entrada.
 * @returns {string} Hash SHA-256 en hexadecimal.
 */
function sha256Hex(texto) {
    return crypto.createHash("sha256").update(texto).digest("hex");
}

/**
 * Genera un token aleatorio seguro, calcula su hash SHA-256 y fija su fecha de expiración.
 *
 * @returns {{token: string, tokenHash: string, actualizadoEn: string, expiraEn: string}}
 *          Objeto con el token en claro, su hash y las marcas de vigencia.
 */
function generarCredenciales() {
    const token = crypto.randomBytes(32).toString("hex");
    const tokenHash = sha256Hex(token);
    const ahora = new Date();
    const expira = new Date(ahora.getTime() + TOKEN_TTL_MS);
    return {
        token,
        tokenHash,
        actualizadoEn: fechaIsoConZona(ahora),
        expiraEn: fechaIsoConZona(expira)
    };
}

/**
 * Construye la vista pública de una estación omitiendo campos sensibles como `token_hash` o `clave_aes`.
 *
 * @param {Object} fila - Fila leída de la tabla `estacion`.
 * @returns {{id: string, ubicacion: string, creadoEn: string, expiraEn: string, tokenVigente: boolean}}
 *          Datos públicos y estado de vigencia del token.
 */
function vistaPublica(fila) {
    const expiraMs = fila.token_expira ? Date.parse(fila.token_expira) : 0;
    return {
        id: fila.id,
        ubicacion: fila.ubicacion,
        creadoEn: fila.fecha_alta,
        expiraEn: fila.token_expira,
        tokenVigente: Number.isFinite(expiraMs) && Date.now() < expiraMs
    };
}

/**
 * Deja la IP del cliente en formato IPv4 normal.
 * Node escucha en IPv6 y "envuelve" las IPv4 como `::ffff:1.2.3.4`; la Central (Java) las
 * guarda como `1.2.3.4`. Sin esto, la misma WS aparecería con dos IPs distintas en la auditoría.
 *
 * @param {string|null|undefined} ip - IP tal y como la da `req.ip`.
 * @returns {string|null} IP sin el prefijo `::ffff:`, o `null` si no hay.
 */
function normalizarIp(ip) {
    return ip ? ip.replace(/^::ffff:/, "") : null;
}

/**
 * Registra un evento en la tabla `auditoria` sin tumbar el proceso si falla la BD.
 * Es el único punto de escritura en la auditoría, así que aquí se limpian actor e IP para
 * todas las llamadas:
 *  - El actor solo puede ser un ID de WS válido (`WS-XX`) o `REGISTRY`. El `id` llega del
 *    cliente (body o URL): si no tiene el formato, no se escribe tal cual en la auditoría.
 *  - La IP se normaliza con `normalizarIp`.
 *
 * @param {string} actor - Entidad que origina la acción (ej. `WS-03` o `REGISTRY`).
 * @param {string|null} ip - Dirección IP del cliente (`req.ip`).
 * @param {string} accion - Tipo de evento (`ALTA`, `BAJA`, `RENOVAR_TOKEN`, `AUTH`, `ERROR`).
 * @param {string} resultado - Resultado de la operación (`OK`, `KO`, `INFO`, `ERROR`).
 * @param {string} descripcion - Detalle del evento sin incluir tokens ni claves.
 */
function auditar(actor, ip, accion, resultado, descripcion) {
    const actorSeguro = typeof actor === "string" && REGEX_ID_WS.test(actor) ? actor : "REGISTRY";
    try {
        db.prepare(
            "INSERT INTO auditoria (fecha, actor, ip, accion, resultado, descripcion) VALUES (?, ?, ?, ?, ?, ?)"
        ).run(fechaIsoConZona(), actorSeguro, normalizarIp(ip), accion, resultado, descripcion);
    } catch (error) {
        console.error("ERR escribiendo en auditoria:", error.message);
    }
}

/**
 * Middleware de autenticación Bearer obligatorio para todas las rutas.
 * Se ejecuta antes de parsear el cuerpo JSON para descartar peticiones no autorizadas.
 *
 * @param {import("express").Request} req - Petición HTTP entrante.
 * @param {import("express").Response} res - Respuesta HTTP saliente (`401` si no está autorizado).
 * @param {import("express").NextFunction} next - Siguiente middleware o ruta si la clave coincide.
 */
function verificarBearer(req, res, next) {
    const cabecera = req.header("authorization") || "";
    const prefijo = "Bearer ";
    if (!cabecera.startsWith(prefijo)) {
        auditar("REGISTRY", req.ip, "AUTH", "KO", `Cabecera Authorization ausente o inválida en ${req.method} ${req.originalUrl}`);
        return res.status(401).json({ error: "No autorizado" });
    }
    const claveRecibida = cabecera.slice(prefijo.length);
    if (!compararSeguro(claveRecibida, REGISTRY_API_KEY)) {
        auditar("REGISTRY", req.ip, "AUTH", "KO", `API Key inválida en ${req.method} ${req.originalUrl}`);
        return res.status(401).json({ error: "No autorizado" });
    }
    return next();
}

/**
 * Instancia principal de la aplicación Express.
 */
const appRegistry = express();

// 1. Autenticación Bearer antes de parsear cuerpos JSON
appRegistry.use(verificarBearer);

// 2. Parseo de JSON y control de cuerpos mal formados
appRegistry.use(express.json());
appRegistry.use((err, req, res, next) => {
    if (err instanceof SyntaxError && err.status === 400 && "body" in err) {
        return res.status(400).json({ error: "Cuerpo JSON mal formado" });
    }
    return next(err);
});

/**
 * Ruta de comprobación inicial del servicio.
 *
 * @name GET /
 * @function
 * @param {import("express").Request} request - Petición HTTP entrante.
 * @param {import("express").Response} response - Respuesta HTTP saliente.
 */
appRegistry.get("/", (request, response) => {
    response.json({ message: "WM_Registry - API REST sobre HTTPS operativa" });
});

/**
 * Consulta y devuelve el listado de todas las estaciones registradas, ordenadas por ID.
 *
 * @name GET /estaciones
 * @function
 * @param {import("express").Request} req - Petición HTTP entrante.
 * @param {import("express").Response} res - Respuesta HTTP con el array de estaciones.
 */
appRegistry.get("/estaciones", (req, res) => {
    try {
        const filas = db.prepare(
            "SELECT id, ubicacion, fecha_alta, token_expira FROM estacion WHERE registrada = 1 ORDER BY id ASC"
        ).all();
        res.json(filas.map(vistaPublica));
    } catch (error) {
        console.error("ERR GET /estaciones:", error.message);
        auditar("REGISTRY", req.ip, "ERROR", "ERROR", "Error de BD en GET /estaciones");
        res.status(503).json({ error: "Error accediendo a la base de datos" });
    }
});

/**
 * Consulta los datos de una estación concreta a partir de su identificador en la URL.
 *
 * @name GET /estaciones/:id
 * @function
 * @param {import("express").Request} req - Petición con `params.id` (ID de estación).
 * @param {import("express").Response} res - Respuesta HTTP (`200` con la estación o `404` si no existe).
 */
appRegistry.get("/estaciones/:id", (req, res) => {
    const { id } = req.params;
    try {
        const fila = db.prepare(
            "SELECT id, ubicacion, fecha_alta, token_expira FROM estacion WHERE id = ? AND registrada = 1"
        ).get(id);

        if (!fila) {
            return res.status(404).json({ error: "Estación no encontrada: " + id });
        }
        return res.json(vistaPublica(fila));
    } catch (error) {
        console.error(`ERR GET /estaciones/${id}:`, error.message);
        auditar(id, req.ip, "ERROR", "ERROR", "Error de BD en GET /estaciones/" + id);
        return res.status(503).json({ error: "Error accediendo a la base de datos" });
    }
});

/**
 * Registra una nueva estación (`id` y `ubicacion` en el body) y emite su token inicial.
 * Si la fila existía dada de baja (`registrada = 0`), la reactiva sin tocar `revocada`
 * (bandera reservada exclusivamente a `WM_Central` mediante `REAUTH`).
 *
 * @name POST /estaciones
 * @function
 * @param {import("express").Request} req - Petición con `{ id, ubicacion }` en `body`.
 * @param {import("express").Response} res - Respuesta HTTP (`201` con los datos y el token, `400` o `409` en error).
 */
appRegistry.post("/estaciones", (req, res) => {
    const { id, ubicacion } = req.body || {};
    if (typeof id !== "string" || !REGEX_ID_WS.test(id)) {
        //auditar() pone actor = REGISTRY: el id no es válido y no se guarda lo que haya enviado
        auditar(id, req.ip, "ALTA", "KO", "Formato de ID inválido");
        return res.status(400).json({ error: "ID inválido. Formato esperado: WS-XX (ej. WS-01)" });
    }
    if (typeof ubicacion !== "string" || !ubicacion.trim() || ubicacion.includes("#")) {
        auditar(id, req.ip, "ALTA", "KO", "Ubicación vacía o con carácter '#'");
        return res.status(400).json({ error: "La ubicación es obligatoria y no puede contener '#'" });
    }
    const ubicacionLimpia = ubicacion.trim();
    try {
        const existente = db.prepare("SELECT id, registrada FROM estacion WHERE id = ?").get(id);
        if (existente && existente.registrada === 1) {
            auditar(id, req.ip, "ALTA", "KO", "La estación ya estaba registrada");
            return res.status(409).json({ error: "La estación " + id + " ya está registrada" });
        }
        const cred = generarCredenciales();
        if (existente) {
            // Re-alta sobre fila existente (registrada = 0): NO modifica `revocada`
            db.prepare(
                `UPDATE estacion
                 SET ubicacion = ?, registrada = 1, fecha_alta = ?, token_hash = ?,
                     token_expira = ?, clave_aes = NULL
                 WHERE id = ?`
            ).run(ubicacionLimpia, cred.actualizadoEn, cred.tokenHash, cred.expiraEn, id);
        } else {
            db.prepare(
                `INSERT INTO estacion
                 (id, ubicacion, fuera_servicio, registrada, fecha_alta, token_hash, token_expira, clave_aes, revocada)
                 VALUES (?, ?, 0, 1, ?, ?, ?, NULL, 0)`
            ).run(id, ubicacionLimpia, cred.actualizadoEn, cred.tokenHash, cred.expiraEn);
        }
        auditar(id, req.ip, "ALTA", "OK", `Estación registrada en ${ubicacionLimpia}`);
        return res.status(201).json({
            mensaje: "Estación registrada",
            id,
            ubicacion: ubicacionLimpia,
            creadoEn: cred.actualizadoEn,
            expiraEn: cred.expiraEn,
            tokenVigente: true,
            token: cred.token
        });
    } catch (error) {
        console.error(`ERR POST /estaciones (${id}):`, error.message);
        auditar(id, req.ip, "ALTA", "ERROR", "Error de BD al dar de alta la estación");
        return res.status(503).json({ error: "Error accediendo a la base de datos" });
    }
});

/**
 * Renueva el token de una estación existente verificando `tokenActual` (válido aunque haya caducado).
 *
 * @name PUT /estaciones/:id/token
 * @function
 * @param {import("express").Request} req - Petición con `params.id` y `{ tokenActual }` en `body`.
 * @param {import("express").Response} res - Respuesta HTTP (`200` con el nuevo token, `401` o `404`).
 */
appRegistry.put("/estaciones/:id/token", (req, res) => {
    const { id } = req.params;
    const { tokenActual } = req.body || {};
    try {
        const fila = db.prepare(
            "SELECT id, ubicacion, fecha_alta, token_hash, token_expira FROM estacion WHERE id = ? AND registrada = 1"
        ).get(id);
        if (!fila) {
            auditar(id, req.ip, "RENOVAR_TOKEN", "KO", "Estación no encontrada o no registrada");
            return res.status(404).json({ error: "Estación no encontrada: " + id });
        }
        if (typeof tokenActual !== "string" || !tokenActual.trim() || !fila.token_hash) {
            auditar(id, req.ip, "RENOVAR_TOKEN", "KO", "tokenActual ausente");
            return res.status(401).json({ error: "tokenActual inválido o ausente" });
        }
        const hashRecibido = sha256Hex(tokenActual);
        if (!compararSeguro(hashRecibido, fila.token_hash)) {
            auditar(id, req.ip, "RENOVAR_TOKEN", "KO", "tokenActual no coincide");
            return res.status(401).json({ error: "tokenActual inválido" });
        }
        const cred = generarCredenciales();
        db.prepare(
            "UPDATE estacion SET token_hash = ?, token_expira = ? WHERE id = ?"
        ).run(cred.tokenHash, cred.expiraEn, id);
        auditar(id, req.ip, "RENOVAR_TOKEN", "OK", "Token renovado correctamente");
        return res.json({
            mensaje: "Token renovado",
            id: fila.id,
            ubicacion: fila.ubicacion,
            creadoEn: fila.fecha_alta,
            expiraEn: cred.expiraEn,
            tokenVigente: true,
            token: cred.token
        });
    } catch (error) {
        console.error(`ERR PUT /estaciones/${id}/token:`, error.message);
        auditar(id, req.ip, "RENOVAR_TOKEN", "ERROR", "Error de BD al renovar el token");
        return res.status(503).json({ error: "Error accediendo a la base de datos" });
    }
});

/**
 * Da de baja lógica una estación registrada (`registrada = 0`, limpiando token y clave AES)
 * para conservar la integridad referencial con la tabla `riego`.
 *
 * Al autenticar únicamente con la clave compartida `REGISTRY_API_KEY`, 
 * cualquier Monitor autenticado puede dar de baja a otra estación.
 *
 * @name DELETE /estaciones/:id
 * @function
 * @param {import("express").Request} req - Petición con `params.id` de la estación.
 * @param {import("express").Response} res - Respuesta HTTP (`200` al dar de baja o `404` si no existe).
 */
appRegistry.delete("/estaciones/:id", (req, res) => {
    const { id } = req.params;
    try {
        const fila = db.prepare("SELECT id FROM estacion WHERE id = ? AND registrada = 1").get(id);
        if (!fila) {
            auditar(id, req.ip, "BAJA", "KO", "Estación no encontrada o ya dada de baja");
            return res.status(404).json({ error: "Estación no encontrada: " + id });
        }
        db.prepare(
            "UPDATE estacion SET registrada = 0, token_hash = NULL, token_expira = NULL, clave_aes = NULL WHERE id = ?"
        ).run(id);
        auditar(id, req.ip, "BAJA", "OK", "Estación dada de baja");
        return res.json({ mensaje: "Estación " + id + " dada de baja" });
    } catch (error) {
        console.error(`ERR DELETE /estaciones/${id}:`, error.message);
        auditar(id, req.ip, "BAJA", "ERROR", "Error de BD al dar de baja la estación");
        return res.status(503).json({ error: "Error accediendo a la base de datos" });
    }
});

/**
 * Cualquier ruta que no sea de las anteriores: 404 en JSON.
 * Sin esto, Express responde con una página HTML, y el Monitor siempre espera JSON.
 * Solo llegan aquí peticiones con la API Key correcta (verificarBearer va antes).
 */
appRegistry.use((req, res) => {
    res.status(404).json({ error: "Ruta no encontrada: " + req.method + " " + req.path });
});

/**
 * Último manejador de errores (Express lo reconoce por tener 4 parámetros).
 * Cualquier excepción no prevista acaba aquí y se responde en JSON sin enseñar el detalle
 * interno al cliente (el detalle se queda en el log del servidor).
 * Si el error ya trae un código 4xx (p. ej. 413 del parser de JSON: cuerpo demasiado grande),
 * se respeta, porque es culpa de la petición; cualquier otro es un 500.
 */
appRegistry.use((err, req, res, next) => {
    const estado = Number.isInteger(err.status) && err.status >= 400 && err.status < 500 ? err.status : 500;
    console.error(`ERR ${estado} en ${req.method} ${req.originalUrl}:`, err.message);
    res.status(estado).json({ error: estado === 500 ? "Error interno del servidor" : "Petición no válida" });
});

/**
 * Configuración TLS cargada desde los ficheros montados por volumen.
 * `minVersion: "TLSv1.3"`: igual que el socket de la Central, solo la versión moderna de TLS
 * (el HttpClient de Java del Monitor la soporta).
 *
 * @type {import("https").ServerOptions}
 */
const opcionesHTTPS = {
    key: fs.readFileSync(TLS_KEY),
    cert: fs.readFileSync(TLS_CERT),
    minVersion: "TLSv1.3"
};

/**
 * Servidor HTTPS activo de WM_Registry.
 *
 * @type {import("https").Server}
 */
const servidor = https.createServer(opcionesHTTPS, appRegistry).listen(PUERTO, () => {
    console.log(`WM_Registry (HTTPS) escuchando en puerto ${PUERTO} usando BD ${RUTA_DB}`);
});

/**
 * Cierra el servidor HTTPS y la conexión SQLite de forma ordenada al detener el proceso.
 */
function cerrarLimpiamente() {
    servidor.close(() => {
        try {
            db.close();
        } catch (e) {
            console.error("ERR cerrando SQLite:", e.message);
        }
        process.exit(0);
    });
}

process.on("SIGINT", cerrarLimpiamente);
process.on("SIGTERM", cerrarLimpiamente);