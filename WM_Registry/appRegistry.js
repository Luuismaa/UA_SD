const fs = require("fs");
const https = require("https");
const crypto = require("crypto");
const express = require("express");
const Database = require("better-sqlite3");

//CONFIGURACIONES
const PUERTO = Number(process.env.PUERTO) || 8443;
const RUTA_DB = process.env.RUTA_DB || "/data/central.db";
const REGISTRY_API_KEY = process.env.REGISTRY_API_KEY;
const TOKEN_DURACION_S = Number(process.env.TOKEN_DURACION_S) || 3600;
const TLS_CERT = process.env.TLS_CERT || "/certs/cert.pem";
const TLS_KEY = process.env.TLS_KEY || "/certs/key.pem";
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
- Conexión a la base de datos SQLite compartida en modo WAL.
- @type {import("better-sqlite3").Database}
 */
let db;
try {
    db = new Database(RUTA_DB);
    db.pragma("journal_mode = WAL");
    db.pragma("busy_timeout = 3000");
} catch (error) {
    console.error("ERR: No se pudo abrir la base de datos SQLite en " + RUTA_DB + ":" + error.message);
    process.exit(1);
}

/**
- Instancia principal de la aplicación
 */
const appRegistry = express();
// Para poder procesar los parámetros como JSON
appRegistry.use(express.json());
//Si el JSON está mal formado
appRegistry.use((err, req, res, next) => {
    if (err instanceof SyntaxError && err.status === 400 && "body" in err) {
        return res.status(400).json({ error: "Cuerpo JSON mal formado" });
    }
    return next(err);
});

/**
- Devuelve la fecha en formato ISO-8601 con desplazamiento horario local
- (ej. 2026-12-12T10:31:07+01:00).
 *
- @param {Date} [fecha=new Date()] - Fecha a formatear.
- @returns {string} Fecha formateada en ISO-8601 con zona horaria.
 */
function fechaIsoConZona(fecha = new Date()) {
    function pad(n) {
        return String(n).padStart(2, "0");
    }
    const offsetMin = -fecha.getTimezoneOffset();
    let signo = "";
    if (offsetMin >= 0) {
        signo = "+";
    } else {
        signo = "-";
    }
    const absMin = Math.abs(offsetMin);
    return `${fecha.getFullYear()}-${pad(fecha.getMonth() + 1)}-${pad(fecha.getDate())}` +
        `T${pad(fecha.getHours())}:${pad(fecha.getMinutes())}:${pad(fecha.getSeconds())}` +
        `${signo}${pad(Math.floor(absMin / 60))}:${pad(absMin % 60)}`;
}

/**
- Comparación en tiempo cte para evitar ataques de temporización.
 *
- @param {string} a - Primera cadena a comparar.
- @param {string} b - Segunda cadena a comparar.
- @returns {boolean} `true` si ambas cadenas coinciden exactamente; `false` en caso contrario.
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
- Calcula el hash SHA-256 de un texto en formato hexadecimal.
 *
- @param {string} texto - Cadena de entrada.
- @returns {string} Hash SHA-256 en hexadecimal.
 */
function sha256Hex(texto) {
    return crypto.createHash("sha256").update(texto).digest("hex");
}

/**
- Genera un token aleatorio seguro, calcula su hash SHA-256 y fija su fecha de expiración.
 *
- @returns {CredencialesGeneradas} Objeto con el token, su hash y los datos de vigencia.
 */
function generarCredenciales() {
    //Genera 32 bytes aleatorios y los pasa a hexadecimal
    const token = crypto.randomBytes(32).toString("hex");
    //Calcula el hash SHA-256 del token para guardarlo en vez de guardar el token en claro
    const tokenHash = sha256Hex(token);
    const ahora = new Date();
    const expira = new Date(ahora.getTime() + TOKEN_TTL_MS);
    //Devuelve un objeto con el token, el hash y las fechas de creación y expiración
    return {
        //token generado
        token,
        //hash 256-almacenado 
        tokenHash,
        //fecha/hora actual
        actualizadoEn: fechaIsoConZona(ahora),
        //fecha/hora de caducidad
        expiraEn: fechaIsoConZona(expira)
    };
}

/**
- Construye la vista pública de una estación omitiendo campos sensibles como `tokenHash`.
 *
- @param {EstacionRegistro} fila - Ficha interna de la estación.
- @returns {VistaPublicaEstacion} Datos públicos y estado de vigencia del token.
 */
function vistaPublica(fila) {
    const expiraMs = fila.token_expira ? Date.parse(fila.token_expira) : 0;
    //Versión segura de la estación para respuestas de consulta
    return {
        //Identificador de la estación
        id: fila.id,
        //Ubicacion registrada
        ubicacion: fila.ubicacion,
        //Fecha de alta
        creadoEn: fila.fecha_alta,
        //Fecha de expiración del token
        expiraEn: fila.token_expira,
        //Boolean que indica si el token sigue vigente
        tokenVigente: Number.isFinite(expiraMs) && Date.now() < expiraMs
    };
}

/**
- Registra un evento en la tabla auditoría sin tumbar el proceso si falla la BD.
 *
- @param {string} actor - Entidad que origina la acción (ej. `WS-03` o `REGISTRY`).
- @param {string|null} ip - Dirección IP del cliente.
- @param {string} accion - Tipo de evento (`ALTA`, `BAJA`, `RENOVAR_TOKEN`, `AUTH`, `ERROR`).
- @param {string} resultado - Resultado de la operación (`OK`, `KO`, `INFO`, `ERROR`).
- @param {string} descripcion - Detalle del evento sin incluir tokens ni claves.
 */
function auditar(actor, ip, accion, resultado, descripcion) {
    try {
        db.prepare(
            "INSERT INTO auditoria (fecha, actor, ip, accion, resultado, descripcion) VALUES (?, ?, ?, ?, ?, ?)"
        ).run(fechaIsoConZona(), actor || "REGISTRY", ip || null, accion, resultado, descripcion);
    } catch (error) {
        console.error("ERR escribiendo en auditoria: ", error.message);
    }
}

/**
- Middleware de autenticación Bearer obligatorio para todas las rutas.
 *
- @param {import("express").Request} req - Petición HTTP entrante.
- @param {import("express").Response} res - Respuesta HTTP saliente (`401` si no está autorizado).
- @param {import("express").NextFunction} next - Siguiente middleware o ruta si la clave coincide.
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

appRegistry.use(verificarBearer);

/**
- Ruta de comprobación inicial del servicio.
- @name GET /
- @function
- @param {import("express").Request} request - Petición HTTP entrante.
- @param {import("express").Response} response - Respuesta HTTP saliente.
 */
//Registra una ruta get en la raíz
appRegistry.get("/", (request, response) => {
    //Responde con un json confirmando que el servicio está activo
    response.json({ message: "WM_Registry - API REST sobre HTTPS operativa" });
});

/**
- Consulta y devuelve el listado de todas las estaciones registradas, ordenadas por ID.
- @name GET /estaciones
- @function
- @param {import("express").Request} request - Petición HTTP entrante.
- @param {import("express").Response} response - Respuesta HTTP con el array de estaciones.
 */
// GET /estaciones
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
- Consulta los datos de una estación concreta a partir de su identificador en la URL.
- @name GET /estaciones/:id
- @function
- @param {import("express").Request} request - Petición con `params.id` (ID de estación).
- @param {import("express").Response} response - Respuesta HTTP (`200` con la estación o `404` si no existe).
 */
// GET /estaciones/:id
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
- Registra una nueva estación (`id` y `ubicacion` en el body) y emite su token inicial.
- @name POST /estaciones
- @function
- @param {import("express").Request} request - Petición con `{ id, ubicacion }` en `body`.
- @param {import("express").Response} response - Respuesta HTTP (`201` con los datos y el token, `400` o `409` en error).
 */
// POST /estaciones
appRegistry.post("/estaciones", (req, res) => {
    const { id, ubicacion } = req.body || {};
    const actor = typeof id === "string" && id.trim() ? id.trim() : "REGISTRY";
    if (typeof id !== "string" || !REGEX_ID_WS.test(id)) {
        auditar(actor, req.ip, "ALTA", "KO", "Formato de ID inválido");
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
            // Re-alta sobre fila existente (registrada = 0)
            db.prepare(
                `UPDATE estacion
                 SET ubicacion = ?, registrada = 1, fecha_alta = ?, token_hash = ?,
                     token_expira = ?, clave_aes = NULL, revocada = 0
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
- Renueva el token de una estación existente y actualiza su fecha de expiración.
- @name PUT /estaciones/:id/token
- @function
- @param {import("express").Request} request - Petición con `params.id` de la estación.
- @param {import("express").Response} response - Respuesta HTTP (`200` con el nuevo token o `404` si no existe).
 */
// PUT /estaciones/:id/token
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
        // Válido aunque haya caducado, siempre que el hash SHA-256 coincida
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
- Da de baja (elimina) una estación registrada a partir de su identificador.
- @name DELETE /estaciones/:id
- @function
- @param {import("express").Request} request - Petición con `params.id` de la estación.
- @param {import("express").Response} response - Respuesta HTTP (`200` al dar de baja o `404` si no existe).
 */
// DELETE /estaciones/:id (baja lógica: conserva la fila para mantener integridad referencial con riego)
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
- Crea el objeto de configuración TLS
- @type {import("https").ServerOptions}
 */
const opcionesHTTPS = {
    //Lee el contenido de key.pem.
    key: fs.readFileSync(TLS_KEY),
    //Lee el contenido de cert.pem.
    cert: fs.readFileSync(TLS_CERT)
};

/**
- Servidor HTTPS activo de WM_Registry.
- @type {import("https").Server}
 */
const servidor = https.createServer(opcionesHTTPS, appRegistry).listen(PUERTO, () => {
    console.log(`WM_Registry (HTTPS) escuchando en puerto ${PUERTO} usando BD ${RUTA_DB}`);
});

/**
- Cierra el servidor HTTPS y la conexión SQLite de forma ordenada al detener el proceso.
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