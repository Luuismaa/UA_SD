const fs = require("fs");
const path = require("path");
const https = require("https");
const crypto = require("crypto");
const express = require("express");
const bodyParser = require("body-parser");
/**
 * Instancia principal de la aplicación
 */
const appRegistry = express();
// Para poder procesar los parámetros dentro de body como JSON
appRegistry.use(bodyParser.json());
/**
 * Configuración (puerto, fichero de datos y certificados HTTPS)
 * @type {number}
 */
const port = Number(process.env.PORT) || 8443;
/**
 * Ruta del JSON donde se guardan las estaciones (__dirname es la carpeta donde está appRegistry)
 * @type {string}
 */
const FICHERO_DATOS = process.env.FICHERO_DATOS || path.join(__dirname, "estaciones.json");
/**
 * Ruta del archivo con la clave privada
 * @type {string}
 */
const SSL_KEY = process.env.SSL_KEY_PATH || path.join(__dirname, "certs", "key.pem");
//Donde buscar el certificado público TLS
/**
 * Ruta del archivo con el certificado público TLS
 *  @type {string}
 */
const SSL_CERT = process.env.SSL_CERT_PATH || path.join(__dirname, "certs", "cert.pem");
/**
 * Duración del token en milisegundos 
 * @type {number}
 */
const TOKEN_TTL_MS = (Number(process.env.TOKEN_TTL_S) || 3600) * 1000;
/**
 * Obliga a que los ID de estación tengan el formato WS- seguido exactamente de dos digitos (p. ej: WS-01)
 * @type {RegExp}
 */
const REGEX_ID_WS = /^WS-\d{2}$/;

/**
 * Representa los datos internos almacenados para una estación de riego
 * @typedef {Object} EstacionRegistro
 * @property {string} id - Identificador de la estación (por ejemplo, "WS-01").
 * @property {string} ubicacion - Ubicación física de la estación.
 * @property {string} creadoEn - Fecha y hora de alta.
 * @property {string} tokenHash - Hash SHA-256 del token activo de la estación.
 * @property {string} tokenActualizadoEn - Fecha y hora de emisión o última renovación del token
 * @property {string} expiraEn - Fecha y hora de caducidad del token en formato ISO-8601.
 * @property {number} expiraMs - Marca de tiempo de caducidad del token en milisegundos (epoch).
 */

/**
 * Representa la información pública (sin hash ni marcas internas) devuelta en las consultas.
 * @typedef {Object} VistaPublicaEstacion
 * @property {string} id - Identificador de la estación.
 * @property {string} ubicacion - Ubicación de la estación.
 * @property {string} creadoEn - Fecha de alta en formato
 * @property {string} tokenActualizadoEn - Fecha de última actualización del token.
 * @property {string} expiraEn - Fecha de expiración del token.
 * @property {boolean} tokenVigente - Indica si el token sigue vigente en el momento actual.
 */

/**
 * Credenciales generadas para una estación al darla de alta o renovar su token.
 * @typedef {Object} CredencialesGeneradas
 * @property {string} token - Token en texto plano (hexadecimal de 64 caracteres).
 * @property {string} tokenHash - Hash SHA-256 del token generado.
 * @property {string} actualizadoEn - Fecha y hora de emisión.
 * @property {string} expiraEn - Fecha y hora de expiración.
 * @property {number} expiraMs - Marca de tiempo de expiración en milisegundos.
 */

/**
 *  Lee el fichero estaciones.json. Si no existe lo crea vacío {}
 * @returns {Object<string, estacionRegistro>} Mapa de estaciones indexada por su ID
 */
function leerEstaciones() {
    try {
        //Comprueba si el fichero de estaciones todavía no existe en el disco
        if (!fs.existsSync(FICHERO_DATOS)) {
            //Si no existe lo crea vacío
            fs.writeFileSync(FICHERO_DATOS, "{}", "utf8");
            return {};
        }
        //Lee ael contenido del fichero
        const datos = fs.readFileSync(FICHERO_DATOS, "utf8");
        //Si hay contenido lo parsea a objeto JS, si esá vacío o solo tiene espacios, devuelve {}
        return datos.trim() ? JSON.parse(datos) : {};
    } catch (error) {
        console.error("Error leyendo fichero JSON:", error);
        return {};
    }
}
/**
 * Guarda el objeto completo de estaciones en formato JSON.
 *
 * @param {Object<string, EstacionRegistro>} estaciones - Mapa de estaciones a persistir.
 * @returns {void}
 */
function guardarEstaciones(estaciones) {
    //Serializa el objeto estaciones a json con sangría 2 espacios
    fs.writeFileSync(FICHERO_DATOS, JSON.stringify(estaciones, null, 2), "utf8");
}
/**
 * Genera un token aleatorio seguro, calcula su hash SHA-256 y fija su fecha de expiración.
 *
 * @returns {CredencialesGeneradas} Objeto con el token, su hash y los datos de vigencia.
 */
function generarCredenciales() {
    //Genera 32 bytes aleatorios y los pasa a hexadecimal
    const token = crypto.randomBytes(32).toString("hex");
    //Calcula el hash SHA-256 del token para guardarlo en vez de guardar el token en claro
    const tokenHash = crypto.createHash("sha256").update(token).digest("hex");
    //Guarda la marca de tiempo actual en milisegundos
    const ahora = Date.now();
    //Devuelve un objeto con el token, el hash y las fechas de creación y expiración
    return {
        //token generado
        token,
        //hash 256-almacenado 
        tokenHash,
        //fecha/hora actual
        actualizadoEn: new Date(ahora).toISOString(),
        //fecha/hora de caducidad
        expiraEn: new Date(ahora + TOKEN_TTL_MS).toISOString(),
        //momento exacto de caducidad en ms
        expiraMs: ahora + TOKEN_TTL_MS
    };
}
/**
 * Construye la vista pública de una estación omitiendo campos sensibles como `tokenHash`.
 *
 * @param {EstacionRegistro} est - Ficha interna de la estación.
 * @returns {VistaPublicaEstacion} Datos públicos y estado de vigencia del token.
 */
function vistaPublica(est) {
    //Versión segura de la estación para respuestas de consulta
    return {
        //Identificador de la estación
        id: est.id,
        //Ubicacion registrada
        ubicacion: est.ubicacion,
        //Fecha de alta
        creadoEn: est.creadoEn,
        //Fecha de última renovación del token
        tokenActualizadoEn: est.tokenActualizadoEn,
        //Fecha de expiración del token
        expiraEn: est.expiraEn,
        //Boolean que indica si el token sigue vigente
        tokenVigente: Date.now() < est.expiraMs
    };
}

/**
 * Ruta de comprobación inicial del servicio.
 * @name GET /
 * @function
 * @param {import("express").Request} request - Petición HTTP entrante.
 * @param {import("express").Response} response - Respuesta HTTP saliente.
 */
//Registra una ruta get en la raíz
appRegistry.get("/", (request, response) => {
    //Responde con un json confirmando que el servicio está activo
    response.json({ message: "WM_Registry - API REST sobre HTTPS operativa" });
});

/**
 * Consulta y devuelve el listado de todas las estaciones registradas, ordenadas por ID.
 * @name GET /estaciones
 * @function
 * @param {import("express").Request} request - Petición HTTP entrante.
 * @param {import("express").Response} response - Respuesta HTTP con el array de estaciones.
 */
appRegistry.get("/estaciones", (request, response) => {
    //Registra la petición en consola
    console.log("Listado de todas las estaciones");
    //Carga los datos actuales
    const estaciones = leerEstaciones();
    //Extrae todos los objetos de estación como array
    //.sort los ordena alfabéticamente por id (WS-01, WS-02 ...)
    //.map transforma cada estación a su vista pública sin datos sensibles
    const lista = Object.values(estaciones)
        .sort((a, b) => a.id.localeCompare(b.id))
        .map(vistaPublica);
    //Comprueba si hay estaciones registradas
    if (lista.length > 0) {
        //Devuelve el array en JSON
        response.json(lista);
    //Si no hay ninguna devuelve un array vacío
    } else {
        response.json([]);
    }
});
/**
 * Consulta los datos de una estación concreta a partir de su identificador en la URL.
 * @name GET /estaciones/:id
 * @function
 * @param {import("express").Request} request - Petición con `params.id` (ID de estación).
 * @param {import("express").Response} response - Respuesta HTTP (`200` con la estación o `404` si no existe).
 */
appRegistry.get("/estaciones/:id", (request, response) => {
    //Extrae el valor de id (WS-01)
    const { id } = request.params;
    //Imprime el log de la consulta
    console.log("Obtener datos de la estación " + id);
    //Lee las estaciones guardadas
    const estaciones = leerEstaciones();
    //Si no existe una clave con ese id responde con 404 Not Found y corta la ejecución
    if (!estaciones[id]) {
        return response.status(404).json({ error: "Estación no encontrada: " + id });
    }
    //Si existe, devuelve sus datos públicos en JSON
    response.json(vistaPublica(estaciones[id]));
});
/**
 * Registra una nueva estación (`id` y `ubicacion` en el body) y emite su token inicial.
 * @name POST /estaciones
 * @function
 * @param {import("express").Request} request - Petición con `{ id, ubicacion }` en `body`.
 * @param {import("express").Response} response - Respuesta HTTP (`201` con los datos y el token, `400` o `409` en error).
 */
appRegistry.post("/estaciones", (request, response) => {
    //Imprime el log de la consulta
    console.log("Alta de nueva estación");
    //Extrae ID y ubicación del cuerpo JSON {} si no viene nada
    const { id, ubicacion } = request.body || {};
    //Valuda que id exista y cumpla WS-XX
    if (!id || !REGEX_ID_WS.test(id)) {
        //Si falla devuelve 400 Bad Request
        return response.status(400).json({ error: "ID inválido. Formato esperado: WS-XX (ej. WS-01)" });
    }
    //Valida que ubicación no esté vacía ni contenga #
    if (!ubicacion || !ubicacion.trim() || ubicacion.includes("#")) {
        //Si falla devuelve 400 Bad Request
        return response.status(400).json({ error: "La ubicación es obligatoria y no puede contener '#'" });
    }
    //Lee el estado actual de las estaciones
    const estaciones = leerEstaciones();
    //Comprueba si ya existe una estación con ese id
    if (estaciones[id]) {
        //Si existe devuelve 409 Conflict
        return response.status(409).json({ error: "La estación " + id + " ya está registrada" });
    }
    //Genera el token, su hash y fechas
    const cred = generarCredenciales();
    //Crea ka ficha de la nueva estación en el objeto
    estaciones[id] = {
        id,
        ubicacion: ubicacion.trim(),
        creadoEn: cred.actualizadoEn,
        tokenHash: cred.tokenHash,
        tokenActualizadoEn: cred.actualizadoEn,
        expiraEn: cred.expiraEn,
        expiraMs: cred.expiraMs
    };
    //Persiste el cambio en estaciones.json
    guardarEstaciones(estaciones);
    //201 Created
    response.status(201).json({
        mensaje: "Estación registrada",
        ...vistaPublica(estaciones[id]),
        //Devuelve el token en claro por única vez al dar de alta
        token: cred.token
    });
});

/**
 * Renueva el token de una estación existente y actualiza su fecha de expiración.
 * @name PUT /estaciones/:id/token
 * @function
 * @param {import("express").Request} request - Petición con `params.id` de la estación.
 * @param {import("express").Response} response - Respuesta HTTP (`200` con el nuevo token o `404` si no existe).
 */
appRegistry.put("/estaciones/:id/token", (request, response) => {
    const { id } = request.params;
    console.log("Renovar token de la estación " + id);
    const estaciones = leerEstaciones();

    if (!estaciones[id]) {
        //404 Not Found 
        return response.status(404).json({ error: "Estación no encontrada: " + id });
    }
    //Nuevo token y nueva fecha de expiración
    const cred = generarCredenciales();
    estaciones[id].tokenHash = cred.tokenHash;
    estaciones[id].tokenActualizadoEn = cred.actualizadoEn;
    estaciones[id].expiraEn = cred.expiraEn;
    estaciones[id].expiraMs = cred.expiraMs;
    guardarEstaciones(estaciones);

    response.json({
        mensaje: "Token renovado",
        ...vistaPublica(estaciones[id]),
        //Nuevo token en claro
        token: cred.token
    });
});

/**
 * Da de baja (elimina) una estación registrada a partir de su identificador.
 * @name DELETE /estaciones/:id
 * @function
 * @param {import("express").Request} request - Petición con `params.id` de la estación.
 * @param {import("express").Response} response - Respuesta HTTP (`200` al dar de baja o `404` si no existe).
 */
appRegistry.delete("/estaciones/:id", (request, response) => {
    const { id } = request.params;
    console.log("Baja de la estación " + id);
    const estaciones = leerEstaciones();

    if (!estaciones[id]) {
        return response.status(404).json({ error: "Estación no encontrada: " + id });
    }

    delete estaciones[id];
    guardarEstaciones(estaciones);
    response.json({ mensaje: "Estación " + id + " dada de baja" });
});

//Comprueba que existan tanto la clave privada como el certificado.
if (!fs.existsSync(SSL_KEY) || !fs.existsSync(SSL_CERT)) {
    console.error("ERR: No se encuentran los certificados TLS en " + SSL_KEY + " y " + SSL_CERT);
    //Detiene el proceso con código de error 1 porque sin certificados no puede levantar HTTPS.
    process.exit(1);
}

/**
 * Crea el objeto de configuración TLS
 * @type {import("https").ServerOptions}
 */
const opcionesHTTPS = {
    //Lee el contenido de key.pem.
    key: fs.readFileSync(SSL_KEY),
    //Lee el contenido de cert.pem.
    cert: fs.readFileSync(SSL_CERT)
};
//crea el servidor HTTPS pasando las opciones TLS y la app Express, y lo pone a escuchar en port.
https.createServer(opcionesHTTPS, appRegistry).listen(port, () => {
    console.log(`Ejecutando WM_Registry (API REST HTTPS) en https://localhost:${port}`);
});