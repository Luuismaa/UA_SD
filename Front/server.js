/**
 * @file Servidor HTTP ligero para servir el frontend estático (`public/index.html`)
 * y exponer la configuración de conexión hacia `API_Central` en tiempo de ejecución.
 */

const http = require("http");
const fs = require("fs");
const path = require("path");

/**
 * Puerto TCP en el que escucha el servidor del frontend.
 * Toma el valor de `process.env.PUERTO` o `8081` por defecto.
 *
 * @type {number}
 */
const PUERTO = Number.parseInt(process.env.PUERTO || "8081", 10);

/**
 * URL pública base de `API_Central` accesible desde el navegador, sin barras finales ni sufijo `/api`.
 * Ejemplo en AWS: `http://184.194.154.93:3000`.
 * Si se deja vacía, el navegador usará `http(s)://<su-mismo-host>:3000` automáticamente.
 *
 * @type {string}
 */
const API_CENTRAL_URL = (process.env.API_CENTRAL_URL || "")
  .trim()
  .replace(/\/+$/, "")
  .replace(/\/api$/, "");

/**
 * Ruta absoluta al fichero `index.html` servido en `/` y `/index.html`.
 *
 * @type {string}
 */
const INDEX_PATH = path.join(__dirname, "public", "index.html");

/**
 * Atiende todas las peticiones HTTP entrantes del servidor del frontend.
 *
 * Rutas soportadas:
 * - `GET /` y `GET /index.html`: devuelve `public/index.html`.
 * - `GET /config`: devuelve la URL configurada de `API_Central` en JSON.
 * - `GET /health`: endpoint de estado (`{ ok: true }`).
 * - Cualquier otra ruta/método: responde `404`.
 *
 * @param {import("http").IncomingMessage} req - Petición HTTP entrante.
 * @param {import("http").ServerResponse} res - Respuesta HTTP saliente.
 * @returns {void}
 */
function manejarPeticion(req, res) {
  const url = new URL(req.url, `http://${req.headers.host || "localhost"}`);

  res.setHeader("X-Content-Type-Options", "nosniff");
  res.setHeader("Cache-Control", "no-store");

  if (req.method === "GET" && (url.pathname === "/" || url.pathname === "/index.html")) {
    fs.readFile(INDEX_PATH, (err, data) => {
      if (err) {
        res.writeHead(500, { "Content-Type": "text/plain; charset=utf-8" });
        res.end("Error cargando index.html");
        return;
      }
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.end(data);
    });
    return;
  }

  if (req.method === "GET" && url.pathname === "/config") {
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({ apiCentralUrl: API_CENTRAL_URL }));
    return;
  }

  if (req.method === "GET" && url.pathname === "/health") {
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({ ok: true }));
    return;
  }

  res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("No encontrado");
}

/**
 * Instancia del servidor HTTP del frontend.
 *
 * @type {import("http").Server}
 */
const server = http.createServer(manejarPeticion);

server.listen(PUERTO, "0.0.0.0", () => {
  console.log(`[FRONT] Escuchando en http://0.0.0.0:${PUERTO}`);
  console.log(`[FRONT] API_CENTRAL_URL = ${API_CENTRAL_URL || "(automática: mismo host, puerto 3000)"}`);
});