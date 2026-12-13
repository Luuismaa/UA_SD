package wm.api;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.json.JSONException;
import org.json.JSONObject;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.SQLException;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

/**
 * El servidor HTTP de API_Central: rutas, CORS, autenticación de las escrituras, validación y
 * códigos de estado. El SQL está en BaseDatosApi. Usa el servidor HTTP que trae Java (como el
 * panel de la Central), sin frameworks.
 *
 *   GET    /api/estaciones            todas las WS registradas (estado, causas, token, clima...)
 *   GET    /api/estaciones/{id}       una                                  · 404 si no existe
 *   GET    /api/riegos?enCurso=true&limite=50
 *   GET    /api/operarios
 *   GET    /api/clima
 *   GET    /api/auditoria?limite=50&actor=WS-03
 *   GET    /api/sistema               quién está vivo (Central, Kafka, WM_W, OpenWeather)
 *   PUT    /api/clima/{id}     🔒     WM_W: el clima de una WS
 *   DELETE /api/clima/{id}     🔒     WM_W: la WS ya no está en su fichero de ciudades
 *
 * 🔒 = "Authorization: Bearer <API_CENTRAL_KEY>" (D20). Las lecturas son públicas: el Front se
 * abre en un navegador y no puede guardar secretos.
 *
 * Respuestas siempre en JSON. Errores: {"error": "..."} con 400 (petición mal formada), 401 (sin
 * clave), 404, 405 (método), 413 (cuerpo demasiado grande) y 503 (la BD no responde).
 */
public class ServidorApi {

    //Un PUT de clima ocupa unos 200 bytes: 16 KB sobra. Más es un error o un intento de saturarnos
    private static final int MAX_CUERPO = 16 * 1024;
    private static final int LIMITE_POR_DEFECTO = 50;
    private static final int LIMITE_MAXIMO = 500;
    private static final Pattern ID_WS = Pattern.compile("WS-\\d{2}");
    private static final Pattern ACTOR = Pattern.compile("[A-Z0-9_-]{1,20}");
    private static final Set<String> MOTIVOS = Set.of("HELADA", "LLUVIA");
    private static final Set<String> ERRORES_CLIMA = Set.of("OPENWEATHER_NO_DISPONIBLE", "CIUDAD_NO_ENCONTRADA");

    private final BaseDatosApi bd;
    private final int puerto;
    //La clave en bytes, para compararla en tiempo constante
    private final byte[] clave;
    //¿Falló la BD en la última petición? Para avisar solo al cambiar, no en cada petición
    private final AtomicBoolean bdFallando = new AtomicBoolean(false);

    public ServidorApi(BaseDatosApi bd, int puerto, String clave) {
        this.bd = bd;
        this.puerto = puerto;
        this.clave = clave.getBytes(StandardCharsets.UTF_8);
    }

    public void arrancar() throws IOException {
        HttpServer servidor = HttpServer.create(new InetSocketAddress(puerto), 0);
        servidor.createContext("/", this::atender);
        //Varios hilos: el Front de varios navegadores y WM_W a la vez
        servidor.setExecutor(Executors.newFixedThreadPool(8));
        servidor.start();
        System.out.println("[API] API_Central escuchando en http://0.0.0.0:" + puerto + "/api");
    }

    /**
     * Punto de entrada de TODAS las peticiones. Aquí está lo común: CORS, preflight, traducir
     * los errores a códigos HTTP y cerrar siempre el intercambio.
     */
    private void atender(HttpExchange ex) {
        try {
            //CORS: el Front se sirve desde otro origen (otro puerto) y el navegador solo le deja leer
            //nuestras respuestas si lo autorizamos. "*" vale porque las lecturas son públicas y las
            //escrituras no dependen de cookies, sino de la clave
            ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            ex.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, PUT, DELETE, OPTIONS");
            ex.getResponseHeaders().set("Access-Control-Allow-Headers", "Authorization, Content-Type");
            ex.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
            ex.getResponseHeaders().set("Cache-Control", "no-store");

            //Preflight: antes de un PUT con cabecera Authorization, el navegador pregunta con OPTIONS
            if (ex.getRequestMethod().equals("OPTIONS")) {
                ex.sendResponseHeaders(204, -1);
                return;
            }
            Object respuesta = enrutar(ex);
            if (bdFallando.compareAndSet(true, false)) {
                log("la BD vuelve a responder");
            }
            if (respuesta == null) {
                ex.sendResponseHeaders(204, -1);
            } else {
                enviar(ex, 200, respuesta.toString());
            }
        } catch (ErrorApi e) {
            enviarError(ex, e.getCodigo(), e.getMessage());
        } catch (SQLException e) {
            //La BD no existe todavía, está bloqueada más de 3 s o le falta una tabla: no es culpa del cliente
            if (bdFallando.compareAndSet(false, true)) {
                log("la BD no responde (" + e.getMessage() + "): se responde 503 hasta que vuelva");
            }
            enviarError(ex, 503, "Base de datos no disponible");
        } catch (Exception e) {
            log("error inesperado en " + ex.getRequestMethod() + " " + ex.getRequestURI().getPath() + ": " + e);
            enviarError(ex, 500, "Error interno");
        } finally {
            ex.close();
        }
    }

    /**
     * Decide qué hacer según el método y la ruta.
     * @return lo que hay que devolver (JSONObject o JSONArray), o null para 204 sin cuerpo
     */
    private Object enrutar(HttpExchange ex) throws ErrorApi, SQLException, IOException {
        String metodo = ex.getRequestMethod();
        List<String> ruta = partes(ex.getRequestURI().getPath());
        Map<String, String> query = query(ex.getRequestURI().getRawQuery());

        if (ruta.size() < 2 || !ruta.get(0).equals("api")) {
            throw new ErrorApi(404, "Ruta desconocida");
        }
        String recurso = ruta.get(1);
        String id = ruta.size() == 3 ? ruta.get(2) : null;
        if (ruta.size() > 3) {
            throw new ErrorApi(404, "Ruta desconocida");
        }

        switch (recurso) {
            case "estaciones" -> {
                soloMetodo(ex, "GET");
                if (id == null) {
                    return bd.estaciones(null);
                }
                comprobarIdWs(id);
                var lista = bd.estaciones(id);
                if (lista.isEmpty()) {
                    throw new ErrorApi(404, "La estación " + id + " no está registrada");
                }
                return lista.get(0);
            }
            case "riegos" -> {
                sinId(id);
                soloMetodo(ex, "GET");
                return bd.riegos(booleano(query.get("enCurso")), limite(query.get("limite")));
            }
            case "operarios" -> {
                sinId(id);
                soloMetodo(ex, "GET");
                return bd.operarios();
            }
            case "auditoria" -> {
                sinId(id);
                soloMetodo(ex, "GET");
                String actor = query.get("actor");
                if (actor != null && !ACTOR.matcher(actor).matches()) {
                    throw new ErrorApi(400, "actor no válido (ej.: WS-03, FO-02, CENTRAL)");
                }
                return bd.auditoria(limite(query.get("limite")), actor);
            }
            case "sistema" -> {
                sinId(id);
                soloMetodo(ex, "GET");
                return bd.sistema();
            }
            case "clima" -> {
                if (id == null) {
                    soloMetodo(ex, "GET");
                    return bd.clima();
                }
                comprobarIdWs(id);
                if (metodo.equals("PUT")) {
                    autorizar(ex);
                    return guardarClima(ex, id);
                }
                if (metodo.equals("DELETE")) {
                    autorizar(ex);
                    if (!bd.borrarClima(id, ip(ex))) {
                        throw new ErrorApi(404, "No hay clima guardado para " + id);
                    }
                    return null;
                }
                ex.getResponseHeaders().set("Allow", "PUT, DELETE, OPTIONS");
                throw new ErrorApi(405, "Método no permitido: usa PUT o DELETE");
            }
            default -> throw new ErrorApi(404, "Ruta desconocida");
        }
    }

    /**
     * PUT /api/clima/{id}: valida el cuerpo y lo guarda.
     *
     * Cuerpo (el que envía WM_W): {"ciudad", "temperatura", "condicion", "alerta", "motivo", "error"}
     *  - Sin error: "alerta" es obligatoria (true/false; también se acepta 1/0). Con alerta, motivo
     *    HELADA o LLUVIA.
     *  - Con error (OPENWEATHER_NO_DISPONIBLE o CIUDAD_NO_ENCONTRADA): "alerta" se ignora y se
     *    conserva la anterior (D14). WM_W ni siquiera la envía.
     */
    private JSONObject guardarClima(HttpExchange ex, String idWs) throws ErrorApi, SQLException, IOException {
        JSONObject json = leerJson(ex);

        String ciudad = texto(json, "ciudad", 100);
        if (ciudad == null || ciudad.isBlank()) {
            throw new ErrorApi(400, "Falta \"ciudad\"");
        }
        String error = texto(json, "error", 50);
        if (error != null && !ERRORES_CLIMA.contains(error)) {
            throw new ErrorApi(400, "\"error\" debe ser null, OPENWEATHER_NO_DISPONIBLE o CIUDAD_NO_ENCONTRADA");
        }
        Double temperatura = null;
        if (json.has("temperatura") && !json.isNull("temperatura")) {
            if (!(json.get("temperatura") instanceof Number n) || !Double.isFinite(n.doubleValue())
                    || n.doubleValue() < -90 || n.doubleValue() > 60) {
                throw new ErrorApi(400, "\"temperatura\" debe ser un número de °C razonable (-90 a 60)");
            }
            temperatura = ((Number) json.get("temperatura")).doubleValue();
        }
        String condicion = texto(json, "condicion", 50);

        Boolean alerta = null;
        String motivo = null;
        if (error == null) {
            alerta = booleanoJson(json, "alerta");
            if (alerta == null) {
                throw new ErrorApi(400, "Falta \"alerta\" (true/false): solo puede faltar si llega \"error\"");
            }
            if (alerta) {
                motivo = texto(json, "motivo", 20);
                if (motivo == null || !MOTIVOS.contains(motivo)) {
                    throw new ErrorApi(400, "Con alerta, \"motivo\" debe ser HELADA o LLUVIA");
                }
            }
        }

        BaseDatosApi.ResultadoClima r = bd.guardarClima(idWs,
                new BaseDatosApi.DatosClima(ciudad.trim(), temperatura, condicion, alerta, motivo, error), ip(ex));
        if (r.cambio()) {
            log(idWs + " (" + ciudad + "): " + (r.alerta() ? "ALERTA " + r.motivo() : "fin de la alerta"));
        }
        return new JSONObject()
                .put("idWS", idWs)
                .put("alerta", r.alerta())
                .put("motivo", r.motivo() != null ? r.motivo() : JSONObject.NULL)
                .put("conservada", r.conservada());
    }

    /**
     * Las escrituras exigen "Authorization: Bearer <API_CENTRAL_KEY>" (D20). Se compara en tiempo
     * constante (MessageDigest.isEqual): con equals() se podría ir adivinando la clave midiendo
     * cuánto tarda en fallar. Los rechazos se auditan con la IP: alguien está intentando escribir.
     */
    private void autorizar(HttpExchange ex) throws ErrorApi {
        String cabecera = ex.getRequestHeaders().getFirst("Authorization");
        byte[] recibida = cabecera != null && cabecera.startsWith("Bearer ")
                ? cabecera.substring(7).getBytes(StandardCharsets.UTF_8) : new byte[0];
        if (!MessageDigest.isEqual(recibida, clave)) {
            String quePidio = ex.getRequestMethod() + " " + ex.getRequestURI().getPath();
            log(quePidio + " rechazado desde " + ip(ex) + ": " + (cabecera == null ? "sin clave" : "clave incorrecta"));
            bd.auditar("DESCONOCIDO", ip(ex), "ERROR", "KO",
                    quePidio + " rechazado: " + (cabecera == null ? "sin cabecera Authorization" : "clave incorrecta"));
            ex.getResponseHeaders().set("WWW-Authenticate", "Bearer");
            throw new ErrorApi(401, "Hace falta Authorization: Bearer <API_CENTRAL_KEY>");
        }
    }

    // ------------------------------------------------------------------ validación

    private static void soloMetodo(HttpExchange ex, String permitido) throws ErrorApi {
        if (!ex.getRequestMethod().equals(permitido)) {
            ex.getResponseHeaders().set("Allow", permitido + ", OPTIONS");
            throw new ErrorApi(405, "Método no permitido: usa " + permitido);
        }
    }

    private static void sinId(String id) throws ErrorApi {
        if (id != null) {
            throw new ErrorApi(404, "Ruta desconocida");
        }
    }

    private static void comprobarIdWs(String id) throws ErrorApi {
        if (!ID_WS.matcher(id).matches()) {
            throw new ErrorApi(400, "Id de estación no válido (formato WS-XX)");
        }
    }

    //?enCurso=true|false (sin él: false)
    private static boolean booleano(String valor) throws ErrorApi {
        if (valor == null || valor.equals("false")) {
            return false;
        }
        if (valor.equals("true")) {
            return true;
        }
        throw new ErrorApi(400, "enCurso debe ser true o false");
    }

    //?limite=N, de 1 a 500 (sin él: 50)
    private static int limite(String valor) throws ErrorApi {
        if (valor == null) {
            return LIMITE_POR_DEFECTO;
        }
        try {
            int n = Integer.parseInt(valor);
            if (n >= 1 && n <= LIMITE_MAXIMO) {
                return n;
            }
        } catch (NumberFormatException e) {
            //cae al error de abajo
        }
        throw new ErrorApi(400, "limite debe ser un número entre 1 y " + LIMITE_MAXIMO);
    }

    /**
     * Un campo de texto opcional: null si no está o es null; 400 si no es texto o es demasiado largo.
     */
    private static String texto(JSONObject json, String campo, int maximo) throws ErrorApi {
        if (!json.has(campo) || json.isNull(campo)) {
            return null;
        }
        if (!(json.get(campo) instanceof String s) || s.length() > maximo) {
            throw new ErrorApi(400, "\"" + campo + "\" debe ser texto de " + maximo + " caracteres como mucho");
        }
        return s;
    }

    //true/false, o 1/0 (la columna de la BD es 0/1). null si no está
    private static Boolean booleanoJson(JSONObject json, String campo) throws ErrorApi {
        if (!json.has(campo) || json.isNull(campo)) {
            return null;
        }
        Object v = json.get(campo);
        if (v instanceof Boolean b) {
            return b;
        }
        if (v instanceof Number n && (n.intValue() == 0 || n.intValue() == 1) && n.doubleValue() == n.intValue()) {
            return n.intValue() == 1;
        }
        throw new ErrorApi(400, "\"" + campo + "\" debe ser true o false");
    }

    /**
     * Lee el cuerpo como JSON, con un tamaño máximo (se lee un byte de más para saber si se pasa).
     */
    private static JSONObject leerJson(HttpExchange ex) throws ErrorApi, IOException {
        byte[] cuerpo;
        try (InputStream in = ex.getRequestBody()) {
            cuerpo = in.readNBytes(MAX_CUERPO + 1);
        }
        if (cuerpo.length > MAX_CUERPO) {
            throw new ErrorApi(413, "Cuerpo demasiado grande (máximo " + MAX_CUERPO + " bytes)");
        }
        try {
            return new JSONObject(new String(cuerpo, StandardCharsets.UTF_8));
        } catch (JSONException e) {
            throw new ErrorApi(400, "El cuerpo no es un objeto JSON válido");
        }
    }

    // ------------------------------------------------------------------ auxiliares

    //"/api/estaciones/WS-03/" -> [api, estaciones, WS-03]
    private static List<String> partes(String ruta) {
        List<String> lista = new ArrayList<>();
        for (String p : ruta.split("/")) {
            if (!p.isEmpty()) {
                lista.add(p);
            }
        }
        return lista;
    }

    //"enCurso=true&limite=5" -> {enCurso=true, limite=5}
    private static Map<String, String> query(String raw) {
        Map<String, String> m = new HashMap<>();
        if (raw == null) {
            return m;
        }
        for (String par : raw.split("&")) {
            String[] kv = par.split("=", 2);
            if (kv.length == 2) {
                m.put(URLDecoder.decode(kv[0], StandardCharsets.UTF_8), URLDecoder.decode(kv[1], StandardCharsets.UTF_8));
            }
        }
        return m;
    }

    private static String ip(HttpExchange ex) {
        return ex.getRemoteAddress().getAddress().getHostAddress();
    }

    private static void enviar(HttpExchange ex, int codigo, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(codigo, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static void enviarError(HttpExchange ex, int codigo, String mensaje) {
        try {
            enviar(ex, codigo, new JSONObject().put("error", mensaje).toString());
        } catch (IOException e) {
            //El cliente ya se ha ido: no hay a quién responder
        }
    }

    private static void log(String texto) {
        System.out.println("[" + LocalTime.now().withNano(0) + "] [API] " + texto.replaceAll("\\p{Cntrl}", " "));
    }
}
