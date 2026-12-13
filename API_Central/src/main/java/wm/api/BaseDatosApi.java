package wm.api;

import org.json.JSONArray;
import org.json.JSONObject;
import org.sqlite.SQLiteConfig;
import org.sqlite.SQLiteOpenMode;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Todo el SQL de API_Central. Lee lo que escriben la Central y el Registry y escribe solo lo suyo
 * (diseño §3): la tabla clima, los latidos WM_W y OPENWEATHER, y su auditoría.
 *
 * Conexiones: una por petición (try-with-resources). Abrir una conexión SQLite es abrir un
 * fichero, cuesta muy poco, y así cada hilo del servidor HTTP tiene la suya: con WAL varias
 * lecturas van a la vez, y ninguna espera a otra petición de la propia API.
 *
 * La API NO crea la BD ni las tablas: eso es de la Central. Se abre en modo lectura/escritura
 * SIN crear: si RUTA_DB está mal o el volumen no está montado, falla (503) en vez de crear un
 * fichero vacío y responder "no hay estaciones" como si todo fuera bien.
 *
 * Nunca se lee ni se devuelve token_hash ni clave_aes: solo la caducidad del token.
 */
public class BaseDatosApi {

    //Mismo formato que la auditoría de la Central: 2026-12-13T10:31:07+01:00
    static final DateTimeFormatter FORMATO_FECHA = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ssxxx");
    //Si la BD está ocupada por otro proceso, esperar hasta 3 s antes de fallar (igual que la Central)
    private static final int BUSY_TIMEOUT_MS = 3000;
    //"Vivo" = latido más reciente que esto (diseño §9). La Central late cada segundo y WM_W
    //hace un PUT cada 4 s por estación
    private static final Duration CENTRAL_VIVA = Duration.ofSeconds(5);
    private static final Duration WMW_VIVO = Duration.ofSeconds(15);

    //Auditoría: los mismos límites que en la Central
    private static final Pattern ACTOR_VALIDO = Pattern.compile("[A-Z0-9_-]{1,20}");
    private static final Pattern IP_VALIDA = Pattern.compile("[0-9a-fA-F:.]{2,45}");
    private static final int MAX_DESCRIPCION = 300;

    /**
     * Lo que llega en un PUT /api/clima/{id}, ya validado por ServidorApi.
     * @param alerta null cuando llega error (D14: entonces se conserva la anterior)
     */
    public record DatosClima(String ciudad, Double temperatura, String condicion, Boolean alerta,
                             String motivo, String error) { }

    /**
     * Cómo ha quedado el clima de una WS tras un PUT.
     * @param conservada true si llegó un error y se ha mantenido la alerta anterior (D14)
     * @param cambio     true si la alerta ha cambiado (se ha auditado)
     */
    public record ResultadoClima(boolean alerta, String motivo, boolean conservada, boolean cambio) { }

    private final String url;
    private final SQLiteConfig config;

    public BaseDatosApi(String rutaDB) {
        this.url = "jdbc:sqlite:" + rutaDB;
        this.config = new SQLiteConfig();
        config.setBusyTimeout(BUSY_TIMEOUT_MS);
        config.enforceForeignKeys(true);
        //Las transacciones de escritura (guardarClima, borrarClima) empiezan LEYENDO la fila anterior.
        //Con BEGIN normal (DEFERRED), al pasar de leer a escribir con otro proceso escribiendo, SQLite
        //devuelve "database is locked" AL MOMENTO, sin esperar el busy_timeout (para no bloquearse
        //entre los dos). Con BEGIN IMMEDIATE el cerrojo de escritura se pide al empezar, y ahí sí
        //se espera hasta 3 s a que el otro termine
        config.setTransactionMode(SQLiteConfig.TransactionMode.IMMEDIATE);
        //Por defecto SQLite crea el fichero si no existe: aquí no (ver comentario de la clase)
        config.resetOpenMode(SQLiteOpenMode.CREATE);
    }

    private Connection abrir() throws SQLException {
        return config.createConnection(url);
    }

    /**
     * ¿Se puede abrir la BD y tiene ya las tablas de la R2? (solo para el aviso al arrancar)
     */
    public boolean disponible() {
        try (Connection con = abrir();
             PreparedStatement ps = con.prepareStatement("SELECT COUNT(*) FROM estado_ws");
             ResultSet rs = ps.executeQuery()) {
            return rs.next();
        } catch (SQLException e) {
            return false;
        }
    }

    // ------------------------------------------------------------------ lecturas

    /**
     * Estaciones registradas, con su estado (la foto de la Central), su token (solo si está vigente
     * y cuándo caduca) y su clima.
     * @param id una estación concreta, o null para todas
     */
    public JSONArray estaciones(String id) throws SQLException {
        String sql = "SELECT e.id, e.ubicacion, e.registrada, e.fuera_servicio, e.token_expira, e.revocada, "
                   + "       s.estado, s.causas_fs, s.caudal, s.volumen, s.operario, s.ip, s.error, s.actualizado, "
                   + "       c.ciudad, c.temperatura, c.condicion, c.alerta, c.motivo, "
                   + "       c.error AS clima_error, c.actualizado AS clima_actualizado "
                   + "FROM estacion e "
                   + "LEFT JOIN estado_ws s ON s.id_ws = e.id "
                   + "LEFT JOIN clima c ON c.id_ws = e.id "
                   + "WHERE e.registrada = 1" + (id != null ? " AND e.id = ?" : "") + " ORDER BY e.id";
        JSONArray lista = new JSONArray();
        Instant ahora = Instant.now();
        try (Connection con = abrir(); PreparedStatement ps = con.prepareStatement(sql)) {
            if (id != null) {
                ps.setString(1, id);
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    lista.put(estacionDe(rs, ahora));
                }
            }
        }
        return lista;
    }

    private static JSONObject estacionDe(ResultSet rs, Instant ahora) throws SQLException {
        JSONObject e = new JSONObject();
        e.put("id", rs.getString("id"));
        e.put("ubicacion", rs.getString("ubicacion"));
        e.put("registrada", rs.getInt("registrada") == 1);
        e.put("revocada", rs.getInt("revocada") == 1);

        String estado = rs.getString("estado");
        JSONArray causas = new JSONArray();
        if (estado != null) {
            //La foto de la Central (bloque 8)
            String causasFs = rs.getString("causas_fs");
            if (causasFs != null && !causasFs.isBlank()) {
                for (String causa : causasFs.split(",")) {
                    causas.put(causa);
                }
            }
        } else {
            //Todavía no hay foto (alta de hace menos de 2 s, o la Central no ha arrancado nunca
            //con esta BD): DESCONECTADA, con las causas que sí están guardadas en estacion
            estado = "DESCONECTADA";
            if (rs.getInt("fuera_servicio") == 1) {
                causas.put("MANUAL");
            }
            if (rs.getInt("revocada") == 1) {
                causas.put("REVOCADA");
            }
        }
        e.put("estado", estado);
        e.put("causasFS", causas);
        e.put("caudal", numero(rs, "caudal", 0.0));
        e.put("volumen", numero(rs, "volumen", 0.0));
        e.put("operario", valor(rs.getString("operario")));
        e.put("ip", valor(rs.getString("ip")));
        e.put("error", valor(rs.getString("error")));
        e.put("estadoActualizado", valor(rs.getString("actualizado")));

        //Del token solo se dice si vale y hasta cuándo: el hash no sale nunca de la BD
        String expira = rs.getString("token_expira");
        JSONObject token = new JSONObject();
        token.put("estado", expira == null ? "SIN_TOKEN" : caducado(expira, ahora) ? "CADUCADO" : "VIGENTE");
        token.put("expira", valor(expira));
        e.put("token", token);

        if (rs.getString("ciudad") != null) {
            JSONObject clima = new JSONObject();
            clima.put("ciudad", rs.getString("ciudad"));
            clima.put("temperatura", numero(rs, "temperatura", null));
            clima.put("condicion", valor(rs.getString("condicion")));
            clima.put("alerta", rs.getInt("alerta") == 1);
            clima.put("motivo", valor(rs.getString("motivo")));
            clima.put("error", valor(rs.getString("clima_error")));
            clima.put("actualizado", valor(rs.getString("clima_actualizado")));
            e.put("clima", clima);
        } else {
            e.put("clima", JSONObject.NULL);
        }
        return e;
    }

    /**
     * Riegos, los más recientes primero.
     * @param enCurso solo los que no han terminado (fin IS NULL)
     */
    public JSONArray riegos(boolean enCurso, int limite) throws SQLException {
        String sql = "SELECT id, id_ws, solicitante, inicio, fin, duracion_s, volumen, motivo FROM riego "
                   + (enCurso ? "WHERE fin IS NULL " : "") + "ORDER BY id DESC LIMIT ?";
        JSONArray lista = new JSONArray();
        try (Connection con = abrir(); PreparedStatement ps = con.prepareStatement(sql)) {
            ps.setInt(1, limite);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    JSONObject r = new JSONObject();
                    r.put("id", rs.getLong("id"));
                    r.put("idWS", rs.getString("id_ws"));
                    r.put("solicitante", rs.getString("solicitante"));
                    r.put("inicio", rs.getString("inicio"));
                    r.put("fin", valor(rs.getString("fin")));
                    r.put("enCurso", rs.getString("fin") == null);
                    r.put("duracionS", rs.getObject("duracion_s") != null ? rs.getInt("duracion_s") : JSONObject.NULL);
                    r.put("volumen", numero(rs, "volumen", null));
                    r.put("motivo", valor(rs.getString("motivo")));
                    lista.put(r);
                }
            }
        }
        return lista;
    }

    public JSONArray operarios() throws SQLException {
        JSONArray lista = new JSONArray();
        try (Connection con = abrir();
             PreparedStatement ps = con.prepareStatement("SELECT id, nombre FROM operario ORDER BY id");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                lista.put(new JSONObject().put("id", rs.getString("id")).put("nombre", valor(rs.getString("nombre"))));
            }
        }
        return lista;
    }

    public JSONArray clima() throws SQLException {
        JSONArray lista = new JSONArray();
        try (Connection con = abrir();
             PreparedStatement ps = con.prepareStatement(
                     "SELECT id_ws, ciudad, temperatura, condicion, alerta, motivo, error, actualizado FROM clima ORDER BY id_ws");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                JSONObject c = new JSONObject();
                c.put("idWS", rs.getString("id_ws"));
                c.put("ciudad", rs.getString("ciudad"));
                c.put("temperatura", numero(rs, "temperatura", null));
                c.put("condicion", valor(rs.getString("condicion")));
                c.put("alerta", rs.getInt("alerta") == 1);
                c.put("motivo", valor(rs.getString("motivo")));
                c.put("error", valor(rs.getString("error")));
                c.put("actualizado", rs.getString("actualizado"));
                lista.put(c);
            }
        }
        return lista;
    }

    /**
     * Últimos eventos de auditoría, los más recientes primero.
     * @param actor solo los de este actor (WS-03, FO-02, CENTRAL...), o null para todos
     */
    public JSONArray auditoria(int limite, String actor) throws SQLException {
        String sql = "SELECT id, fecha, actor, ip, accion, resultado, descripcion FROM auditoria "
                   + (actor != null ? "WHERE actor = ? " : "") + "ORDER BY id DESC LIMIT ?";
        JSONArray lista = new JSONArray();
        try (Connection con = abrir(); PreparedStatement ps = con.prepareStatement(sql)) {
            int i = 1;
            if (actor != null) {
                ps.setString(i++, actor);
            }
            ps.setInt(i, limite);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    JSONObject a = new JSONObject();
                    a.put("id", rs.getLong("id"));
                    a.put("fecha", rs.getString("fecha"));
                    a.put("actor", rs.getString("actor"));
                    a.put("ip", valor(rs.getString("ip")));
                    a.put("accion", rs.getString("accion"));
                    a.put("resultado", rs.getString("resultado"));
                    a.put("descripcion", valor(rs.getString("descripcion")));
                    lista.put(a);
                }
            }
        }
        return lista;
    }

    /**
     * Quién está vivo, a partir de los latidos de la tabla componente.
     *  - central.vivo: latido de hace menos de 5 s.
     *  - kafka.ok: lo que comprobó la Central. Si la Central no está viva nadie lo está
     *    comprobando, así que es null ("no se sabe"), no false.
     *  - wmw.vivo: último PUT/DELETE de hace menos de 15 s.
     *  - openweather.ok: lo que dijo WM_W en su último PUT (null si WM_W no está vivo).
     */
    public JSONObject sistema() throws SQLException {
        Map<String, String[]> filas = new HashMap<>();
        try (Connection con = abrir();
             PreparedStatement ps = con.prepareStatement("SELECT nombre, ok, ultimo_latido, detalle FROM componente");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                filas.put(rs.getString("nombre"),
                        new String[]{rs.getInt("ok") == 1 ? "1" : "0", rs.getString("ultimo_latido"), rs.getString("detalle")});
            }
        }
        Instant ahora = Instant.now();
        boolean centralViva = vivo(filas.get("CENTRAL"), CENTRAL_VIVA, ahora);
        boolean wmwVivo = vivo(filas.get("WM_W"), WMW_VIVO, ahora);

        JSONObject s = new JSONObject();
        s.put("ahora", OffsetDateTime.now().format(FORMATO_FECHA));
        s.put("central", componente(filas.get("CENTRAL"), "vivo", centralViva));
        s.put("kafka", componente(filas.get("KAFKA"), "ok", centralViva ? ok(filas.get("KAFKA")) : null));
        s.put("wmw", componente(filas.get("WM_W"), "vivo", wmwVivo));
        s.put("openweather", componente(filas.get("OPENWEATHER"), "ok", wmwVivo ? ok(filas.get("OPENWEATHER")) : null));
        return s;
    }

    private static JSONObject componente(String[] fila, String campo, Boolean valor) {
        JSONObject c = new JSONObject();
        c.put(campo, valor != null ? valor : JSONObject.NULL);
        c.put("ultimoLatido", fila != null ? valor(fila[1]) : JSONObject.NULL);
        c.put("detalle", fila != null ? valor(fila[2]) : JSONObject.NULL);
        return c;
    }

    private static Boolean ok(String[] fila) {
        return fila != null ? "1".equals(fila[0]) : null;
    }

    private static boolean vivo(String[] fila, Duration margen, Instant ahora) {
        if (fila == null || fila[1] == null) {
            return false;
        }
        try {
            Instant latido = OffsetDateTime.parse(fila[1]).toInstant();
            return Duration.between(latido, ahora).compareTo(margen) < 0;
        } catch (DateTimeParseException e) {
            return false;
        }
    }

    // ------------------------------------------------------------------ escrituras (WM_W)

    /**
     * Guarda el clima de una WS (PUT /api/clima/{id}), todo en una transacción:
     *  1. Lee la fila anterior (para D14 y para saber si la alerta cambia).
     *  2. Si llega error: se CONSERVAN la alerta, el motivo y los últimos datos conocidos (D14:
     *     si no se sabe si hiela, no se riega; y si no había alerta, se sigue regando). Si no hay
     *     error: se guarda lo que llega.
     *  3. Latidos: WM_W (está vivo: acaba de llamar) y OPENWEATHER (responde salvo que el error sea
     *     OPENWEATHER_NO_DISPONIBLE; "ciudad no encontrada" significa que sí respondió).
     *  4. Si la alerta ha cambiado, se audita ALERTA_CLIMA o CANCELACION_ALERTA (solo entonces:
     *     WM_W llama cada 4 s y no se quiere un evento cada 4 s).
     */
    public ResultadoClima guardarClima(String idWs, DatosClima d, String ipCliente) throws SQLException {
        String ahora = OffsetDateTime.now().format(FORMATO_FECHA);
        try (Connection con = abrir()) {
            con.setAutoCommit(false);
            try {
                //1) Lo que había
                boolean habia = false, alertaAntes = false;
                String motivoAntes = null, condicionAntes = null;
                Double temperaturaAntes = null;
                try (PreparedStatement ps = con.prepareStatement(
                        "SELECT alerta, motivo, temperatura, condicion FROM clima WHERE id_ws = ?")) {
                    ps.setString(1, idWs);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) {
                            habia = true;
                            alertaAntes = rs.getInt("alerta") == 1;
                            motivoAntes = rs.getString("motivo");
                            temperaturaAntes = rs.getObject("temperatura") != null ? rs.getDouble("temperatura") : null;
                            condicionAntes = rs.getString("condicion");
                        }
                    }
                }

                //2) Lo que queda
                boolean conError = d.error() != null;
                boolean alerta = conError ? alertaAntes : d.alerta();
                String motivo = conError ? motivoAntes : (alerta ? d.motivo() : null);
                Double temperatura = conError && d.temperatura() == null ? temperaturaAntes : d.temperatura();
                String condicion = conError && d.condicion() == null ? condicionAntes : d.condicion();
                try (PreparedStatement ps = con.prepareStatement(
                        "INSERT INTO clima (id_ws, ciudad, temperatura, condicion, alerta, motivo, error, actualizado) "
                      + "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
                      + "ON CONFLICT(id_ws) DO UPDATE SET ciudad = excluded.ciudad, temperatura = excluded.temperatura, "
                      + "condicion = excluded.condicion, alerta = excluded.alerta, motivo = excluded.motivo, "
                      + "error = excluded.error, actualizado = excluded.actualizado")) {
                    ps.setString(1, idWs);
                    ps.setString(2, d.ciudad());
                    ps.setObject(3, temperatura);
                    ps.setString(4, condicion);
                    ps.setInt(5, alerta ? 1 : 0);
                    ps.setString(6, motivo);
                    ps.setString(7, d.error());
                    ps.setString(8, ahora);
                    ps.executeUpdate();
                }

                //3) Latidos
                latido(con, "WM_W", true, ahora, "último PUT: " + idWs + " (" + d.ciudad() + ")");
                boolean owOk = !"OPENWEATHER_NO_DISPONIBLE".equals(d.error());
                latido(con, "OPENWEATHER", owOk, ahora,
                        owOk ? ("CIUDAD_NO_ENCONTRADA".equals(d.error()) ? "responde (ciudad " + d.ciudad() + " no encontrada)" : "responde")
                             : "no disponible según WM_W");

                //4) Auditoría, solo si cambia la alerta (una fila nueva sin alerta no es un cambio)
                boolean cambio = alerta != alertaAntes;
                if (cambio) {
                    String datos = d.ciudad() + (temperatura != null ? String.format(java.util.Locale.ROOT, ", %.1f °C", temperatura) : "")
                            + (condicion != null ? ", " + condicion : "");
                    auditar(con, ahora, "WM_W", ipCliente, alerta ? "ALERTA_CLIMA" : "CANCELACION_ALERTA", "INFO",
                            alerta ? "Alerta " + motivo + " en " + idWs + " (" + datos + ")"
                                   : "Fin de la alerta " + (motivoAntes != null ? motivoAntes + " " : "") + "en " + idWs + " (" + datos + ")");
                }
                con.commit();
                return new ResultadoClima(alerta, motivo, conError && habia, cambio);
            } catch (SQLException e) {
                con.rollback();
                throw e;
            }
        }
    }

    /**
     * La WS ya no está en el fichero de ciudades de WM_W (DELETE /api/clima/{id}): se borra su fila.
     * Sin fila no hay alerta, así que si la tenía se audita su fin (la Central la quitará).
     * @return false si no había fila (404)
     */
    public boolean borrarClima(String idWs, String ipCliente) throws SQLException {
        String ahora = OffsetDateTime.now().format(FORMATO_FECHA);
        try (Connection con = abrir()) {
            con.setAutoCommit(false);
            try {
                Boolean alertaAntes = null;
                String ciudad = null;
                try (PreparedStatement ps = con.prepareStatement("SELECT alerta, ciudad FROM clima WHERE id_ws = ?")) {
                    ps.setString(1, idWs);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) {
                            alertaAntes = rs.getInt("alerta") == 1;
                            ciudad = rs.getString("ciudad");
                        }
                    }
                }
                //WM_W sigue vivo aunque la fila no exista
                latido(con, "WM_W", true, ahora, "último DELETE: " + idWs);
                if (alertaAntes == null) {
                    con.commit();
                    return false;
                }
                try (PreparedStatement ps = con.prepareStatement("DELETE FROM clima WHERE id_ws = ?")) {
                    ps.setString(1, idWs);
                    ps.executeUpdate();
                }
                if (alertaAntes) {
                    auditar(con, ahora, "WM_W", ipCliente, "CANCELACION_ALERTA", "INFO",
                            "Fin de la alerta en " + idWs + ": ya no se vigila su clima (" + ciudad + ")");
                }
                con.commit();
                return true;
            } catch (SQLException e) {
                con.rollback();
                throw e;
            }
        }
    }

    /**
     * Un evento de auditoría suelto (p. ej. una escritura rechazada por no traer la clave).
     * Nunca lanza: si la BD no responde, se queda en el log y la petición sigue su curso.
     */
    public void auditar(String actor, String ip, String accion, String resultado, String descripcion) {
        try (Connection con = abrir()) {
            auditar(con, OffsetDateTime.now().format(FORMATO_FECHA), actor, ip, accion, resultado, descripcion);
        } catch (SQLException e) {
            System.err.println("[API] No se ha podido guardar en la auditoría: " + e.getMessage());
        }
    }

    // ------------------------------------------------------------------ auxiliares

    private static void auditar(Connection con, String fecha, String actor, String ip, String accion,
                                String resultado, String descripcion) throws SQLException {
        String actorLimpio = actor != null && ACTOR_VALIDO.matcher(actor).matches() ? actor : "DESCONOCIDO";
        String ipLimpia = ip != null && IP_VALIDA.matcher(ip).matches() ? ip : null;
        //Sin caracteres de control (nadie puede meter líneas falsas) y con un tamaño máximo
        String texto = descripcion == null ? null : descripcion.replaceAll("\\p{Cntrl}", " ");
        if (texto != null && texto.length() > MAX_DESCRIPCION) {
            texto = texto.substring(0, MAX_DESCRIPCION);
        }
        try (PreparedStatement ps = con.prepareStatement(
                "INSERT INTO auditoria (fecha, actor, ip, accion, resultado, descripcion) VALUES (?, ?, ?, ?, ?, ?)")) {
            ps.setString(1, fecha);
            ps.setString(2, actorLimpio);
            ps.setString(3, ipLimpia);
            ps.setString(4, accion);
            ps.setString(5, resultado);
            ps.setString(6, texto);
            ps.executeUpdate();
        }
        System.out.println("[AUDITORIA] " + fecha + " | " + actorLimpio + " | " + (ipLimpia != null ? ipLimpia : "-")
                + " | " + accion + " | " + resultado + " | " + texto);
    }

    private static void latido(Connection con, String nombre, boolean ok, String fecha, String detalle) throws SQLException {
        try (PreparedStatement ps = con.prepareStatement(
                "INSERT INTO componente (nombre, ok, ultimo_latido, detalle) VALUES (?, ?, ?, ?) "
              + "ON CONFLICT(nombre) DO UPDATE SET ok = excluded.ok, ultimo_latido = excluded.ultimo_latido, detalle = excluded.detalle")) {
            ps.setString(1, nombre);
            ps.setInt(2, ok ? 1 : 0);
            ps.setString(3, fecha);
            ps.setString(4, detalle);
            ps.executeUpdate();
        }
    }

    /**
     * Mismo criterio que el Autenticador de la Central: una fecha que no se entiende cuenta como caducada.
     */
    private static boolean caducado(String expira, Instant ahora) {
        try {
            return !OffsetDateTime.parse(expira).toInstant().isAfter(ahora);
        } catch (DateTimeParseException e) {
            return true;
        }
    }

    //org.json BORRA la clave si se le pasa null: para que el campo salga como null hay que usar JSONObject.NULL
    private static Object valor(Object o) {
        return o != null ? o : JSONObject.NULL;
    }

    private static Object numero(ResultSet rs, String columna, Double siNulo) throws SQLException {
        if (rs.getObject(columna) == null) {
            return siNulo != null ? siNulo : JSONObject.NULL;
        }
        return rs.getDouble(columna);
    }
}
