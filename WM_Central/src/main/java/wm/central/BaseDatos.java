package wm.central;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Acceso a la base de datos SQLite de la Central. Todo el SQL del proyecto vive aquí.
 *
 * SQLite no es un servidor: es un archivo (rutaDB) que esta clase lee y escribe con JDBC.
 * Si el archivo no existe, SQLite lo crea al conectar.
 *
 * Concurrencia: SQLite solo admite un escritor a la vez y la Central tiene varios hilos
 * (un manejador por Monitor, más adelante Kafka y el menú). Por eso hay UNA conexión
 * compartida y todos los métodos son synchronized: las operaciones van de una en una.
 * Desde la R2 el archivo también lo usan el Registry y API_Central (otros procesos): para eso
 * están WAL y busy_timeout (ver configurarConexion).
 *
 * Seguridad: siempre PreparedStatement con '?'. Datos como la ubicación llegan por la red;
 * concatenarlos en el SQL permitiría inyección SQL.
 */
public class BaseDatos {

    /**
     * Datos de una estación tal y como están guardados en la BD.
     */
    public record DatosEstacion(String id, String ubicacion, boolean fueraServicio, String claveAes, boolean revocada) {
        //Sin la clave: un record la imprimiría si alguien lo escribe en el log
        @Override
        public String toString() {
            return "DatosEstacion[id=" + id + ", ubicacion=" + ubicacion + ", fueraServicio=" + fueraServicio
                 + ", conClave=" + (claveAes != null) + ", revocada=" + revocada + "]";
        }
    }

    /**
     * Credenciales de una estación (las usa el AUTH de la Central).
     * toString() está sobrescrito para que, si alguien imprime un objeto de estos en el log,
     * no aparezcan ni el hash del token ni la clave AES (un record los mostraría todos).
     */
    public record Credenciales(String id, String ubicacion, boolean fueraServicio, boolean registrada,
                               String tokenHash, String tokenExpira, String claveAes, boolean revocada) {
        @Override
        public String toString() {
            return "Credenciales[id=" + id + ", registrada=" + registrada + ", tokenExpira=" + tokenExpira
                 + ", conClave=" + (claveAes != null) + ", revocada=" + revocada + "]";
        }
    }

    /**
     * Una fila de estado_ws: la foto de una estación que lee API_Central (bloque 8).
     * @param causasFs "MANUAL,REVOCADA" o null si no tiene ninguna
     * @param error    problema de comunicación por Kafka (MENSAJES_NO_COMPRENSIBLES) o null
     */
    public record FilaEstado(String idWs, String estado, String causasFs, double caudal, double volumen,
                             String operario, String ip, String error) { }

    /**
     * Una fila de componente: el latido de una pieza del sistema (CENTRAL, KAFKA...).
     * @param ultimoLatido ISO-8601 con zona, como la auditoría
     */
    public record Latido(String nombre, boolean ok, String ultimoLatido, String detalle) { }

    /**
     * El clima de una WS tal y como lo ha guardado API_Central (lo envía WM_W). Lo lee la Central
     * cada segundo para poner o quitar la causa CLIMA (bloque 10).
     * @param error OPENWEATHER_NO_DISPONIBLE / CIUDAD_NO_ENCONTRADA si el último dato no es nuevo, o null
     */
    public record FilaClima(String idWs, String ciudad, Double temperatura, String condicion,
                            boolean alerta, String motivo, String error) { }

    /**
     * Un latido leído de componente (los de WM_W y OPENWEATHER los escribe API_Central).
     */
    public record LatidoLeido(boolean ok, String ultimoLatido, String detalle) { }

    /**
     * Una columna que hay que añadir a una tabla que ya existía.
     */
    private record Columna(String nombre, String definicion) { }

    //Columnas que la R2 añade a estacion (diseño §3). NOT NULL solo con DEFAULT: SQLite exige un
    //valor por defecto para poder rellenar las filas que ya existían
    private static final List<Columna> COLUMNAS_R2_ESTACION = List.of(
            new Columna("registrada",   "INTEGER NOT NULL DEFAULT 0"),   //1 = dada de alta en el Registry
            new Columna("fecha_alta",   "TEXT"),                         //ISO-8601
            new Columna("token_hash",   "TEXT"),                         //SHA-256 del token, en hex
            new Columna("token_expira", "TEXT"),                         //ISO-8601 con zona
            new Columna("clave_aes",    "TEXT"),                         //Base64; NULL = sin clave
            new Columna("revocada",     "INTEGER NOT NULL DEFAULT 0"));  //1 = espera REAUTH

    //Si otro proceso (Registry, API_Central) está escribiendo, se espera hasta 3 s antes de fallar
    private static final int BUSY_TIMEOUT_MS = 3000;

    private final String url;
    private Connection con;

    /**
     * @param rutaDB ruta del archivo .db (p. ej. "central.db" en local, "/data/central.db" en Docker)
     */
    public BaseDatos(String rutaDB) {
        this.url = "jdbc:sqlite:" + rutaDB;
    }

    /**
     * Abre la conexión, la configura para compartir la BD con otros procesos, crea o migra el
     * esquema y, si la BD está recién creada (sin operarios), la rellena con datos_iniciales.sql.
     *
     * Sirve igual para una BD nueva que para la de la R1 que ya está en AWS: las tablas se crean
     * solo si no existen y las columnas nuevas solo se añaden si faltan. Se puede ejecutar en
     * cada arranque sin romper nada.
     * @throws SQLException si no se puede abrir o preparar la BD (la Central no puede arrancar sin ella)
     */
    public synchronized void inicializar() throws SQLException {
        con = DriverManager.getConnection(url);
        try (Statement st = con.createStatement()) {
            configurarConexion(st);

            //Todo el esquema en una transacción: si algo falla a mitad, no queda una BD a medio migrar
            con.setAutoCommit(false);
            try {
                crearTablasR1(st);
                migrarEstacion(st);
                crearTablasR2(st);
                con.commit();
            } catch (SQLException e) {
                con.rollback();
                throw e;
            } finally {
                con.setAutoCommit(true);
            }

            //Las estaciones ya no vienen en el script (las da de alta el Registry), así que una BD
            //"nueva" es la que no tiene operarios
            try (ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM operario")) {
                if (rs.next() && rs.getInt(1) == 0) {
                    System.out.println("[BD] Base de datos nueva: cargando datos_iniciales.sql");
                    ejecutarScript("/datos_iniciales.sql");
                }
            }
        }
        System.out.println("[BD] Base de datos lista (" + url + ")");
    }

    /**
     * Opciones de la conexión. Se aplican en cada arranque (salvo WAL, que queda guardado en el archivo).
     *
     * La BD la comparten tres procesos (Central, Registry y API_Central) en el mismo servidor:
     *  - WAL (Write-Ahead Logging): los cambios se escriben primero en central.db-wal y se pasan
     *    al archivo principal más tarde. Así un proceso puede leer mientras otro escribe; en el
     *    modo por defecto, una escritura bloquearía también las lecturas de los demás.
     *  - busy_timeout: si otro proceso está escribiendo justo en ese momento, SQLite reintenta
     *    durante 3 s en vez de fallar al instante con "database is locked".
     */
    private void configurarConexion(Statement st) throws SQLException {
        //En SQLite las claves foráneas (REFERENCES) solo se comprueban si se activan
        st.execute("PRAGMA foreign_keys = ON");
        st.execute("PRAGMA busy_timeout = " + BUSY_TIMEOUT_MS);
        //Este PRAGMA devuelve el modo que ha quedado: lo comprobamos en vez de suponerlo
        try (ResultSet rs = st.executeQuery("PRAGMA journal_mode = WAL")) {
            String modo = rs.next() ? rs.getString(1) : "?";
            if (!"wal".equalsIgnoreCase(modo)) {
                System.err.println("[BD] ATENCIÓN: no se ha podido activar WAL (modo actual: " + modo + ")");
            }
        }
    }

    /**
     * Tablas de la R1: estacion (solo con sus columnas originales), operario y riego.
     */
    private void crearTablasR1(Statement st) throws SQLException {
        st.executeUpdate(
            "CREATE TABLE IF NOT EXISTS estacion ("
          + "  id             TEXT PRIMARY KEY,"
          + "  ubicacion      TEXT NOT NULL,"
          + "  fuera_servicio INTEGER NOT NULL DEFAULT 0"   //1 = bloqueada por la Central
          + ")");
        st.executeUpdate(
            "CREATE TABLE IF NOT EXISTS operario ("
          + "  id     TEXT PRIMARY KEY,"
          + "  nombre TEXT"
          + ")");
        st.executeUpdate(
            "CREATE TABLE IF NOT EXISTS riego ("
          + "  id          INTEGER PRIMARY KEY AUTOINCREMENT,"
          + "  id_ws       TEXT NOT NULL REFERENCES estacion(id),"
          + "  solicitante TEXT NOT NULL,"   //FO-12, MANUAL o CENTRAL
          + "  inicio      TEXT NOT NULL,"   //ISO-8601, como en el protocolo
          + "  fin         TEXT,"            //NULL mientras el riego está en curso
          + "  duracion_s  INTEGER,"
          + "  volumen     REAL,"
          + "  motivo      TEXT"             //TIEMPO, MANUAL, FUGA, BLOQUEO, CENTRAL
          + ")");
    }

    /**
     * Añade a estacion las columnas de la R2 que le falten.
     *
     * CREATE TABLE IF NOT EXISTS no sirve para esto: si la tabla ya existe (la BD de la R1 en AWS)
     * no hace nada y las columnas nuevas no aparecerían. Por eso se mira qué columnas tiene
     * (PRAGMA table_info) y se hace ALTER TABLE ... ADD COLUMN solo con las que faltan.
     * Las estaciones de la R1 quedan con registrada = 0: para autenticarse tendrán que darse de
     * alta en el Registry.
     */
    private void migrarEstacion(Statement st) throws SQLException {
        Set<String> existentes = new HashSet<>();
        try (ResultSet rs = st.executeQuery("PRAGMA table_info(estacion)")) {
            while (rs.next()) {
                existentes.add(rs.getString("name"));
            }
        }
        for (Columna columna : COLUMNAS_R2_ESTACION) {
            if (!existentes.contains(columna.nombre())) {
                //Los nombres y tipos son constantes de esta clase, no datos de la red: concatenarlos
                //es seguro (en DDL no se pueden usar parámetros '?')
                st.executeUpdate("ALTER TABLE estacion ADD COLUMN " + columna.nombre() + " " + columna.definicion());
                System.out.println("[BD] Migración: añadida la columna estacion." + columna.nombre());
            }
        }
    }

    /**
     * Tablas nuevas de la R2 (diseño §3). Aquí solo se crean: quién escribe cada una se
     * programa en su bloque (estado_ws y componente: Central; clima: API_Central; auditoria: todos).
     */
    private void crearTablasR2(Statement st) throws SQLException {
        //Foto del estado de cada WS para API_Central (la Central la actualiza en cada cambio)
        st.executeUpdate(
            "CREATE TABLE IF NOT EXISTS estado_ws ("
          + "  id_ws       TEXT PRIMARY KEY,"
          + "  estado      TEXT NOT NULL,"   //DISPONIBLE, REGANDO, FUGA, FUERA_SERVICIO, DESCONECTADA
          + "  causas_fs   TEXT,"            //"MANUAL,CLIMA,REVOCADA" (las que haya)
          + "  caudal      REAL,"
          + "  volumen     REAL,"
          + "  operario    TEXT,"
          + "  ip          TEXT,"            //IP del Monitor
          + "  error       TEXT,"            //p. ej. MENSAJES_NO_COMPRENSIBLES, o NULL
          + "  actualizado TEXT NOT NULL"
          + ")");
        //Último clima de cada WS, tal y como lo envía WM_W a API_Central
        st.executeUpdate(
            "CREATE TABLE IF NOT EXISTS clima ("
          + "  id_ws       TEXT PRIMARY KEY,"
          + "  ciudad      TEXT NOT NULL,"
          + "  temperatura REAL,"            //°C
          + "  condicion   TEXT,"            //Rain, Clear... (weather[0].main de OpenWeather)
          + "  alerta      INTEGER NOT NULL DEFAULT 0,"   //1 = helada o lluvia
          + "  motivo      TEXT,"            //HELADA, LLUVIA o NULL
          + "  error       TEXT,"            //OPENWEATHER_NO_DISPONIBLE, CIUDAD_NO_ENCONTRADA o NULL
          + "  actualizado TEXT NOT NULL"
          + ")");
        //Latidos de cada componente: si el último es antiguo, el componente se da por caído
        st.executeUpdate(
            "CREATE TABLE IF NOT EXISTS componente ("
          + "  nombre        TEXT PRIMARY KEY,"   //CENTRAL, KAFKA, WM_W, OPENWEATHER
          + "  ok            INTEGER NOT NULL,"
          + "  ultimo_latido TEXT NOT NULL,"
          + "  detalle       TEXT"
          + ")");
        //Registro de auditoría: solo se hacen INSERT, nunca UPDATE ni DELETE
        st.executeUpdate(
            "CREATE TABLE IF NOT EXISTS auditoria ("
          + "  id          INTEGER PRIMARY KEY AUTOINCREMENT,"
          + "  fecha       TEXT NOT NULL,"   //ISO-8601 con zona: 2026-12-12T10:31:07+01:00
          + "  actor       TEXT NOT NULL,"   //WS-03, FO-02, CENTRAL, REGISTRY, WM_W
          + "  ip          TEXT,"
          + "  accion      TEXT NOT NULL,"   //ALTA, AUTH, REVOCACION... (diseño §3)
          + "  resultado   TEXT NOT NULL,"   //OK, KO, INFO, ERROR
          + "  descripcion TEXT"             //nunca tokens, claves ni contraseñas
          + ")");
    }

    /**
     * Ejecuta un script SQL que va dentro del jar (carpeta resources).
     * Todo el script va en una transacción: o se aplica entero o no se aplica nada.
     */
    private void ejecutarScript(String recurso) throws SQLException {
        String sql;
        try (InputStream in = BaseDatos.class.getResourceAsStream(recurso)) {
            if (in == null) {
                throw new SQLException("No se encuentra el script " + recurso + " dentro del jar");
            }
            //Quitamos las líneas de comentario (--) y nos quedamos con el resto
            sql = new String(in.readAllBytes(), StandardCharsets.UTF_8).lines()
                    .filter(linea -> !linea.trim().startsWith("--"))
                    .collect(Collectors.joining("\n"));
        } catch (IOException e) {
            throw new SQLException("No se puede leer " + recurso + ": " + e.getMessage(), e);
        }

        con.setAutoCommit(false);
        try (Statement st = con.createStatement()) {
            for (String sentencia : sql.split(";")) {
                if (!sentencia.isBlank()) {
                    st.executeUpdate(sentencia);
                }
            }
            con.commit();
        } catch (SQLException e) {
            con.rollback();
            throw e;
        } finally {
            con.setAutoCommit(true);
        }
    }

    /**
     * Las estaciones dadas de alta en el Registry (registrada = 1). La Central las lee al arrancar
     * y cada pocos segundos, porque el Registry da altas y bajas mientras la Central está en marcha.
     * Las de la R1 sin registrar y las dadas de baja no aparecen.
     */
    public synchronized List<DatosEstacion> cargarEstacionesRegistradas() throws SQLException {
        List<DatosEstacion> lista = new ArrayList<>();
        try (PreparedStatement ps = con.prepareStatement(
                "SELECT id, ubicacion, fuera_servicio, clave_aes, revocada FROM estacion WHERE registrada = 1 ORDER BY id");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                lista.add(new DatosEstacion(rs.getString("id"), rs.getString("ubicacion"),
                        rs.getInt("fuera_servicio") == 1, rs.getString("clave_aes"), rs.getInt("revocada") == 1));
            }
        }
        return lista;
    }

    /**
     * Lo que la Central necesita para autenticar una WS: si está registrada, el hash y la
     * caducidad de su token (los escribe el Registry) y su clave AES y si está revocada (los
     * escribe la Central).
     * @return las credenciales, o null si no hay ninguna fila con ese id
     * @throws SQLException si falla la BD: quien llama no debe confundirlo con "no registrada"
     */
    public synchronized Credenciales leerCredenciales(String id) throws SQLException {
        try (PreparedStatement ps = con.prepareStatement(
                "SELECT id, ubicacion, fuera_servicio, registrada, token_hash, token_expira, clave_aes, revocada "
              + "FROM estacion WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new Credenciales(rs.getString("id"), rs.getString("ubicacion"),
                        rs.getInt("fuera_servicio") == 1, rs.getInt("registrada") == 1, rs.getString("token_hash"),
                        rs.getString("token_expira"), rs.getString("clave_aes"),
                        rs.getInt("revocada") == 1);
            }
        }
    }

    /**
     * Guarda la clave AES que la Central acaba de generar para una WS (primer AUTH o REAUTH).
     * Se guarda en la BD (D12) para que, si la Central se reinicia a mitad de un riego, pueda
     * seguir descifrando los mensajes de esa WS sin pedirle que se autentique otra vez.
     * Una clave nueva también quita la marca de revocada: es justo lo que hace el REAUTH.
     *
     * La condición registrada = 1 evita guardar una clave si el Registry ha dado de baja la WS
     * entre la comprobación del token y este momento.
     * @return true si se ha guardado. Si es false, NO hay que dar AUTH_OK: tras un reinicio la
     *         Central no tendría la clave para descifrar
     */
    public synchronized boolean guardarClaveAes(String id, String claveB64) {
        try (PreparedStatement ps = con.prepareStatement(
                "UPDATE estacion SET clave_aes = ?, revocada = 0 WHERE id = ? AND registrada = 1")) {
            ps.setString(1, claveB64);
            ps.setString(2, id);
            return ps.executeUpdate() == 1;
        } catch (SQLException e) {
            error("guardar la clave AES de " + id, e);
            return false;
        }
    }

    /**
     * Revoca las claves de una WS (D18: solo la clave AES, el token sigue valiendo): borra la
     * clave y la marca como revocada. Es un solo UPDATE, así que las dos cosas pasan a la vez:
     * no puede quedar una WS sin clave pero sin marcar, ni marcada pero con clave.
     * Mientras revocada = 1, un AUTH normal se rechaza con REVOCADA: hace falta REAUTH.
     * @return true si se ha revocado (false si no existe, no está registrada o falla la BD)
     */
    public synchronized boolean revocar(String id) {
        try (PreparedStatement ps = con.prepareStatement(
                "UPDATE estacion SET clave_aes = NULL, revocada = 1 WHERE id = ? AND registrada = 1")) {
            ps.setString(1, id);
            return ps.executeUpdate() == 1;
        } catch (SQLException e) {
            error("revocar las claves de " + id, e);
            return false;
        }
    }

    /**
     * Escribe la foto del estado de la Central para API_Central, TODO en una transacción:
     *  - estado_ws: las filas de las estaciones que han cambiado (INSERT o, si ya existía, UPDATE).
     *  - estado_ws: se borran las de estaciones que ya no existen (dadas de baja) o que quedaron de
     *    otra ejecución. Solo quedan las que la Central tiene ahora mismo.
     *  - componente: los latidos (CENTRAL, KAFKA).
     *
     * Una sola transacción = un solo bloqueo de escritura por segundo, y API_Central nunca ve una
     * foto a medias (p. ej. la estación nueva pero el latido viejo).
     *
     * @param cambiadas   filas que hay que escribir (las que no han cambiado no se tocan)
     * @param idsActuales ids de todas las estaciones que la Central tiene en memoria
     * @param latidos     filas de componente
     * @param ahora       fecha para la columna actualizado de las filas que cambian
     * @throws SQLException si falla (no se ha escrito nada: rollback). Quien llama decide qué hacer
     */
    public synchronized void guardarFoto(List<FilaEstado> cambiadas, Collection<String> idsActuales,
                                         List<Latido> latidos, String ahora) throws SQLException {
        con.setAutoCommit(false);
        try {
            //ON CONFLICT ... DO UPDATE: si la fila ya existe se actualiza (en vez de fallar por la clave primaria)
            try (PreparedStatement ps = con.prepareStatement(
                    "INSERT INTO estado_ws (id_ws, estado, causas_fs, caudal, volumen, operario, ip, error, actualizado) "
                  + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
                  + "ON CONFLICT(id_ws) DO UPDATE SET estado = excluded.estado, causas_fs = excluded.causas_fs, "
                  + "caudal = excluded.caudal, volumen = excluded.volumen, operario = excluded.operario, "
                  + "ip = excluded.ip, error = excluded.error, actualizado = excluded.actualizado")) {
                for (FilaEstado f : cambiadas) {
                    ps.setString(1, f.idWs());
                    ps.setString(2, f.estado());
                    ps.setString(3, f.causasFs());
                    ps.setDouble(4, f.caudal());
                    ps.setDouble(5, f.volumen());
                    ps.setString(6, f.operario());
                    ps.setString(7, f.ip());
                    ps.setString(8, f.error());
                    ps.setString(9, ahora);
                    ps.addBatch();
                }
                ps.executeBatch();
            }

            //Un '?' por cada id. Sin estaciones, NOT IN () no es SQL válido: se borran todas
            String sqlBorrar = idsActuales.isEmpty() ? "DELETE FROM estado_ws"
                    : "DELETE FROM estado_ws WHERE id_ws NOT IN (" + String.join(",", Collections.nCopies(idsActuales.size(), "?")) + ")";
            try (PreparedStatement ps = con.prepareStatement(sqlBorrar)) {
                int i = 1;
                for (String id : idsActuales) {
                    ps.setString(i++, id);
                }
                ps.executeUpdate();
            }

            try (PreparedStatement ps = con.prepareStatement(
                    "INSERT INTO componente (nombre, ok, ultimo_latido, detalle) VALUES (?, ?, ?, ?) "
                  + "ON CONFLICT(nombre) DO UPDATE SET ok = excluded.ok, ultimo_latido = excluded.ultimo_latido, "
                  + "detalle = excluded.detalle")) {
                for (Latido l : latidos) {
                    ps.setString(1, l.nombre());
                    ps.setInt(2, l.ok() ? 1 : 0);
                    ps.setString(3, l.ultimoLatido());
                    ps.setString(4, l.detalle());
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            con.commit();
        } catch (SQLException e) {
            con.rollback();
            throw e;
        } finally {
            con.setAutoCommit(true);
        }
    }

    /**
     * Todo el clima guardado, por id de estación. Una WS sin fila = sin alerta (WM_W no la vigila).
     */
    public synchronized Map<String, FilaClima> leerClima() throws SQLException {
        Map<String, FilaClima> clima = new HashMap<>();
        try (PreparedStatement ps = con.prepareStatement(
                "SELECT id_ws, ciudad, temperatura, condicion, alerta, motivo, error FROM clima");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                clima.put(rs.getString("id_ws"), new FilaClima(rs.getString("id_ws"), rs.getString("ciudad"),
                        rs.getObject("temperatura") != null ? rs.getDouble("temperatura") : null,
                        rs.getString("condicion"), rs.getInt("alerta") == 1, rs.getString("motivo"), rs.getString("error")));
            }
        }
        return clima;
    }

    /**
     * Los latidos de la tabla componente, por nombre (CENTRAL, KAFKA, WM_W, OPENWEATHER).
     */
    public synchronized Map<String, LatidoLeido> leerLatidos() throws SQLException {
        Map<String, LatidoLeido> latidos = new HashMap<>();
        try (PreparedStatement ps = con.prepareStatement("SELECT nombre, ok, ultimo_latido, detalle FROM componente");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                latidos.put(rs.getString("nombre"),
                        new LatidoLeido(rs.getInt("ok") == 1, rs.getString("ultimo_latido"), rs.getString("detalle")));
            }
        }
        return latidos;
    }

    /**
     * Añade un evento a la tabla auditoria. Solo se hace INSERT: la auditoría nunca se modifica
     * ni se borra (si se pudiera, alguien podría tapar lo que ha hecho).
     * Lanza la excepción en vez de tragársela: la gestiona Auditoria, que es quien decide qué
     * hacer si falla (avisar por consola y seguir).
     */
    public synchronized void insertarAuditoria(String fecha, String actor, String ip, String accion,
                                               String resultado, String descripcion) throws SQLException {
        try (PreparedStatement ps = con.prepareStatement(
                "INSERT INTO auditoria (fecha, actor, ip, accion, resultado, descripcion) VALUES (?, ?, ?, ?, ?, ?)")) {
            ps.setString(1, fecha);
            ps.setString(2, actor);
            ps.setString(3, ip);
            ps.setString(4, accion);
            ps.setString(5, resultado);
            ps.setString(6, descripcion);
            ps.executeUpdate();
        }
    }

    /**
     * ¿Está dado de alta este operario? (para validar los FO cuando llegue Kafka)
     */
    public synchronized boolean existeOperario(String id) {
        try (PreparedStatement ps = con.prepareStatement("SELECT 1 FROM operario WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException e) {
            error("comprobar el operario " + id, e);
            return false;
        }
    }

    /**
     * Guarda si una estación está bloqueada por la Central (sobrevive a reinicios).
     */
    public synchronized void guardarBloqueo(String id, boolean fueraServicio) {
        try (PreparedStatement ps = con.prepareStatement("UPDATE estacion SET fuera_servicio = ? WHERE id = ?")) {
            ps.setInt(1, fueraServicio ? 1 : 0);
            ps.setString(2, id);
            ps.executeUpdate();
        } catch (SQLException e) {
            error("guardar el bloqueo de " + id, e);
        }
    }

    /**
     * Datos de un riego que se empezó y todavía no tiene fin (sobrevive a un reinicio de la Central).
     */
    public record RiegoAbierto(long id, String solicitante, String inicio) { }

    /**
     * Registra el comienzo de un riego (cuando la WS confirma con INICIO).
     * Se guarda ya al empezar (con fin = NULL): si la Central se cae a mitad, el riego no se pierde.
     * @return id del riego en la BD, o -1 si no se ha podido guardar
     */
    public synchronized long iniciarRiego(String idWS, String solicitante, String inicio) {
        try (PreparedStatement ps = con.prepareStatement(
                "INSERT INTO riego (id_ws, solicitante, inicio) VALUES (?, ?, ?)", Statement.RETURN_GENERATED_KEYS)) {
            ps.setString(1, idWS);
            ps.setString(2, solicitante);
            ps.setString(3, inicio);
            ps.executeUpdate();
            try (ResultSet rs = ps.getGeneratedKeys()) {
                return rs.next() ? rs.getLong(1) : -1;
            }
        } catch (SQLException e) {
            error("guardar el inicio del riego de " + idWS, e);
            return -1;
        }
    }

    /**
     * Cierra un riego con su resultado final (cuando llega FIN, o la Central lo da por terminado).
     */
    public synchronized void finalizarRiego(long id, String fin, int duracionS, double volumen, String motivo) {
        try (PreparedStatement ps = con.prepareStatement(
                "UPDATE riego SET fin = ?, duracion_s = ?, volumen = ?, motivo = ? WHERE id = ?")) {
            ps.setString(1, fin);
            ps.setInt(2, duracionS);
            ps.setDouble(3, volumen);
            ps.setString(4, motivo);
            ps.setLong(5, id);
            ps.executeUpdate();
        } catch (SQLException e) {
            error("cerrar el riego " + id, e);
        }
    }

    /**
     * El último riego sin cerrar de una estación, o null si no hay. Sirve para que, tras un
     * reinicio, la Central sepa a quién enviar el RESUMEN de un riego que empezó antes de caerse.
     */
    public synchronized RiegoAbierto buscarRiegoAbierto(String idWS) {
        try (PreparedStatement ps = con.prepareStatement(
                "SELECT id, solicitante, inicio FROM riego WHERE id_ws = ? AND fin IS NULL ORDER BY id DESC LIMIT 1")) {
            ps.setString(1, idWS);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? new RiegoAbierto(rs.getLong("id"), rs.getString("solicitante"), rs.getString("inicio")) : null;
            }
        } catch (SQLException e) {
            error("buscar el riego abierto de " + idWS, e);
            return null;
        }
    }

    /**
     * Un fallo de escritura no debe tumbar la Central: se registra y se sigue.
     */
    private void error(String accion, SQLException e) {
        System.err.println("[BD] Error al " + accion + ": " + e.getMessage());
    }
}
