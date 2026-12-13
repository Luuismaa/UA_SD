package wm.central;

import wm.common.protocol.EstadoWS;
import wm.common.security.Cifrado;

import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Estado compartido de todas las estaciones que conoce la Central.
 *
 * Varios hilos lo usan a la vez (un ManejadorMonitor por cada Monitor conectado, el consumidor
 * de Kafka y la interfaz). Por eso:
 *  - El mapa es un ConcurrentHashMap: se puede recorrer mientras otros hilos lo modifican.
 *  - Los métodos que cambian estados son synchronized: cada uno comprueba y modifica sin
 *    que otro hilo se cuele en medio.
 *
 * Todo cambio de estado pasa por cambiarEstado(): es el único punto donde se publica
 * ESTADO_WS por Kafka.
 */
public class RegistroEstaciones {

    /**
     * Lo que devuelve conectar(): el resultado y, si es OK, la clave AES que hay que entregar.
     * @param claveNueva true si se acaba de generar; false si es la que ya tenía (D12)
     */
    public record ResultadoConexion(ResultadoAuth resultado, String clave, boolean claveNueva) {
        static ResultadoConexion rechazo(ResultadoAuth motivo) {
            return new ResultadoConexion(motivo, null, false);
        }
    }

    /**
     * Lo que devuelven las acciones del panel que pueden no hacerse (revocar) o hacerse a medias
     * (activar una WS que sigue fuera de servicio por otra causa): el panel muestra el mensaje.
     */
    public record ResultadoAccion(boolean ok, String mensaje) { }

    private final Map<String, Estacion> estaciones = new ConcurrentHashMap<>();

    //Donde se guardan los cambios que deben sobrevivir a un reinicio (ubicación y bloqueo)
    private final BaseDatos bd;
    //Registro de auditoría: cambios de estado, fugas, bloqueos y activaciones
    private final Auditoria auditoria;

    //null mientras Kafka no esté disponible: la Central sigue funcionando por sockets
    private volatile KafkaCentralManager kafkaManager;

    //Segundos tras el CLAVE_OK en los que se repite la orden de sincronización (ver claveConfirmada).
    //Un Engine recién arrancado tarda unos 3 s en empezar a recibir de Kafka; 5 s deja margen.
    private static final int SEGUNDOS_REPETIR_SINCRONIZACION = 5;
    //Hilo que programa esa repetición. Programar una tarea no es una espera: el hilo que atiende
    //el CLAVE_OK sigue con lo suyo al momento (regla del proyecto: nada de Thread.sleep)
    private final ScheduledExecutorService programador = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "sincronizar-engine");
        t.setDaemon(true);
        return t;
    });

    public RegistroEstaciones(BaseDatos bd, Auditoria auditoria) {
        this.bd = bd;
        this.auditoria = auditoria;
    }

    /**
     * Pone el mapa en memoria al día con las estaciones registradas de la BD.
     *
     * En la R1 las estaciones se cargaban una vez al arrancar. Ahora las da de alta y de baja el
     * Registry (otro proceso) mientras la Central está en marcha, y la Central no recibe ningún
     * aviso: lo descubre leyendo la BD cada pocos segundos (CentralCore lo programa).
     *  - Registrada en la BD y no en memoria -> alta: se añade DESCONECTADA.
     *  - Registrada en las dos y desconectada -> se actualiza la ubicación (puede haber cambiado
     *    con una baja + alta).
     *  - En memoria pero ya no registrada -> baja: se quita si está desconectada. Si su Monitor
     *    sigue conectado, se le cierra la conexión (Sesion.cerrar): al salir, su hilo la marca
     *    DESCONECTADA y en la siguiente vuelta ya se quita. Si intenta volver, recibirá NO_REGISTRADA.
     * synchronized: no se mezcla con un AUTH o un cambio de estado que esté en marcha.
     * @param registradas lo que devuelve BaseDatos.cargarEstacionesRegistradas()
     */
    public synchronized void sincronizar(List<BaseDatos.DatosEstacion> registradas) {
        Set<String> idsRegistrados = new HashSet<>();
        for (BaseDatos.DatosEstacion datos : registradas) {
            idsRegistrados.add(datos.id());
            Estacion est = estaciones.get(datos.id());
            if (est == null) {
                est = new Estacion(datos.id(), datos.ubicacion(), datos.fueraServicio(), datos.revocada());
                //Su clave de la BD (D12), solo al crearla: tras un reinicio de la Central, el Engine
                //puede estar regando y enviando por Kafka antes de que su Monitor vuelva a hacer AUTH.
                //Después la clave solo la cambian conectar() (AUTH/REAUTH) y la revocación
                est.setClaveAes(datos.claveAes());
                estaciones.put(datos.id(), est);
                log(datos.id(), "registrada (" + datos.ubicacion() + ")" + (est.getCausas().isEmpty() ? "" : ", fuera de servicio: " + est.getCausas()));
            } else if (!est.isConectada() && !est.getUbicacion().equals(datos.ubicacion())) {
                log(datos.id(), "ubicación actualizada: '" + est.getUbicacion() + "' -> '" + datos.ubicacion() + "'");
                est.setUbicacion(datos.ubicacion());
            }
        }
        //removeIf sobre un ConcurrentHashMap es seguro aunque el panel lo esté recorriendo a la vez
        estaciones.values().removeIf(est -> {
            if (idsRegistrados.contains(est.getId())) {
                return false;
            }
            Sesion sesion = est.getSesion();
            if (est.isConectada() && sesion != null) {
                //Su token y su clave ya no existen en la BD: no puede seguir conectada
                sesion.cerrar("dada de baja en el Registry");
                return false;
            }
            log(est.getId(), "dada de baja en el Registry: deja de mostrarse");
            return true;
        });
    }

    /**
     * La estación con ese id, o null si no está registrada.
     */
    public Estacion getEstacion(String id) {
        return estaciones.get(id);
    }

    /**
     * Segunda mitad del AUTH: las credenciales ya están comprobadas (Autenticador). Aquí se hace
     * lo que toca el estado compartido, y por eso va synchronized: todo de una vez, sin que otro
     * AUTH del mismo id se cuele en medio.
     *
     *  1. Si la WS se dio de alta después de la última sincronización, se añade ya (no se le hace
     *     esperar hasta 2 s a que la vea sincronizar()).
     *  2. Si ya hay un Monitor conectado con ese id -> ID_DUPLICADO. Esto va ANTES de tocar la
     *     clave: si no, un REAUTH duplicado cambiaría la clave de la WS que sí está conectada.
     *  3. La clave (D12): un AUTH reutiliza la que hay en la BD (si la Central se reinició a mitad
     *     de un riego, el Engine sigue con esa clave). Un REAUTH, o una WS sin clave (primer AUTH,
     *     o tras una baja o una revocación), recibe una nueva, que se guarda en la BD ANTES de
     *     entregarla: si no se pudiera guardar, tras un reinicio la Central no podría descifrar.
     *  4. Se marca conectada, con su IP, su clave y su sesión, y pasa a su estado operativo.
     *
     * @param cred   credenciales leídas de la BD (ya comprobadas)
     * @param ip     IP del Monitor (la del socket)
     * @param reauth true si es REAUTH: siempre clave nueva
     * @param sesion la conexión, para poder cerrarla desde otro hilo
     */
    public synchronized ResultadoConexion conectar(BaseDatos.Credenciales cred, String ip, boolean reauth, Sesion sesion) {
        String id = cred.id();
        Auditoria.Accion accion = reauth ? Auditoria.Accion.REAUTH : Auditoria.Accion.AUTH;

        //1) Alta reciente que sincronizar() todavía no ha visto
        Estacion est = estaciones.get(id);
        if (est == null) {
            est = new Estacion(id, cred.ubicacion(), cred.fueraServicio(), cred.revocada());
            estaciones.put(id, est);
            log(id, "registrada (" + cred.ubicacion() + "), cargada al autenticarse");
        }

        //2) Un solo Monitor por estación
        if (est.isConectada()) {
            //Puede ser un intento de suplantación (con un token robado) o un Monitor que se ha
            //reiniciado antes de que la Central diera por caída su conexión anterior (3 s)
            auditoria.registrar(id, ip, accion, Auditoria.Resultado.KO, ResultadoAuth.ID_DUPLICADO.name()
                    + " (ya hay un Monitor conectado desde " + est.getIp() + ")");
            return ResultadoConexion.rechazo(ResultadoAuth.ID_DUPLICADO);
        }

        //3) La clave
        boolean claveNueva = reauth || cred.claveAes() == null;
        String clave = claveNueva ? Cifrado.generarClave() : cred.claveAes();
        if (claveNueva && !bd.guardarClaveAes(id, clave)) {
            //La BD no responde, o la WS se ha dado de baja justo ahora: no se entrega una clave
            //que la Central no tendría tras un reinicio
            auditoria.registrar(id, ip, accion, Auditoria.Resultado.ERROR, "No se ha podido guardar la clave nueva en la BD");
            return ResultadoConexion.rechazo(ResultadoAuth.ERROR_INTERNO);
        }

        //4) Conectada. La ubicación es la del Registry (ya no viene en el AUTH).
        //Si venía de una revocación (REAUTH), sigue con la causa REVOCADA, y por tanto FUERA_SERVICIO,
        //hasta que su Engine confirme que tiene la clave nueva (claveConfirmada, con el CLAVE_OK).
        //La IP va antes del cambio de estado (así el CAMBIO_ESTADO sale con ella en la auditoría)
        //y el AUTH OK se audita antes que el cambio de estado, que es lo que lo provoca
        est.setUbicacion(cred.ubicacion());
        est.setIp(ip);
        est.setClaveAes(clave);
        est.setSesion(sesion);
        auditoria.registrar(id, ip, accion, Auditoria.Resultado.OK, "Autenticada en " + cred.ubicacion()
                + (claveNueva ? " (clave nueva)" : " (reutiliza su clave)"));
        est.setConectada(true);
        cambiarEstado(est, estadoOperativo(est));
        return new ResultadoConexion(ResultadoAuth.OK, clave, claveNueva);
    }

    /**
     * Anota (o borra, con null) un problema de comunicación por Kafka con la WS, p. ej.
     * MENSAJES_NO_COMPRENSIBLES. Lo decide KafkaCentralManager; aquí solo se guarda para mostrarlo.
     */
    public void marcarError(String id, String error) {
        Estacion est = estaciones.get(id);
        if (est != null) {
            est.setError(error);
        }
    }

    /**
     * El Monitor avisa de una fuga (su Engine responde KO o no responde).
     * Si estaba regando: PARAR#id#FUGA a la WS y aviso FUGA al operario (lo hace el gestor Kafka).
     */
    public synchronized void marcarFuga(String id) {
        Estacion est = estaciones.get(id);
        if (est == null || !est.isConectada()) {
            return;
        }
        auditoria.registrar(id, est.getIp(), Auditoria.Accion.FUGA, Auditoria.Resultado.INFO,
                "Fuga avisada por el Monitor (estado anterior: " + est.getEstado() + ")");
        KafkaCentralManager k = kafkaManager;
        if (k != null) {
            k.alDetectarFuga(id);
        }
        cambiarEstado(est, EstadoWS.FUGA);
    }

    /**
     * El Monitor avisa de que la fuga se ha resuelto: la WS vuelve a estar disponible
     * (o FUERA_SERVICIO si la Central la tiene bloqueada).
     */
    public synchronized void resolverFuga(String id) {
        Estacion est = estaciones.get(id);
        if (est == null || !est.isConectada()) {
            return;
        }
        if (est.getEstado() != EstadoWS.FUGA) {
            log(id, "FUGA_RESUELTA ignorado: la estación no estaba en FUGA (" + est.getEstado() + ")");
            return;
        }
        auditoria.registrar(id, est.getIp(), Auditoria.Accion.FUGA_RESUELTA, Auditoria.Resultado.INFO,
                "El Monitor avisa de que la fuga se ha resuelto");
        //Si el Engine se cayó a mitad de riego, ese riego sigue abierto: el gestor Kafka lo cierra
        KafkaCentralManager k = kafkaManager;
        if (k != null) {
            k.alResolverFuga(id);
        }
        cambiarEstado(est, estadoOperativo(est));
    }

    /**
     * La Central bloquea la estación (causa MANUAL): queda FUERA_SERVICIO (también tras reiniciar
     * la Central). Si estaba regando, el Engine para y publica FIN con motivo BLOQUEO.
     * Si está desconectada, se guarda el bloqueo y se aplicará cuando se conecte.
     * Si tiene una fuga, sigue en FUGA y pasará a FUERA_SERVICIO al resolverse.
     */
    public synchronized void bloquear(String id) {
        Estacion est = estaciones.get(id);
        if (est == null) {
            return;
        }
        est.cambiarCausa(Estacion.Causa.MANUAL, true);
        bd.guardarBloqueo(id, true);
        //Lo ordena la Central (panel o ventana): el actor es la Central y la WS va en la descripción
        auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.BLOQUEO, Auditoria.Resultado.OK,
                id + " bloqueada desde la Central (estado: " + est.getEstado() + ")");
        KafkaCentralManager k = kafkaManager;
        if (k != null) {
            //Protocolo: BLOQUEAR#<idWS>, cifrado con la clave de la WS
            k.publicarOrden(id, "BLOQUEAR#" + id);
        }
        if (est.isConectada() && est.getEstado() != EstadoWS.FUGA) {
            cambiarEstado(est, EstadoWS.FUERA_SERVICIO);
        } else {
            log(id, "bloqueada (se aplicará al conectarse o al resolver la fuga)");
        }
    }

    /**
     * La Central reactiva una estación bloqueada. Solo quita la causa MANUAL (D11): el botón
     * Activar no puede saltarse una alerta meteorológica ni una revocación. Si le queda otra causa,
     * sigue FUERA_SERVICIO y NO se envía ACTIVAR (el Engine tiene que seguir parado).
     * @return si ha quedado disponible o por qué sigue fuera de servicio
     */
    public synchronized ResultadoAccion activar(String id) {
        Estacion est = estaciones.get(id);
        if (est == null) {
            return new ResultadoAccion(false, "Estación desconocida: " + id);
        }
        est.cambiarCausa(Estacion.Causa.MANUAL, false);
        bd.guardarBloqueo(id, false);
        auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.ACTIVACION, Auditoria.Resultado.OK,
                id + " activada desde la Central (estado: " + est.getEstado()
                + (est.getCausas().isEmpty() ? ")" : ", sigue fuera de servicio por " + est.getCausas() + ")"));
        if (!est.getCausas().isEmpty()) {
            String motivo = describirCausas(est);
            log(id, "bloqueo manual quitado, pero sigue fuera de servicio: " + motivo);
            return new ResultadoAccion(false, id + " sigue fuera de servicio: " + motivo);
        }
        KafkaCentralManager k = kafkaManager;
        if (k != null) {
            //Protocolo: ACTIVAR#<idWS>, cifrado con la clave de la WS
            k.publicarOrden(id, "ACTIVAR#" + id);
        }
        if (est.getEstado() == EstadoWS.FUERA_SERVICIO) {
            cambiarEstado(est, EstadoWS.DISPONIBLE);
        } else {
            log(id, "activada");
        }
        return new ResultadoAccion(true, id + " activada");
    }

    /**
     * Revoca las claves de una WS desde el panel (diseño §12). La idea: a partir de este momento,
     * nada cifrado con su clave sirve, y para volver hace falta que el operario de la WS haga
     * REAUTH desde el menú (un AUTH automático no basta).
     *
     * Orden de los pasos:
     *  1. BD (clave_aes = NULL, revocada = 1). Va lo primero: si la BD falla, no se hace nada y se
     *     avisa (no queda una WS medio revocada, echada pero con la clave aún válida en la BD).
     *  2. Memoria: sin clave y con la causa REVOCADA. Desde aquí, sus mensajes por Kafka se ignoran
     *     (SIN_CLAVE) y no se le pueden enviar órdenes.
     *  3. BLOQUEAR por Kafka cifrado con la clave ANTIGUA: es la única que entiende su Engine. Si
     *     estaba regando, corta el riego.
     *  4. Si su Monitor está conectado: REVOCADA#id cifrado con la clave antigua y se cierra la
     *     conexión. Su hilo sale por el finally y la marca DESCONECTADA (y, si estaba regando,
     *     cierra el riego como en cualquier desconexión).
     *
     * El token NO se toca (D18): la WS puede volver con REAUTH aunque el Registry esté caído.
     */
    public synchronized ResultadoAccion revocar(String id) {
        Estacion est = estaciones.get(id);
        if (est == null) {
            return new ResultadoAccion(false, "Estación desconocida: " + id);
        }
        if (est.isRevocada()) {
            return new ResultadoAccion(false, id + " ya tiene las claves revocadas: espera un REAUTH desde su menú");
        }
        String claveAntigua = est.getClaveAes();
        if (claveAntigua == null) {
            return new ResultadoAccion(false, id + " no tiene claves que revocar (todavía no se ha autenticado)");
        }

        //1) BD
        if (!bd.revocar(id)) {
            auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.REVOCACION, Auditoria.Resultado.ERROR,
                    "No se han podido revocar las claves de " + id + " en la BD: no se ha cambiado nada");
            return new ResultadoAccion(false, "No se han podido revocar las claves de " + id + " (error de la BD)");
        }

        //2) Memoria
        est.setClaveAes(null);
        est.cambiarCausa(Estacion.Causa.REVOCADA, true);
        auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.REVOCACION, Auditoria.Resultado.OK,
                "Claves de " + id + " revocadas desde la Central (estado: " + est.getEstado() + ")");
        log(id, "claves revocadas");

        //3) El Engine deja de regar (todavía entiende la clave antigua)
        KafkaCentralManager k = kafkaManager;
        boolean bloqueoEnviado = k != null && k.publicarOrden(id, "BLOQUEAR#" + id, claveAntigua);

        //4) Fuera el Monitor
        Sesion sesion = est.getSesion();
        boolean monitorAvisado = false;
        if (est.isConectada() && sesion != null) {
            monitorAvisado = sesion.avisarYCerrar(Cifrado.cifrar("REVOCADA#" + id, claveAntigua), "claves revocadas");
        }

        return new ResultadoAccion(true, "Claves de " + id + " revocadas"
                + (bloqueoEnviado ? "" : " (Kafka no disponible: no se ha podido enviar BLOQUEAR al Engine)")
                + (monitorAvisado ? "; Monitor avisado y desconectado" : est.isConectada() ? "" : "; su Monitor no estaba conectado"));
    }

    /**
     * El Monitor confirma que su Engine ya tiene la clave (CLAVE_OK). Llega cada vez que el Monitor
     * se conecta y cada vez que la clave cambia (D15).
     *
     *  - Si venía de una revocación (ya ha hecho REAUTH), se le quita la causa REVOCADA. Hasta
     *    ahora no se podía: el ACTIVAR no se puede enviar antes de que el Engine tenga la clave
     *    nueva, porque no lo entendería.
     *  - Se envía al Engine la orden que corresponde al estado que la Central tiene apuntado:
     *    ACTIVAR si no le queda ninguna causa, BLOQUEAR si le queda alguna. Así el Engine siempre
     *    acaba igual que la Central, aunque se haya reiniciado y no recuerde si estaba bloqueado,
     *    o aunque la Central se haya reiniciado entre el REAUTH y el CLAVE_OK. Las dos órdenes se
     *    pueden repetir sin problema.
     *  - Esa orden se REPITE a los 5 s (repetirSincronizacion). Si el Engine acaba de arrancar,
     *    su consumidor de Kafka tarda unos 3 s en recibir la partición y solo lee lo que llega
     *    desde ese momento (grupo nuevo + "latest"): la primera orden se perdería y el Engine
     *    no sabría que está bloqueado. La segunda ya la recibe.
     */
    public synchronized void claveConfirmada(String id) {
        Estacion est = estaciones.get(id);
        if (est == null || !est.isConectada()) {
            return;
        }
        if (est.cambiarCausa(Estacion.Causa.REVOCADA, false)) {
            log(id, "su Engine ya tiene la clave nueva: deja de estar revocada");
            auditoria.registrar(id, est.getIp(), Auditoria.Accion.ACTIVACION, Auditoria.Resultado.INFO,
                    "El Engine confirma la clave nueva (CLAVE_OK): se quita la causa REVOCADA"
                    + (est.getCausas().isEmpty() ? "" : "; sigue fuera de servicio por " + est.getCausas()));
        }
        KafkaCentralManager k = kafkaManager;
        if (k != null) {
            k.publicarOrden(id, (est.getCausas().isEmpty() ? "ACTIVAR#" : "BLOQUEAR#") + id);
        }
        //En FUGA o REGANDO no se toca: ya volverá a su estado operativo al terminar
        if (est.getEstado() == EstadoWS.DISPONIBLE || est.getEstado() == EstadoWS.FUERA_SERVICIO) {
            cambiarEstado(est, estadoOperativo(est));
        }
        programador.schedule(() -> repetirSincronizacion(id), SEGUNDOS_REPETIR_SINCRONIZACION, TimeUnit.SECONDS);
    }

    /**
     * Segunda orden de sincronización tras un CLAVE_OK (ver claveConfirmada).
     *
     * No reenvía la orden de hace 5 s: vuelve a mirar el estado de AHORA, porque en ese tiempo
     * pueden haber cambiado las causas (llega una alerta, el operador pulsa Bloquear...).
     * Solo se envía si la WS está quieta (DISPONIBLE o FUERA_SERVICIO):
     *  - REGANDO: un BLOQUEAR cortaría el riego, y las alertas de clima esperan a su FIN.
     *  - FUGA o DESCONECTADA: ya recibirá la orden que toque cuando se resuelva o vuelva.
     * enviarOrden comprueba además que haya Kafka y que la WS tenga clave (no revocada).
     * synchronized, como el resto: lee estado y causas sin que otro hilo los cambie a medias.
     * Si algo falla, se captura: una excepción que se escapa de una tarea programada se pierde
     * sin avisar.
     */
    private synchronized void repetirSincronizacion(String id) {
        try {
            Estacion est = estaciones.get(id);
            if (est == null || !est.isConectada()) {
                return;
            }
            EstadoWS estado = est.getEstado();
            if (estado == EstadoWS.DISPONIBLE || estado == EstadoWS.FUERA_SERVICIO) {
                enviarOrden(est, (est.getCausas().isEmpty() ? "ACTIVAR#" : "BLOQUEAR#") + id);
            }
        } catch (RuntimeException e) {
            log(id, "no se ha podido repetir la orden de sincronización: " + e.getMessage());
        }
    }

    /**
     * La conexión con el Monitor se ha perdido (EOT, caída o sin latidos).
     * Si estaba regando, la Central cierra el riego con los últimos datos y envía RESUMEN
     * con motivo CENTRAL (flujo 5 del protocolo).
     */
    public synchronized void desconectar(String id) {
        Estacion est = estaciones.get(id);
        if (est == null) {
            return;
        }
        est.setConectada(false);
        //Sin sesión, pero se conserva la clave: el Engine puede seguir enviando por Kafka
        est.setSesion(null);
        KafkaCentralManager k = kafkaManager;
        if (k != null) {
            k.alDesconectarEstacion(id);
        }
        cambiarEstado(est, EstadoWS.DESCONECTADA);
    }

    /**
     * La WS ha confirmado con INICIO que ha abierto la electroválvula: pasa a REGANDO.
     * @return false si la estación ya no está disponible (p. ej. le ha entrado una fuga)
     */
    public synchronized boolean iniciarRiego(String id, String operario) {
        Estacion est = estaciones.get(id);
        if (est == null || !est.isConectada() || est.getEstado() != EstadoWS.DISPONIBLE) {
            return false;
        }
        est.setOperario(operario);
        est.setCaudal(0.0);
        est.setVolumen(0.0);
        cambiarEstado(est, EstadoWS.REGANDO);
        return true;
    }

    /**
     * Telemetría de un riego en curso (para el panel).
     */
    public void actualizarTelemetria(String id, double caudal, double volumen) {
        Estacion est = estaciones.get(id);
        if (est != null) {
            est.setCaudal(caudal);
            est.setVolumen(volumen);
        }
    }

    /**
     * El riego ha terminado: se borra el caudal y el operario, y si seguía REGANDO vuelve a
     * su estado operativo (o a FUGA si terminó por una fuga: el aviso del Monitor puede llegar un
     * instante después). Si entretanto pasó a FUGA, FUERA_SERVICIO o DESCONECTADA, se respeta.
     */
    public synchronized void finalizarRiego(String id, boolean porFuga, double volumenTotal) {
        Estacion est = estaciones.get(id);
        if (est == null) {
            return;
        }
        est.setCaudal(0.0);
        //El total del riego es el del FIN (o el que calcula la Central si se cerró por desconexión):
        //la última telemetría puede ser de hasta 1 s antes y quedarse corta
        est.setVolumen(volumenTotal);
        est.setOperario(null);
        if (est.getEstado() == EstadoWS.REGANDO) {
            EstadoWS siguiente = !est.isConectada() ? EstadoWS.DESCONECTADA
                               : porFuga ? EstadoWS.FUGA
                               : estadoOperativo(est);
            cambiarEstado(est, siguiente);
            //Si le llegó una alerta meteorológica mientras regaba, no se cortó el riego (§10): se
            //bloquea ahora que ha terminado. (Las otras causas ya enviaron BLOQUEAR, que corta el riego)
            if (est.tieneCausa(Estacion.Causa.CLIMA)) {
                log(id, "riego terminado: se aplica la alerta meteorológica pendiente (BLOQUEAR)");
                enviarOrden(est, "BLOQUEAR#" + id);
            }
        }
    }

    /**
     * Aplica el clima que ha guardado API_Central (lo lee LectorClima cada segundo, diseño §10).
     * Para cada estación:
     *  - Hay alerta y no tenía la causa CLIMA -> se pone (ponerAlertaClima).
     *  - No hay alerta (o WM_W ya no la vigila: sin fila) y la tenía -> se quita (quitarAlertaClima).
     *  - Si no cambia nada, no se hace nada (no se reenvían órdenes cada segundo).
     * La causa CLIMA no se guarda en la BD: la "memoria" es la propia tabla clima. Tras reiniciar
     * la Central, la primera lectura (en 1 s) vuelve a ponerla.
     */
    public synchronized void aplicarClima(Map<String, BaseDatos.FilaClima> clima) {
        for (Estacion est : estaciones.values()) {
            BaseDatos.FilaClima c = clima.get(est.getId());
            est.setClima(c);
            boolean alerta = c != null && c.alerta();
            if (alerta && !est.tieneCausa(Estacion.Causa.CLIMA)) {
                ponerAlertaClima(est, c);
            } else if (!alerta && est.tieneCausa(Estacion.Causa.CLIMA)) {
                quitarAlertaClima(est, c);
            }
        }
    }

    /**
     * Alerta de helada o lluvia: la WS queda FUERA_SERVICIO (las SOLICITUD se deniegan con
     * "fuera de servicio (alerta meteorológica)").
     *  - Si está regando, el riego NO se corta: termina normalmente y, al llegar su FIN, se envía
     *    BLOQUEAR (finalizarRiego). Es lo que pide el enunciado.
     *  - Si no, BLOQUEAR ya. En FUGA sigue en FUGA (y al resolverse pasará a FUERA_SERVICIO).
     */
    private void ponerAlertaClima(Estacion est, BaseDatos.FilaClima c) {
        String id = est.getId();
        est.cambiarCausa(Estacion.Causa.CLIMA, true);
        String que = "alerta " + (c.motivo() != null ? c.motivo() : "meteorológica") + " en " + c.ciudad()
                + (c.temperatura() != null ? String.format(java.util.Locale.ROOT, " (%.1f °C)", c.temperatura()) : "");
        if (est.getEstado() == EstadoWS.REGANDO) {
            log(id, que + ": termina el riego en curso y después queda fuera de servicio");
            auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.ALERTA_CLIMA, Auditoria.Resultado.INFO,
                    id + ": " + que + ". Se bloqueará al terminar el riego en curso");
            return;
        }
        log(id, que + ": fuera de servicio");
        auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.ALERTA_CLIMA, Auditoria.Resultado.INFO,
                id + ": " + que + ". Fuera de servicio (estado: " + est.getEstado() + ")");
        enviarOrden(est, "BLOQUEAR#" + id);
        if (est.isConectada() && est.getEstado() != EstadoWS.FUGA) {
            cambiarEstado(est, EstadoWS.FUERA_SERVICIO);
        }
    }

    /**
     * Fin de la alerta: se quita la causa CLIMA. Si no le queda ninguna otra, ACTIVAR y DISPONIBLE;
     * si le queda alguna (bloqueo manual, revocación), sigue fuera de servicio.
     */
    private void quitarAlertaClima(Estacion est, BaseDatos.FilaClima c) {
        String id = est.getId();
        est.cambiarCausa(Estacion.Causa.CLIMA, false);
        String porque = c == null ? "WM_W ya no vigila su clima" : "el clima vuelve a ser apto en " + c.ciudad();
        boolean libre = est.getCausas().isEmpty();
        log(id, "fin de la alerta meteorológica (" + porque + ")" + (libre ? "" : "; sigue fuera de servicio: " + describirCausas(est)));
        auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.CANCELACION_ALERTA, Auditoria.Resultado.INFO,
                id + ": fin de la alerta meteorológica (" + porque + ")"
                + (libre ? "" : "; sigue fuera de servicio por " + est.getCausas()));
        if (libre) {
            enviarOrden(est, "ACTIVAR#" + id);
            if (est.getEstado() == EstadoWS.FUERA_SERVICIO) {
                cambiarEstado(est, EstadoWS.DISPONIBLE);
            }
        }
    }

    /**
     * Orden a la WS por Kafka, solo si se le puede enviar: Kafka disponible y la WS con clave.
     * Si no tiene clave (nunca se ha autenticado, o está revocada) no se intenta: cuando vuelva,
     * el CLAVE_OK le enviará la orden que corresponda (claveConfirmada). Así no se llena la
     * auditoría de "orden no enviada" por estaciones que ni siquiera están conectadas.
     */
    private void enviarOrden(Estacion est, String orden) {
        KafkaCentralManager k = kafkaManager;
        if (k != null && est.getClaveAes() != null) {
            k.publicarOrden(est.getId(), orden);
        }
    }

    /**
     * Todas las estaciones ordenadas por ID (para los paneles). Es una copia de la lista: se
     * puede recorrer aunque otros hilos estén modificando estados.
     */
    public List<Estacion> getEstaciones() {
        List<Estacion> lista = new ArrayList<>(estaciones.values());
        lista.sort(Comparator.comparing(Estacion::getId));
        return lista;
    }

    public void setKafkaManager(KafkaCentralManager kafkaManager){
        this.kafkaManager = kafkaManager;
    }

    /**
     * Estado de una estación conectada y sin fuga: DISPONIBLE, o FUERA_SERVICIO si le queda
     * alguna causa (bloqueo manual, clima o revocación).
     */
    private EstadoWS estadoOperativo(Estacion est) {
        return est.getCausas().isEmpty() ? EstadoWS.DISPONIBLE : EstadoWS.FUERA_SERVICIO;
    }

    /**
     * "claves revocadas, alerta meteorológica" (para los mensajes del panel).
     */
    private static String describirCausas(Estacion est) {
        List<String> textos = new ArrayList<>();
        for (Estacion.Causa causa : est.getCausas()) {
            textos.add(causa.getDescripcion());
        }
        return String.join(", ", textos);
    }

    /**
     * Único punto donde cambia el estado de una estación (y donde se publica ESTADO_WS).
     */
    private void cambiarEstado(Estacion est, EstadoWS nuevo) {
        EstadoWS anterior = est.getEstado();
        if (anterior == nuevo) {
            return;
        }
        est.setEstado(nuevo);
        log(est.getId(), anterior + " -> " + nuevo);
        //Al ser el único punto donde cambia el estado, auditar aquí cubre todos los cambios
        auditoria.registrar(est.getId(), est.getIp(), Auditoria.Accion.CAMBIO_ESTADO, Auditoria.Resultado.INFO,
                anterior + " -> " + nuevo);
        KafkaCentralManager k = kafkaManager;
        if (k != null) {
            k.publicarEstado(est);
        }
    }

    private void log(String id, String texto) {
        System.out.println("[" + LocalTime.now().withNano(0) + "] [" + id + "] " + texto);
    }
}
