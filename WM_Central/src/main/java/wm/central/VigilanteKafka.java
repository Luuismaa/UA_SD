package wm.central;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeClusterOptions;

import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Comprueba cada 2 s si Kafka responde de verdad.
 *
 * En la R1 la Central solo sabía si había conseguido conectar con Kafka AL ARRANCAR. Si después
 * Kafka se caía, el panel seguía diciendo "conectado" y nadie lo sabía. Ahora la API (y el Front)
 * tienen que poder mostrar si Kafka está vivo (componente KAFKA), así que hay que preguntárselo.
 *
 * Cómo: un AdminClient pide la descripción del clúster (describeCluster). Es una petición real al
 * broker, muy ligera, con un timeout de 1,5 s: si no contesta a tiempo, se da por caído.
 *
 * Va en su propio hilo porque, con Kafka caído, cada comprobación se queda esperando hasta el
 * timeout: así no retrasa nada más (ni el latido de la Central en la BD, ni los sockets).
 * Solo avisa al CAMBIAR (caída / restablecido), no cada 2 s.
 */
public class VigilanteKafka {

    private static final int CADA_S = 2;
    private static final int TIMEOUT_MS = 1500;

    private final String broker;
    private final Auditoria auditoria;
    //Un hilo propio, daemon: no impide que la JVM termine
    private final ScheduledExecutorService hilo = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "vigilante-kafka");
        t.setDaemon(true);
        return t;
    });

    //Lo crea y lo usa solo el hilo del vigilante. Se reconecta solo cuando Kafka vuelve
    private AdminClient admin;

    //¿Ha llegado a conectar la Central alguna vez? (hasta entonces CentralCore sigue reintentando)
    private volatile boolean conectada = false;
    //Resultado de la última comprobación (lo leen el panel y FotoEstado desde otros hilos)
    private volatile boolean ok = false;
    private volatile String detalle = "conectando";
    private volatile String ultimaComprobacion = null;
    //Para avisar de "restablecido" solo si antes se avisó de una caída
    private boolean caidaAvisada = false;

    public VigilanteKafka(String broker, Auditoria auditoria) {
        this.broker = broker;
        this.auditoria = auditoria;
    }

    public void arrancar() {
        //Con retardo fijo: si una comprobación tarda 1,5 s, la siguiente empieza 2 s después de acabar
        hilo.scheduleWithFixedDelay(this::comprobar, 0, CADA_S, TimeUnit.SECONDS);
    }

    /**
     * CentralCore avisa de que ya ha conectado con Kafka: se comprueba ya, sin esperar a la vuelta
     * siguiente (así el panel pasa a "conectado" al momento).
     */
    public void marcarConectada() {
        conectada = true;
        hilo.execute(this::comprobar);
    }

    public boolean isOk() {
        return ok;
    }

    public String getDetalle() {
        return detalle;
    }

    /**
     * Fecha de la última comprobación (ISO-8601 con zona), o null si todavía no se ha hecho ninguna.
     */
    public String getUltimaComprobacion() {
        return ultimaComprobacion;
    }

    /**
     * Una comprobación. Captura todo: una excepción que se escapara de una tarea programada
     * cancelaría todas las siguientes sin avisar.
     */
    private void comprobar() {
        try {
            if (!conectada) {
                actualizar(false, "todavía no se ha podido conectar con " + broker + " (reintentando)");
                return;
            }
            if (admin == null) {
                admin = crearAdmin();
            }
            int brokers = admin.describeCluster(new DescribeClusterOptions().timeoutMs(TIMEOUT_MS))
                    .nodes().get(TIMEOUT_MS + 500L, TimeUnit.MILLISECONDS).size();
            actualizar(true, brokers + " broker(s) respondiendo en " + broker);
        } catch (Exception e) {
            actualizar(false, broker + " no responde");
        }
    }

    private void actualizar(boolean nuevoOk, String nuevoDetalle) {
        boolean anterior = ok;
        detalle = nuevoDetalle;
        ultimaComprobacion = OffsetDateTime.now().format(Auditoria.FORMATO_FECHA);
        ok = nuevoOk;
        if (anterior && !nuevoOk) {
            caidaAvisada = true;
            log("Kafka no responde (" + broker + "): no se pueden autorizar riegos ni enviar órdenes");
            auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.ERROR, Auditoria.Resultado.ERROR,
                    "Kafka no responde (" + broker + ")");
        } else if (!anterior && nuevoOk && caidaAvisada) {
            caidaAvisada = false;
            log("Kafka restablecido (" + broker + ")");
            auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.ERROR, Auditoria.Resultado.INFO,
                    "Kafka restablecido (" + broker + ")");
        }
    }

    private AdminClient crearAdmin() {
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, broker);
        p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, TIMEOUT_MS);
        p.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, TIMEOUT_MS);
        //Si Kafka vuelve, que lo note enseguida (por defecto espera hasta 1 s entre intentos de reconexión... y crece)
        p.put(AdminClientConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, 1000);
        return AdminClient.create(p);
    }

    private void log(String texto) {
        System.out.println("[" + LocalTime.now().withNano(0) + "] [KAFKA] " + texto);
    }
}
