package wm.central;

import java.io.IOException;
import java.sql.SQLException;
import java.time.LocalTime;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import wm.common.interfaces.IKafkaAdmin;
import wm.common.kafka.KafkaAdmin;
import wm.common.kafka.Topics;
import wm.common.network.SocketServer;

import javax.net.ssl.SSLContext;

/**
 * Lógica de la Central, separada de cualquier interfaz: BD, registro de estaciones, Kafka y
 * servidor de sockets. Funciona igual con ventana (en un PC) que sin pantalla (en Railway/Docker),
 * y la usan tanto la ventana Swing como el panel web.
 */
public class CentralCore {

    //Segundos entre intentos de conexión con Kafka (cada intento ya tarda hasta 15 s por el timeout del AdminClient)
    private static final int REINTENTO_KAFKA_S = 5;
    //Cada cuánto se reenvía el estado de todas las estaciones a los FO (protocolo: cada 5 s)
    private static final int ESTADO_GLOBAL_S = 5;
    //Cada cuánto se miran en la BD las altas y bajas que ha hecho el Registry
    private static final int SINCRONIZAR_S = 2;

    private final int puertoEscucha;
    private final String broker;
    private final String rutaDB;
    //Puerto del panel web (http://IP:puertoWeb)
    private final int puertoWeb;
    //Configuración TLS del servidor de sockets (keystore). null = sin TLS, solo para desarrollo
    private final SSLContext contextoTLS;

    private final BaseDatos bd;
    //Registro de auditoría: lo comparten el registro de estaciones, los Monitors y Kafka
    private final Auditoria auditoria;
    private final RegistroEstaciones registro;
    //null hasta que Kafka está disponible (la Central atiende sockets aunque Kafka no esté)
    private volatile KafkaCentralManager kafkaManager;
    //¿Kafka responde AHORA? (no solo "conectó al arrancar"). Lo usan el panel y la foto del estado
    private final VigilanteKafka vigilanteKafka;
    //Foto del estado en la BD, una vez por segundo, para API_Central (estado_ws y latidos)
    private final FotoEstado fotoEstado;
    //Lee el clima (alertas -> causa CLIMA) y el estado de WM_W y OpenWeather, cada segundo
    private final LectorClima lectorClima;

    //Planificador de tareas: ningún hilo se queda parado esperando. En vez de dormir esperando,
    //le pedimos que ejecute una tarea más tarde y el hilo actual queda libre
    private final ScheduledExecutorService planificador = Executors.newScheduledThreadPool(2);

    //Nº de intento de conexión con Kafka (solo para mostrarlo en el log)
    private int intentosKafka = 0;

    public CentralCore(int puertoEscucha, String broker, String rutaDB, int puertoWeb, SSLContext contextoTLS) {
        this.puertoEscucha = puertoEscucha;
        this.broker = broker;
        this.rutaDB = rutaDB;
        this.puertoWeb = puertoWeb;
        this.contextoTLS = contextoTLS;
        this.bd = new BaseDatos(rutaDB);
        this.auditoria = new Auditoria(bd);
        this.registro = new RegistroEstaciones(bd, auditoria);
        this.vigilanteKafka = new VigilanteKafka(broker, auditoria);
        this.fotoEstado = new FotoEstado(registro, bd, vigilanteKafka);
        this.lectorClima = new LectorClima(registro, bd, auditoria);
    }

    /**
     * Carga las estaciones de la BD y arranca Kafka (en segundo plano, con reintentos) y el
     * servidor de sockets (en su propio hilo). Vuelve enseguida.
     * @throws SQLException si no se puede abrir la BD (sin ella la Central no sabe qué WS existen)
     */
    public void arrancar() throws SQLException {
        bd.inicializar();
        //Un reinicio de la Central queda en la auditoría: sirve para explicar huecos (p. ej. durante
        //una prueba de resiliencia) y para detectar reinicios que nadie ha pedido
        auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.ARRANQUE, Auditoria.Resultado.INFO,
                "WM_Central arrancada: sockets en " + puertoEscucha + (contextoTLS != null ? " con TLS" : " SIN TLS")
                + ", Kafka en " + broker);
        //Primera carga aquí mismo: si falla, la Central no arranca (lanza SQLException)
        registro.sincronizar(bd.cargarEstacionesRegistradas());
        log(registro.getEstaciones().size() + " estaciones registradas en la BD");
        //Después, cada SINCRONIZAR_S segundos, para ver las altas y bajas que haga el Registry
        planificador.scheduleWithFixedDelay(this::sincronizarEstaciones, SINCRONIZAR_S, SINCRONIZAR_S, TimeUnit.SECONDS);
        //Estado para API_Central (cada uno en su hilo: ni la BD ni Kafka caídos frenan lo demás)
        vigilanteKafka.arrancar();
        fotoEstado.arrancar();
        lectorClima.arrancar();
        planificador.execute(this::inicializarKafka);
        //Hilo propio: el bucle de accept no termina nunca y no debe ocupar un hilo del planificador
        new Thread(this::iniciarSockets, "servidor-sockets").start();
        //Panel web: si falla (p. ej. puerto ocupado) la Central sigue funcionando sin él
        try {
            new PanelWeb(this, puertoWeb).arrancar();
        } catch (IOException e) {
            System.err.println("[PANEL WEB] No se ha podido arrancar en el puerto " + puertoWeb + ": " + e.getMessage());
        }
    }

    /**
     * Lee de la BD las estaciones registradas y actualiza el registro en memoria.
     * Captura cualquier excepción: en un ScheduledExecutorService, una excepción que se escape
     * cancela todas las ejecuciones siguientes sin avisar. Si la BD falla un momento (p. ej.
     * bloqueada más de 3 s), se registra y se vuelve a intentar en la siguiente vuelta.
     */
    private void sincronizarEstaciones() {
        try {
            registro.sincronizar(bd.cargarEstacionesRegistradas());
        } catch (Exception e) {
            log("[BD] No se han podido leer las estaciones registradas: " + e.getMessage());
        }
    }

    /**
     * Un intento de conectar con Kafka y crear los topics. Si falla, no espera: programa el
     * siguiente intento en el planificador y termina.
     */
    private void inicializarKafka() {
        intentosKafka++;
        try {
            IKafkaAdmin kafkaAdmin = new KafkaAdmin();
            kafkaAdmin.crearTopicsSiNoExisten(broker, Topics.TODOS);
            KafkaCentralManager k = new KafkaCentralManager(broker, registro, bd, auditoria);
            registro.setKafkaManager(k);
            k.iniciarEscucha();
            kafkaManager = k;
            vigilanteKafka.marcarConectada();
            log("[KAFKA] Conectado con Kafka en " + broker);

            //Estado de todas las estaciones a los FO, cada 5 s (además de en cada cambio)
            planificador.scheduleAtFixedRate(() -> {
                for (Estacion est : registro.getEstaciones()) {
                    k.publicarEstado(est);
                }
            }, 0, ESTADO_GLOBAL_S, TimeUnit.SECONDS);
        } catch (Exception e) {
            log("[KAFKA] No se ha podido conectar con Kafka en " + broker + " (intento " + intentosKafka + "). Reintentando en " + REINTENTO_KAFKA_S + " s...");
            planificador.schedule(this::inicializarKafka, REINTENTO_KAFKA_S, TimeUnit.SECONDS);
        }
    }

    private void iniciarSockets() {
        //Con contextoTLS, los Monitors se conectan por TLS (autenticación del servidor y canal cifrado)
        SocketServer servidor = new SocketServer(new ManejadorMonitor(registro, bd, auditoria), contextoTLS);
        try {
            servidor.startServer(puertoEscucha);
        } catch (IOException e) {
            System.err.println("[CENTRAL] No se puede escuchar en el puerto " + puertoEscucha + ": " + e.getMessage());
            System.exit(1);
        }
    }

    /**
     * Riego ordenado desde la Central (punto 11): SOLICITUD#CENTRAL#idWS#duracion.
     * Pasa por la misma validación que la petición de un operario, pero ya no viaja por Kafka
     * (en claro cualquiera podría imitarla): va directa al gestor Kafka (solicitarDesdeCentral).
     * @return false si Kafka todavía no está disponible (sin Kafka no se puede ordenar a la WS)
     */
    public boolean solicitarRiego(String idWS, int duracionS) {
        KafkaCentralManager k = kafkaManager;
        if (k == null) {
            return false;
        }
        log("Riego solicitado desde la Central en " + idWS + " (" + duracionS + " s)");
        k.solicitarDesdeCentral(idWS, duracionS);
        return true;
    }

    public void bloquear(String idWS) {
        log("Bloqueo de " + idWS + " ordenado desde la Central");
        registro.bloquear(idWS);
    }

    /**
     * Quita el bloqueo manual. Si le queda otra causa (clima, revocación), sigue fuera de servicio.
     */
    public RegistroEstaciones.ResultadoAccion activar(String idWS) {
        log("Activación de " + idWS + " ordenada desde la Central");
        return registro.activar(idWS);
    }

    /**
     * Revoca las claves de una WS (diseño §12). Para volver necesita REAUTH desde su menú.
     */
    public RegistroEstaciones.ResultadoAccion revocar(String idWS) {
        log("Revocación de las claves de " + idWS + " ordenada desde la Central");
        return registro.revocar(idWS);
    }

    public LectorClima getLectorClima() {
        return lectorClima;
    }

    public RegistroEstaciones getRegistro() {
        return registro;
    }

    /**
     * ¿Se puede usar Kafka ahora mismo? Conectó en su día Y responde en la última comprobación
     * (en la R1 solo se miraba lo primero: si Kafka se caía después, el panel no se enteraba).
     */
    public boolean isKafkaConectado() {
        return kafkaManager != null && vigilanteKafka.isOk();
    }

    public String getBroker() {
        return broker;
    }

    public int getPuertoEscucha() {
        return puertoEscucha;
    }

    public String getRutaDB() {
        return rutaDB;
    }

    private void log(String texto) {
        System.out.println("[" + LocalTime.now().withNano(0) + "] [CENTRAL] " + texto);
    }
}
