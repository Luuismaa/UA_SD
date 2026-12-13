package wm.ws.engine;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.time.LocalTime;
import java.util.Base64;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import wm.common.interfaces.INetworkClient;
import wm.common.kafka.Topics;
import wm.common.network.SocketClient;
import wm.common.security.Cifrado;
/**
 * Clase principal del Engine de la WS (WM_WS_E).
 * Se conecta al Monitor para salud y sincronización de clave AES, y a Kafka para
 * recibir órdenes y publicar eventos de riego cifrados.
 */
public class Engine {
    private static final int BYTES_CLAVE_AES = 32;
    private boolean kafkaIniciado = false;
    /** Garantiza que la recuperación de riego pendiente solo se ejecute al recibir la primera clave. */
    private boolean recuperacionEjecutada = false;
    /**
     * Puerto de Kafka al que se conectará esta WS
     */
    private final String puertoKafka;
    /**
     * IP del monitor al que se conectará esta WS
     */
    private final String ipMonitor;
    /**
     * Puerto del monitor al que se conectará esta WS
     */
    private final int puertoMonitor;
    /**
     * Indica si la WS está averiada o no.
     */
    private volatile boolean averiado = false;
    private volatile boolean regando = false;
    private volatile boolean bloqueada = false;
    private String operarioActual = "";
    /** Clave AES-256 real en Base64 entregada por el Monitor (null al arrancar o tras SIN_CLAVE). */
    private volatile String claveAES = null;
    /**si es true, claveActiva() devuelve claveFalsa sin tocar claveAES. */
    private volatile boolean claveEstropeada = false;
    /** Clave falsa aleatoria generada con Cifrado.generarClave(). */
    private volatile String claveFalsa = null;
    /**
     * Conexión actual con el monitor, ya autenticada. null mientras no estemos conectados.
     */
    private INetworkClient clienteMonitor;
    private final KafkaEngineManager kafkaManager;
    private volatile String idWS = null;
    /**
     * Programador de tareas para reintentos de conexión al monitor
     */
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private ScheduledFuture<?> tareaTelemetria;
    /**
     * Indica si la WS está conectada al monitor o no.
     * Se usa para que negarse a regar si no hay conexión con el monitor.
     */
    private volatile boolean monitorConectado = false;

    //Datos de telemetría de riego
    private double caudalLitrosMin = 10.0;
    private volatile double volumenAcumuladoLitros = 0.0;
    private volatile int tiempoRestanteSegundos = 0;
    private int duracionTotalSegundos = 0;

    /**
     * Constructor de la clase Engine que inicializa los parámetros de configuración.
     * @param puertoKafka Puerto de Kafka al que se conectará esta WS
     * @param ipMonitor IP del monitor al que se conectará esta WS
     * @param puertoMonitor Puerto del monitor al que se conectará esta WS
     */
    public Engine(String puertoKafka, String ipMonitor, int puertoMonitor){
        this.puertoKafka = puertoKafka;
        this.ipMonitor = ipMonitor;
        this.puertoMonitor = puertoMonitor;
        this.kafkaManager = new KafkaEngineManager(puertoKafka);
        this.kafkaManager.setProveedorClave(this::claveActiva);
    }
    /**
     * Devuelve la clave AES que deben usar todos los cifrados y descifrados:
     * la falsa si está activada la simulación, o la real en caso contrario.
     * Si no existe clave real ({@code null}), devuelve {@code null}.
     *
     * @return clave AES-256 en Base64 o {@code null}
     */
    String claveActiva() {
        String real = claveAES;
        if (real == null) {
            return null;
        }
        return claveEstropeada ? claveFalsa : real;
    }
    /**
     * Comprueba que la cadena es Base64 válido de exactamente 32 bytes (AES-256),
     * evitando que {@link Cifrado} lance {@link IllegalArgumentException}.
     */
    private static boolean esClaveValida(String claveB64) {
        if (claveB64 == null || claveB64.isBlank()) {
            return false;
        }
        try {
            return Base64.getDecoder().decode(claveB64).length == BYTES_CLAVE_AES;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
    /**
     * Inicia el Engine de la WS. Se conecta al monitor y a Kafka.
     * 
     */
    public void start(){
        log("Iniciando Engine...");
        log("Kafka configurado en: " + puertoKafka);
        //Primer intento de conexión con el monitor, en el hilo del planificador
        scheduler.execute(this::saludMonitor);
    }
    /**
     * Alterna el estado de avería de la WS. Si estaba en avería, pasa a disponible; si estaba disponible, pasa a avería.
     */
    public synchronized void alternarAveria(){
        averiado = !averiado;
        if(averiado){
            log("Avería simulada activada. Se enviará KO al monitor");
            if(regando){
                detenerRiego("FUGA");
            }
        }
        else{
            log("Avería simulada resuelta. Se enviará OK al monitor");
        }
    }
    /**
     * Alterna la simulación de clave estropeada sin modificar nunca la clave real.
     */
    public synchronized void alternarClaveEstropeada() {
        if (!claveEstropeada) {
            claveFalsa = Cifrado.generarClave();
            claveEstropeada = true;
            log("Clave estropeada ACTIVADA (se usará una clave falsa temporal; la clave real no se modifica)");
        } else {
            claveEstropeada = false;
            claveFalsa = null;
            log("Clave real RESTAURADA (provoque una orden desde FO o Central para ver la recuperación)");
        }
    }
    /**
     * UN intento de conectarse al monitor y responder a sus peticiones de salud.
     * Si la conexión falla o se pierde, programa el siguiente intento dentro de 3 s y termina:
     * sin bucle exterior, el método no vuelve a empezar por su cuenta (eso lo hace el planificador).
     */
    private void saludMonitor(){
        clienteMonitor = new SocketClient();
        try{
            clienteMonitor.connect(ipMonitor, puertoMonitor);
            monitorConectado = true;
            log("Conectado al monitor en " + ipMonitor + ":" + puertoMonitor);
            String primerMensaje = clienteMonitor.receiveMessage();
            if(primerMensaje == null || !primerMensaje.startsWith("IDWS#")){
                throw new IOException("Respuesta inicial no válida del Monitor: " + primerMensaje);
            }
            this.idWS = primerMensaje.split("#", -1)[1];
            log("Identificador asignado por el monitor: "+ idWS);
            if(!kafkaIniciado){
                iniciarEscuchaKafka();
                kafkaIniciado = true;
            }
            //Bucle para responder a las peticiones de salud del monitor.
            //receiveMessage bloquea esperando un mensaje: es esperar un evento, no una pausa fija
            while(true){
                String mensaje = clienteMonitor.receiveMessage();
                if (mensaje == null) {
                    throw new IOException("El monitor ha cerrado la conexión");
                }
                if ("SALUD".equals(mensaje)) {
                    // Sin cambios de clave; responde con el estado real de salud
                } else if (mensaje.startsWith("CLAVE#")) {
                    String nuevaClave = mensaje.substring("CLAVE#".length());
                    if (esClaveValida(nuevaClave)) {
                        claveAES = nuevaClave;
                        log("Clave AES recibida del Monitor");
                        if (!recuperacionEjecutada && !regando) {
                            recuperacionEjecutada = true;
                            comprobarYRecuperarRiegoPendiente();
                        }
                    } else {
                        log("Mensaje CLAVE# ignorado: formato de clave no válido");
                    }
                } else if ("SIN_CLAVE".equals(mensaje)) {
                    log("Claves revocadas (SIN_CLAVE): el Engine deja de cifrar hasta recibir nueva clave");
                    if (regando) {
                        // Detiene el riego todavía con la clave vieja para que el FIN salga cifrado
                        detenerRiego("CENTRAL");
                    }
                    claveAES = null;
                } else {
                    log("Mensaje desconocido recibido del Monitor: " + mensaje);
                }

                // Siempre responde con el estado real de salud (OK/KO) para no ocultar una avería
                clienteMonitor.sendMessage(averiado ? "KO" : "OK");
            }
        }catch(IOException e){
            log("ESTACIÓN AVERIADA: sin conexión con el Monitor (" + e.getMessage() + "). Reintentando en 3s...");
        }finally{
            monitorConectado = false;
            if(regando){
                detenerRiego("MONITOR_DESCONECTADO");
            }
            if(clienteMonitor!=null){
                clienteMonitor.disconnect();
            }
            if(!scheduler.isShutdown()){
                scheduler.schedule(this::saludMonitor, 3, TimeUnit.SECONDS);
            }
        }
    }
    private void iniciarEscuchaKafka(){
        log("Iniciando consumidor de kafka para idWS: "+ idWS);
        kafkaManager.iniciarConsumidor(idWS, (clave, orden) -> {
            log("Orden recibida desde central: "+ orden);
            procesarOrden(orden);
        });
    }

    private void procesarOrden(String orden){
        String[] partes = orden.split("#");
        String accion = partes[0];
        //Verificamos que el mensaje para la estación, comprobando el formato
        if (partes.length > 1 && !partes[1].equals(this.idWS) && !"ALL".equals(partes[1])) {
            return;
        }
        switch(accion){
            case "INICIAR":
                //Formato: INICIAR#WS-03#FO-12#60
                if(!bloqueada){
                    String idFO;
                    if(partes.length > 2){
                        idFO=partes[2];
                    }
                    else{
                        idFO = "DESCONOCIDO";
                    }
                    int duracion = 60;
                    if(partes.length > 3){
                        try {
                            duracion = Integer.parseInt(partes[3]);
                        } catch (NumberFormatException e) {
                            log("Error al parsear duración, se usará 60s por defecto.");
                        }
                    }
                    iniciarRiego(duracion, idFO);
                }
                break;
            case "PARAR":
                // Formato: PARAR#WS-03#FUGA
                String motivo;
                if(partes.length>2){
                    motivo = partes[2];
                }
                else{
                    motivo="CENTRAL";
                }
                detenerRiego(motivo);
                break;
            case "BLOQUEAR":
                //Formato: BLOQUEAR#WS-03
                bloqueada = true;
                detenerRiego("BLOQUEO");
                break;
            case "ACTIVAR":
                //Formato: ACTIVAR#WS-03
                bloqueada = false;
                log("Estación desbloqueada y lista");
                break;
            default:
                log("Orden desconocida recibida por Kafka: " + orden);
        }
    }

    private synchronized void iniciarRiego(int duracionSegundos, String idFO){
        if (claveActiva() == null) {
            log("Petición de riego rechazada: no hay clave AES activa");
            return;
        }
        if(!monitorConectado || averiado || regando || bloqueada){
            log("Petición de riego ignorada. Monitor conectado: " + monitorConectado + ", Averiado: " + averiado + ", BLoqueada: " + bloqueada);
            return;
        }
        regando = true;
        tiempoRestanteSegundos = duracionSegundos;
        duracionTotalSegundos = duracionSegundos;
        volumenAcumuladoLitros = 0.0;
        operarioActual = idFO;
        String timestamp = java.time.LocalDateTime.now().withNano(0).toString();
        //Formato: INICIO#WS-03#FO-12#2026-10-31T12:04:32
        String mensajeInicio = String.format("INICIO#%s#%s#%s", idWS, idFO, timestamp);

        log("Abirendo electroválvula. Riego iniciado por "+ duracionSegundos + " segs (Operario: " + idFO + ")");
        kafkaManager.enviarMensaje(Topics.INICIO_RIEGO, mensajeInicio);
        guardarEstadoRiegoLocal();
        tareaTelemetria = scheduler.scheduleAtFixedRate(this::emitirTelemetria, 1, 1, TimeUnit.SECONDS);
    }

    private synchronized void emitirTelemetria(){
        if(!regando){
        return;
        }

        if(averiado){
            detenerRiego("FUGA");
            return;
        }

        if(!monitorConectado){
            detenerRiego("CENTRAL");
            return;
        }
        volumenAcumuladoLitros = volumenAcumuladoLitros + (caudalLitrosMin/60.0);
        tiempoRestanteSegundos--;
        guardarEstadoRiegoLocal();
        // Formato: TELEMETRIA#WS-03#12.4#186.0 (Locale.US para el punto decimal)
        String telemetria = String.format(java.util.Locale.US, "TELEMETRIA#%s#%.1f#%.1f",
            idWS, caudalLitrosMin, volumenAcumuladoLitros);
        log("Regando... Operario: " + operarioActual + ", WS: " + idWS + ", Caudal: " + caudalLitrosMin + " L/min, Volumen acumulado: " 
            + volumenAcumuladoLitros + " L, Tiempo restante: " + tiempoRestanteSegundos + " segs");
        kafkaManager.enviarMensaje(Topics.ESTADO_RIEGO_WS, telemetria);
        if(tiempoRestanteSegundos <=0){
            detenerRiego("TIEMPO");
        }
    }

    private synchronized void detenerRiego(String motivo){
        if(!regando){
            return;
        }
        regando = false;
        if(tareaTelemetria!=null){
            tareaTelemetria.cancel(false);
        }
        int duracionReal = duracionTotalSegundos - Math.max(0, tiempoRestanteSegundos);
        
        //Formato: FIN#WS-03#TIEMPO#620.0#60
        String mensajeFin = String.format(java.util.Locale.US, "FIN#%s#%s#%.1f#%d", 
            idWS, motivo, volumenAcumuladoLitros, duracionReal);
        
        log("Cerrando electroválvula. Riego detenido. Motivo: "+ motivo + "-> Mensaje enviado: " + mensajeFin);
        kafkaManager.enviarMensaje(Topics.FIN_RIEGO, mensajeFin);
        borrarEstadoRiegoLocal();
    }

    private void guardarEstadoRiegoLocal(){
        String nombreArchivo = "riego_pendiente_" + (idWS != null ? idWS : "WS") + ".txt";
        File archivo = new File(nombreArchivo);
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(archivo))) {
            int duracionReal = duracionTotalSegundos - Math.max(0, tiempoRestanteSegundos);
            String contenido = String.format(java.util.Locale.US, "%s#%.1f#%d#%s", 
                idWS != null ? idWS : "WS", volumenAcumuladoLitros, duracionReal, operarioActual);
            writer.write(contenido);
        } catch (IOException e) {
            log("Error guardando estado local de riego: " + e.getMessage());
        }
    }

    private void borrarEstadoRiegoLocal(){
        String nombreArchivo = "riego_pendiente_" + (idWS != null ? idWS : "WS") + ".txt";
        File archivo = new File(nombreArchivo);
        if (archivo.exists()) {
            archivo.delete();
        }
    }

    private void comprobarYRecuperarRiegoPendiente(){
        String nombreArchivo = "riego_pendiente_" + (idWS != null ? idWS : "WS") + ".txt";
        File archivo = new File(nombreArchivo);
        if(archivo.exists()){
            try (BufferedReader reader = new BufferedReader(new FileReader(archivo))) {
                String linea = reader.readLine();
                if (linea != null && !linea.isBlank()) {
                    String[] partes = linea.split("#");
                    if (partes.length >= 3) {
                        String id = partes[0];
                        double volumen = Double.parseDouble(partes[1]);
                        int duracion = Integer.parseInt(partes[2]);
                        
                        String mensajeFin = String.format(java.util.Locale.US, "FIN#%s#FUGA#%.1f#%d", id, volumen, duracion);
                        log("[RECUPERACIÓN] Riego previo a medias detectado por caída del Engine. Enviando estado final por FUGA: " + mensajeFin);
                        kafkaManager.enviarMensaje(Topics.FIN_RIEGO, mensajeFin);
                    }
                }
            } catch (Exception e) {
                log("Error al recuperar estado de riego pendiente: " + e.getMessage());
            } finally {
                archivo.delete();
            }
        }
    }

    private void log(String mensaje){
        System.out.println("[" + LocalTime.now().withNano(0) + "] [ENGINE]" + mensaje);
    }
    public void detener(){
        log("Apagando Engine...");
        if(scheduler != null && !scheduler.isShutdown()){
            scheduler.shutdown();
        }
        if(kafkaManager != null){
            kafkaManager.detener();
        }
    }

    public void iniciarRiegoManual(int duracionSegundos){
        if (claveActiva() == null) {
            log("Solicitud manual rechazada: no hay clave AES activa");
            return;
        }
        if (idWS == null) {
            log("Solicitud manual rechazada: aún no se ha recibido IDWS del Monitor");
            return;
        }
        if (duracionSegundos <= 0) {
            log("Solicitud manual rechazada: la duración debe ser mayor que 0");
            return;
        }
        log("Procesando SOLICITUD#MANUAL localmente...");
        String mensaje = String.format("SOLICITUD#MANUAL#%s#%d", idWS, duracionSegundos);
        kafkaManager.enviarMensaje(Topics.SOLICITAR_RIEGO, mensaje);
    }

    public void detenerRiegoManual(){
        log("Procesando parada manual...");
        detenerRiego("MANUAL");
    }
}
