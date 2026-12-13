package wm.central;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import wm.common.kafka.Topics;
import wm.common.security.Cifrado;
import wm.common.security.MensajeNoComprensibleException;

/**
 * Parte Kafka de la Central: el flujo de riego completo.
 *
 * Lee:     solicitarRiego, inicioRiego, estadoRiegoWS, finRiego
 * Publica: ordenesRiego, riegoPasosAutorizacion, estadoRiegoFO, resumenRiego, fugaRiego, estadoGlobalWS
 *
 * Flujo (protocolo, flujo 1):
 *   SOLICITUD -> PASO RECIBIDA, VALIDANDO -> (validar FO y WS) -> DENEGADA, o bien
 *   INICIAR a la WS + PASO ESPERANDO_WS -> INICIO de la WS -> REGANDO + PASO AUTORIZADA
 *   -> TELEMETRIA cada segundo (se reenvía al FO) -> FIN -> RESUMEN al FO + riego guardado en BD.
 *
 * Todos los mensajes se procesan en UN único hilo (el del consumidor), así que dos peticiones
 * para la misma WS nunca se validan a la vez.
 *
 * Cifrado (R2, diseño §7). Lo que va entre la Central y una WS viaja cifrado con la clave AES de
 * esa WS (la que recibió su Monitor en el AUTH y él pasó a su Engine):
 *  - Las órdenes (ordenesRiego) salen cifradas: publicarOrden().
 *  - Todo mensaje que entra pasa por abrirMensaje(), que lo descifra y decide si se acepta.
 * La clave del record de Kafka (idWS) va en claro: dice con qué clave hay que descifrar.
 * Lo que va a los FO no se cifra (los FO no tienen clave: el enunciado pide cifrar Central <-> WS).
 */
public class KafkaCentralManager {
    //Si la WS no confirma con INICIO en este tiempo, el riego se deniega
    private static final int TIMEOUT_INICIO_S = 5;
    //Una SOLICITUD (o un INICIO) más antiguo que esto se publicó con la Central caída
    private static final long ANTIGUEDAD_MAX_SOLICITUD_MS = 10_000;
    //Tras resolverse una fuga con un riego sin cerrar, tiempo que se espera el FIN del Engine
    private static final int MARGEN_FIN_TRAS_FUGA_S = 5;

    private final String broker;
    private final RegistroEstaciones registro;
    private final BaseDatos bd;
    //Solicitudes, autorizaciones, denegaciones, inicios y fines de riego, y mensajes descartados
    private final Auditoria auditoria;
    private KafkaProducer<String, String> producer;
    private KafkaConsumer<String, String> consumer;
    private volatile boolean running = true;

    //Riegos en marcha o pendientes de confirmar: idWS -> solicitante (FO-xx, MANUAL o CENTRAL)
    private final Map<String, String> regandoOperarios = new ConcurrentHashMap<>();
    //WS a las que se ha enviado INICIAR y aún no han respondido con INICIO
    private final Set<String> pendientesInicio = ConcurrentHashMap.newKeySet();
    //Riego en curso de cada WS: idWS -> id del riego en la BD
    private final Map<String, Long> riegosBD = new ConcurrentHashMap<>();
    //Hora de inicio de cada riego (para calcular la duración si la Central lo cierra ella misma)
    private final Map<String, LocalDateTime> iniciosRiego = new ConcurrentHashMap<>();
    //Riegos cuyo operario ya ha recibido el aviso de fuga (para no avisarle dos veces)
    private final Set<String> fugasAvisadas = ConcurrentHashMap.newKeySet();
    //Problema de comunicación actual con cada WS (SIN_CLAVE o MENSAJES_NO_COMPRENSIBLES). Sirve
    //para avisar solo cuando CAMBIA: si no, un Engine con la clave mal avisaría una vez por segundo
    private final Map<String, String> problemasWS = new ConcurrentHashMap<>();
    //Última IP de cada FO (la trae su SOLICITUD), para la auditoría de los pasos de su riego
    private final Map<String, String> ipsFO = new ConcurrentHashMap<>();
    //Riegos pedidos desde la propia Central (panel o ventana). No pasan por Kafka: se procesan en
    //el hilo del consumidor, como el resto de solicitudes (ver solicitarDesdeCentral)
    private final Queue<String> solicitudesCentral = new ConcurrentLinkedQueue<>();

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    public KafkaCentralManager(String broker, RegistroEstaciones registro, BaseDatos bd, Auditoria auditoria){
        this.broker=broker;
        this.registro=registro;
        this.bd = bd;
        this.auditoria = auditoria;
        initProducer();
    }

    private void initProducer(){
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        //Si Kafka cae, no bloquear los hilos de la Central más de 3 s en un send()
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 3000);
        this.producer = new KafkaProducer<>(props);
    }

    public void publicarEvento(String topic, String key, String valor){
        producer.send(new ProducerRecord<>(topic, key, valor), (meta, error) -> {
            if (error != null) {
                log("No se ha podido publicar en " + topic + ": " + error.getMessage());
            }
        });
    }

    /**
     * Publica una orden para una WS (INICIAR, PARAR, BLOQUEAR, ACTIVAR) cifrada con su clave.
     * Si la WS no tiene clave (revocada, o nunca autenticada), la orden NO se envía: el Engine no
     * podría leerla y, si fuera en claro, cualquiera podría inventarse órdenes. Se registra.
     * @return true si se ha enviado
     */
    public boolean publicarOrden(String idWS, String orden){
        Estacion est = registro.getEstacion(idWS);
        return publicarOrden(idWS, orden, est != null ? est.getClaveAes() : null);
    }

    /**
     * Igual, pero con una clave concreta. Lo usa la revocación: el BLOQUEAR tiene que ir cifrado
     * con la clave ANTIGUA (la única que tiene el Engine), que en ese momento ya se ha quitado de
     * la estación.
     */
    boolean publicarOrden(String idWS, String orden, String clave){
        if(clave == null){
            String codigo = orden.split("#", 2)[0];
            log("Orden " + codigo + " para " + idWS + " NO enviada: la estación no tiene clave");
            auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.ERROR, Auditoria.Resultado.KO,
                    "Orden " + codigo + " para " + idWS + " no enviada: la estación no tiene clave (revocada o sin autenticar)");
            return false;
        }
        publicarEvento(Topics.ORDENES_RIEGO, idWS, Cifrado.cifrar(orden, clave));
        return true;
    }

    /**
     * Riego pedido desde la Central (panel o ventana): SOLICITUD#CENTRAL#idWS#duracion.
     *
     * En la R1 la Central se lo enviaba a sí misma por Kafka, en claro. En la R2 eso sería un
     * agujero: cualquiera con acceso a Kafka podría publicar "SOLICITUD#CENTRAL#..." y hacerse pasar
     * por la Central (por eso en claro solo se aceptan FO). Ahora se deja en una cola que el hilo
     * del consumidor vacía en cada vuelta (cada 300 ms como mucho): misma validación, mismo hilo
     * (sigue sin haber dos solicitudes validándose a la vez) y sin pasar por Kafka.
     */
    public void solicitarDesdeCentral(String idWS, int duracionS){
        solicitudesCentral.add("SOLICITUD#CENTRAL#" + idWS + "#" + duracionS);
    }

    /**
     * ESTADO_WS#idWS#ubicacion#estado en estadoGlobalWS (en cada cambio y cada 5 s).
     */
    public void publicarEstado(Estacion est){
        publicarEvento(Topics.ESTADO_GLOBAL_WS, est.getId(),
            "ESTADO_WS#" + est.getId() + "#" + est.getUbicacion() + "#" + est.getEstado().name());
    }

    public void iniciarEscucha(){
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker);
        //group.id fijo (protocolo): si la Central se reinicia, sigue donde lo dejó y procesa los
        //FIN que llegaron mientras estaba caída (las SOLICITUD viejas se rechazan por antigüedad)
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "central");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        //Si la Central se cae de golpe, Kafka tarda session.timeout.ms en dar por muerto al consumidor
        //anterior, y mientras tanto la Central reiniciada no recibe nada. Por defecto son 45 s;
        //6 s es el mínimo que admite el broker
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 6000);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 2000);

        this.consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Arrays.asList(
            Topics.SOLICITAR_RIEGO,
            Topics.INICIO_RIEGO,
            Topics.ESTADO_RIEGO_WS,
            Topics.FIN_RIEGO
        ));
        Thread hilo = new Thread(() -> {
            try{
                while(running){
                    ConsumerRecords<String,String> records = consumer.poll(Duration.ofMillis(300));
                    for(ConsumerRecord<String,String> record: records){
                        //Un mensaje mal formado se descarta y se registra: nunca tumba el consumidor
                        try {
                            procesarMensaje(record);
                        } catch (RuntimeException e) {
                            log("Mensaje descartado en " + record.topic() + " ('" + record.value() + "'): " + e);
                            auditarDescartado(record.topic(), record.value(), e.getClass().getSimpleName());
                        }
                    }
                    //Solicitudes de la propia Central, en este mismo hilo
                    String solicitud;
                    while((solicitud = solicitudesCentral.poll()) != null){
                        try {
                            procesarSolicitudRiego(solicitud, System.currentTimeMillis());
                        } catch (RuntimeException e) {
                            log("Solicitud de la Central descartada ('" + solicitud + "'): " + e);
                        }
                    }
                }
            }catch(Exception e){
                if(running){
                    log("Error en el consumidor: " + e.getMessage());
                }
            }finally{
                consumer.close();
            }
        }, "central-kafka-listener");
        hilo.start();
    }

    private void procesarMensaje(ConsumerRecord<String,String> record){
        //Descifrado y reglas de §7: si no se acepta, ya está registrado por qué
        String mensaje = abrirMensaje(record);
        if(mensaje == null){
            return;
        }
        switch(record.topic()){
            case Topics.SOLICITAR_RIEGO -> procesarSolicitudRiego(mensaje, record.timestamp());
            case Topics.INICIO_RIEGO -> procesarInicioRiego(mensaje, record.timestamp());
            case Topics.ESTADO_RIEGO_WS -> procesarTelemetriaWS(mensaje);
            case Topics.FIN_RIEGO -> procesarFinRiego(mensaje);
        }
    }

    /**
     * El "portero" de todo lo que llega por Kafka (diseño §7). Devuelve el mensaje en claro si se
     * acepta, o null si se descarta (y deja registrado por qué).
     *
     *  1. solicitarRiego en claro: solo si lo pide un operario (FO-xx). Los FO no tienen clave.
     *     Un MANUAL (o un CENTRAL) en claro es alguien haciéndose pasar por una WS (o por la
     *     Central): se rechaza.
     *  2. inicioRiego, estadoRiegoWS y finRiego en claro: se rechazan. Solo las WS envían en esos
     *     topics, y las WS siempre cifran.
     *  3. Cifrado: la clave del record (idWS) dice de qué estación es y, por tanto, con qué clave se
     *     descifra. Si la WS no tiene clave, o no se puede descifrar (otra clave o mensaje alterado:
     *     el tag GCM falla), se ignora y se avisa SOLO al cambiar de situación.
     *  4. Descifrado, el mensaje tiene que hablar de la misma WS cuya clave lo ha abierto: si no,
     *     una WS podría usar SU clave para enviar mensajes en nombre de OTRA.
     */
    private String abrirMensaje(ConsumerRecord<String,String> record){
        String topic = record.topic();
        String valor = record.value();
        String idWS = record.key();
        if(valor == null){
            return null;
        }

        if(!Cifrado.estaCifrado(valor)){
            //1) y 2): en claro solo se admite la SOLICITUD de un FO
            String[] partes = valor.split("#", -1);
            if(topic.equals(Topics.SOLICITAR_RIEGO) && partes.length > 1 && esIdFO(partes[1])){
                return valor;
            }
            String quien = topic.equals(Topics.SOLICITAR_RIEGO) && partes.length > 1 ? partes[1] : idWS;
            log("Mensaje SIN CIFRAR en " + topic + " (dice venir de " + quien + "): rechazado");
            auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.ERROR, Auditoria.Resultado.KO,
                    "Mensaje sin cifrar en " + topic + " que dice venir de " + quien
                    + ": rechazado (solo los FO pueden enviar en claro; posible suplantación)");
            return null;
        }

        //3) ¿De qué estación es? La clave del record
        Estacion est = idWS != null ? registro.getEstacion(idWS) : null;
        if(est == null){
            log("Mensaje cifrado en " + topic + " de una estación desconocida (" + idWS + "): descartado");
            auditarDescartado(topic, valor, "estación desconocida o no registrada (" + idWS + ")");
            return null;
        }
        String clave = est.getClaveAes();
        if(clave == null){
            problemaComunicacion(idWS, "SIN_CLAVE",
                    "Mensajes de " + idWS + " ignorados: la estación no tiene clave (revocada o sin autenticar)");
            return null;
        }
        String texto;
        try {
            texto = Cifrado.descifrar(valor, clave);
        } catch (MensajeNoComprensibleException e) {
            problemaComunicacion(idWS, "MENSAJES_NO_COMPRENSIBLES",
                    "Imposible conectar con WS " + idWS + ". Mensajes no comprensibles. (" + e.getMessage() + ")");
            return null;
        }

        //4) ¿Habla de la WS cuya clave lo ha descifrado? En solicitarRiego, además, tiene que ser MANUAL
        String[] partes = texto.split("#", -1);
        String idEnMensaje;
        if(topic.equals(Topics.SOLICITAR_RIEGO)){
            idEnMensaje = partes.length > 2 && partes[1].equals("MANUAL") ? partes[2] : null;
        } else {
            idEnMensaje = partes.length > 1 ? partes[1] : null;
        }
        if(!idWS.equals(idEnMensaje)){
            log("Mensaje de " + idWS + " en " + topic + " que habla de otra estación o no es MANUAL: rechazado");
            auditoria.registrar(idWS, est.getIp(), Auditoria.Accion.ERROR, Auditoria.Resultado.KO,
                    "Mensaje cifrado con la clave de " + idWS + " en " + topic + " que no es suyo (código "
                    + partes[0] + "): rechazado");
            return null;
        }

        comunicacionCorrecta(idWS);
        return texto;
    }

    /**
     * Hay un problema de comunicación con una WS. Solo se avisa (log, panel y auditoría) si es
     * distinto del que ya tenía: un Engine con la clave mal envía telemetría cada segundo y no
     * queremos un aviso por segundo.
     */
    private void problemaComunicacion(String idWS, String tipo, String texto){
        String anterior = problemasWS.put(idWS, tipo);
        if(tipo.equals(anterior)){
            return;
        }
        log(texto);
        Estacion est = registro.getEstacion(idWS);
        if(tipo.equals("MENSAJES_NO_COMPRENSIBLES")){
            registro.marcarError(idWS, tipo);
            auditoria.registrar(idWS, est != null ? est.getIp() : null, Auditoria.Accion.ERROR_DESCIFRADO,
                    Auditoria.Resultado.ERROR, texto);
        } else {
            auditoria.registrar(idWS, est != null ? est.getIp() : null, Auditoria.Accion.ERROR_DESCIFRADO,
                    Auditoria.Resultado.KO, texto);
        }
    }

    /**
     * Ha llegado un mensaje de la WS que se ha podido descifrar. Si antes había un problema, se
     * avisa de que se ha arreglado (diseño §7: "comunicación restablecida").
     */
    private void comunicacionCorrecta(String idWS){
        String anterior = problemasWS.remove(idWS);
        if(anterior == null){
            return;
        }
        log("WS " + idWS + ": comunicación restablecida");
        registro.marcarError(idWS, null);
        Estacion est = registro.getEstacion(idWS);
        auditoria.registrar(idWS, est != null ? est.getIp() : null, Auditoria.Accion.ERROR_DESCIFRADO,
                Auditoria.Resultado.INFO, "Comunicación restablecida (antes: " + anterior + ")");
    }

    /**
     * SOLICITUD#solicitante#idWS#duracion[#ipFO]
     *   solicitante = FO-xx (en claro, con su IP desde la R2), MANUAL (cifrado) o CENTRAL (interna)
     * Se aceptan 4 campos (un FO de la R1, MANUAL o CENTRAL) o 5 (un FO con su IP).
     */
    private void procesarSolicitudRiego(String mensaje, long timestamp){
        String[] partes = mensaje.split("#", -1);
        if((partes.length != 4 && partes.length != 5) || !partes[0].equals("SOLICITUD")
                || (partes.length == 5 && !esIdFO(partes[1]))){
            log("SOLICITUD con formato incorrecto, descartada: '" + mensaje + "'");
            auditarDescartado(Topics.SOLICITAR_RIEGO, mensaje, "formato incorrecto");
            return;
        }
        String solicitante = partes[1];
        String idWS = partes[2];
        //IP del FO: Kafka no dice quién publica, así que el FO la pone en el mensaje (D10).
        //La valida Auditoria (si no parece una IP, no se guarda)
        if(partes.length == 5){
            ipsFO.put(solicitante, partes[4]);
        }
        log("Solicitud de riego de " + solicitante + " para " + idWS + " (" + partes[3] + " s)");
        auditoria.registrar(actorDe(solicitante, idWS), ipDe(solicitante, idWS), Auditoria.Accion.SOLICITUD_RIEGO,
                Auditoria.Resultado.INFO, "Pide regar " + idWS + " durante " + partes[3] + " s"
                + ("MANUAL".equals(solicitante) ? " (menú de la estación)" : ""));
        paso(solicitante, idWS, "RECIBIDA", "");

        //Publicada mientras la Central estaba caída: no se admiten peticiones nuevas (guía)
        if(System.currentTimeMillis() - timestamp > ANTIGUEDAD_MAX_SOLICITUD_MS){
            paso(solicitante, idWS, "DENEGADA", "WM_Central no estaba disponible");
            return;
        }

        paso(solicitante, idWS, "VALIDANDO", "");
        int duracion;
        try {
            duracion = Integer.parseInt(partes[3]);
        } catch (NumberFormatException e) {
            duracion = -1;
        }
        String motivo = duracion <= 0 ? "Duración no válida" : validar(solicitante, idWS);
        if(motivo != null){
            paso(solicitante, idWS, "DENEGADA", motivo);
            return;
        }

        //Todo correcto: reservar la WS, enviar la orden (cifrada) y esperar su INICIO
        regandoOperarios.put(idWS, solicitante);
        pendientesInicio.add(idWS);
        if(!publicarOrden(idWS, "INICIAR#" + idWS + "#" + solicitante + "#" + duracion)){
            //Sin clave no se le puede ordenar nada: se deniega ya, sin esperar los 5 s
            pendientesInicio.remove(idWS);
            regandoOperarios.remove(idWS);
            paso(solicitante, idWS, "DENEGADA", "No hay comunicación segura con la estación");
            return;
        }
        paso(solicitante, idWS, "ESPERANDO_WS", "");

        scheduler.schedule(()->{
            //remove devuelve true solo si seguía pendiente (no ha llegado INICIO)
            if(pendientesInicio.remove(idWS)){
                regandoOperarios.remove(idWS);
                paso(solicitante, idWS, "DENEGADA", "La estación no ha respondido");
            }
        }, TIMEOUT_INICIO_S, TimeUnit.SECONDS);
    }

    /**
     * Comprueba si se puede regar. Devuelve null si todo está bien, o el motivo de la denegación.
     */
    private String validar(String solicitante, String idWS){
        if(esOperario(solicitante) && !bd.existeOperario(solicitante)){
            return "Operario no registrado";
        }
        Estacion est = registro.getEstacion(idWS);
        if(est == null){
            return "Estación no registrada";
        }
        if(regandoOperarios.containsKey(idWS)){
            return "La estación ya está ocupada";
        }
        return switch(est.getEstado()){
            case DISPONIBLE -> null;
            case REGANDO -> "La estación ya está regando";
            case FUGA -> "La estación tiene una fuga";
            case FUERA_SERVICIO -> motivoFueraServicio(est);
            case DESCONECTADA -> "La estación está desconectada";
        };
    }

    /**
     * "La estación está fuera de servicio (claves revocadas, alerta meteorológica)": el operario
     * sabe por qué, y si es el clima ya sabe que no tiene sentido insistir.
     */
    private static String motivoFueraServicio(Estacion est){
        StringBuilder motivo = new StringBuilder("La estación está fuera de servicio");
        if(!est.getCausas().isEmpty()){
            motivo.append(" (");
            boolean primera = true;
            for(Estacion.Causa causa : est.getCausas()){
                motivo.append(primera ? "" : ", ").append(causa.getDescripcion());
                primera = false;
            }
            motivo.append(')');
        }
        return motivo.toString();
    }

    /**
     * INICIO#idWS#solicitante#fechaHora: la WS ha abierto la electroválvula.
     */
    private void procesarInicioRiego(String mensaje, long timestamp){
        String[] partes = mensaje.split("#", -1);
        if(partes.length != 4 || !partes[0].equals("INICIO")){
            log("INICIO con formato incorrecto, descartado: '" + mensaje + "'");
            auditarDescartado(Topics.INICIO_RIEGO, mensaje, "formato incorrecto");
            return;
        }
        String idWS = partes[1];
        //INICIO antiguo que se lee al reiniciar la Central: ese riego ya está guardado en la BD (o
        //acabó). No se ordena PARAR: la guía dice que las WS siguen regando aunque caiga la Central
        if(System.currentTimeMillis() - timestamp > ANTIGUEDAD_MAX_SOLICITUD_MS){
            log("INICIO antiguo de " + idWS + " (de antes de arrancar la Central): se ignora");
            return;
        }
        String solicitante = regandoOperarios.get(idWS);
        //Llega tarde (ya se denegó por timeout) o nadie lo pidió: la Central manda parar
        if(!pendientesInicio.remove(idWS) || solicitante == null){
            log("INICIO inesperado de " + idWS + ": se ordena PARAR");
            publicarOrden(idWS, "PARAR#" + idWS + "#CENTRAL");
            auditoria.registrar(idWS, ipDe(idWS), Auditoria.Accion.INICIO_RIEGO, Auditoria.Resultado.KO,
                    "INICIO que nadie ha pedido o que llega tarde: se ordena PARAR");
            return;
        }
        //Entre la orden y el INICIO le puede haber entrado una fuga o un bloqueo
        if(!registro.iniciarRiego(idWS, solicitante)){
            log(idWS + " ya no está disponible al confirmar el inicio: se ordena PARAR");
            regandoOperarios.remove(idWS);
            publicarOrden(idWS, "PARAR#" + idWS + "#CENTRAL");
            paso(solicitante, idWS, "DENEGADA", "La estación ha dejado de estar disponible");
            return;
        }
        iniciosRiego.put(idWS, LocalDateTime.now());
        long idRiego = bd.iniciarRiego(idWS, solicitante, partes[3]);
        if(idRiego > 0){
            riegosBD.put(idWS, idRiego);
        }
        auditoria.registrar(idWS, ipDe(idWS), Auditoria.Accion.INICIO_RIEGO, Auditoria.Resultado.OK,
                "Electroválvula abierta (riego pedido por " + solicitante + ")");
        paso(solicitante, idWS, "AUTORIZADA", "");
    }

    /**
     * TELEMETRIA#idWS#caudal#volumen: se muestra en el panel y se reenvía al FO como
     * TELEMETRIA#idFO#idWS#caudal#volumen.
     */
    private void procesarTelemetriaWS(String mensaje){
        String[] partes = mensaje.split("#", -1);
        if(partes.length != 4 || !partes[0].equals("TELEMETRIA")){
            log("TELEMETRIA con formato incorrecto, descartada: '" + mensaje + "'");
            auditarDescartado(Topics.ESTADO_RIEGO_WS, mensaje, "formato incorrecto");
            return;
        }
        String idWS = partes[1];
        String solicitante = solicitanteDe(idWS);
        //Tras un reinicio de la Central, la WS se autentica como DISPONIBLE aunque siga regando:
        //si la BD dice que tiene un riego abierto, se vuelve a mostrar como REGANDO
        Estacion est = registro.getEstacion(idWS);
        if(solicitante != null && est != null && est.getEstado() == wm.common.protocol.EstadoWS.DISPONIBLE){
            registro.iniciarRiego(idWS, solicitante);
        }
        registro.actualizarTelemetria(idWS, Double.parseDouble(partes[2]), Double.parseDouble(partes[3]));
        if(esOperario(solicitante)){
            publicarEvento(Topics.ESTADO_RIEGO_FO, solicitante,
                "TELEMETRIA#" + solicitante + "#" + idWS + "#" + partes[2] + "#" + partes[3]);
        }
    }

    /**
     * FIN#idWS#motivo#volumenTotal#duracion
     */
    private void procesarFinRiego(String mensaje){
        String[] partes = mensaje.split("#", -1);
        if(partes.length != 5 || !partes[0].equals("FIN")){
            log("FIN con formato incorrecto, descartado: '" + mensaje + "'");
            auditarDescartado(Topics.FIN_RIEGO, mensaje, "formato incorrecto");
            return;
        }
        cerrarRiego(partes[1], partes[2], Double.parseDouble(partes[3]), Integer.parseInt(partes[4]));
    }

    /**
     * Cierra un riego: lo guarda en la BD, envía el RESUMEN al operario y devuelve la WS a su estado.
     * RESUMEN#idFO#idWS#volumenTotal#duracion#motivo
     */
    private void cerrarRiego(String idWS, String motivo, double volumen, int duracion){
        String solicitante = solicitanteDe(idWS);
        regandoOperarios.remove(idWS);
        pendientesInicio.remove(idWS);
        iniciosRiego.remove(idWS);
        boolean fugaYaAvisada = fugasAvisadas.remove(idWS);

        Long idRiego = riegosBD.remove(idWS);
        if(solicitante == null && idRiego == null){
            //Ese riego ya estaba cerrado (p. ej. la Central lo cerró al perder el Monitor y después
            //llega el FIN del Engine): no hay nada más que hacer
            log("FIN de " + idWS + " (motivo " + motivo + ") de un riego ya cerrado: se ignora");
            return;
        }
        if(idRiego != null){
            bd.finalizarRiego(idRiego, LocalDateTime.now().withNano(0).toString(), duracion, volumen, motivo);
        }

        String volumenTxt = String.format(Locale.ROOT, "%.1f", volumen);
        log("Fin de riego en " + idWS + " (" + solicitante + "): " + volumenTxt + " L en " + duracion + " s, motivo " + motivo);
        auditoria.registrar(idWS, ipDe(idWS), Auditoria.Accion.FIN_RIEGO, Auditoria.Resultado.INFO,
                volumenTxt + " L en " + duracion + " s, motivo " + motivo + " (pedido por " + solicitante + ")");
        boolean porFuga = motivo.equals("FUGA");
        if(esOperario(solicitante)){
            //El Engine puede cortar el riego por la avería antes de que llegue el aviso del Monitor:
            //el operario recibe igualmente el aviso de fuga antes de su resumen
            if(porFuga && !fugaYaAvisada){
                publicarEvento(Topics.FUGA_RIEGO, solicitante, "FUGA#" + solicitante + "#" + idWS + "#" + volumenTxt);
            }
            publicarEvento(Topics.RESUMEN_RIEGO, solicitante,
                "RESUMEN#" + solicitante + "#" + idWS + "#" + volumenTxt + "#" + duracion + "#" + motivo);
        }
        registro.finalizarRiego(idWS, porFuga, volumen);
    }

    /**
     * Llamado por el registro cuando el Monitor avisa de una fuga.
     * Riego en curso: PARAR#idWS#FUGA y FUGA#idFO#idWS#volumen (el Engine responderá con FIN -> RESUMEN).
     * Riego pendiente de INICIO: se deniega.
     */
    public void alDetectarFuga(String idWS){
        String solicitante = regandoOperarios.get(idWS);
        if(solicitante == null){
            return;
        }
        publicarOrden(idWS, "PARAR#" + idWS + "#FUGA");
        if(pendientesInicio.remove(idWS)){
            regandoOperarios.remove(idWS);
            paso(solicitante, idWS, "DENEGADA", "La estación tiene una fuga");
            return;
        }
        if(esOperario(solicitante)){
            Estacion est = registro.getEstacion(idWS);
            double volumen = est != null ? est.getVolumen() : 0.0;
            publicarEvento(Topics.FUGA_RIEGO, solicitante,
                "FUGA#" + solicitante + "#" + idWS + "#" + String.format(Locale.ROOT, "%.1f", volumen));
            fugasAvisadas.add(idWS);
        }
    }

    /**
     * Llamado por el registro cuando se pierde el Monitor de una WS. Si estaba regando, la
     * Central cierra el riego con los últimos datos recibidos y motivo CENTRAL (flujo 5).
     */
    public void alDesconectarEstacion(String idWS){
        if(!tieneRiegoEnCurso(idWS)){
            //Sin riego, o aún no había empezado (el timeout de 5 s lo denegará)
            return;
        }
        cerrarConUltimosDatos(idWS, "CENTRAL");
    }

    /**
     * Llamado por el registro cuando el Monitor avisa de que la fuga se ha resuelto.
     * Si el riego sigue abierto es porque el Engine se cayó a mitad y nunca envió su FIN.
     * Se le da un margen para que, al recuperarse, envíe el estado final del riego (guía);
     * si no lo hace, la Central lo cierra con los últimos datos recibidos, avisa al FO con el
     * RESUMEN y la estación queda libre para nuevos riegos.
     */
    public void alResolverFuga(String idWS){
        if(!tieneRiegoEnCurso(idWS)){
            return;
        }
        log(idWS + ": fuga resuelta con un riego sin cerrar (el Engine pudo caerse). Esperando su FIN " + MARGEN_FIN_TRAS_FUGA_S + " s...");
        scheduler.schedule(() -> {
            if(tieneRiegoEnCurso(idWS)){
                log(idWS + ": el Engine no ha enviado el FIN, la Central cierra el riego con los últimos datos");
                cerrarConUltimosDatos(idWS, "FUGA");
            }
        }, MARGEN_FIN_TRAS_FUGA_S, TimeUnit.SECONDS);
    }

    /**
     * ¿Hay un riego ya empezado (con INICIO) en esta estación?
     */
    private boolean tieneRiegoEnCurso(String idWS){
        return regandoOperarios.containsKey(idWS) && !pendientesInicio.contains(idWS);
    }

    /**
     * Cierra el riego con lo último que se sabe: el volumen de la última telemetría y el tiempo
     * transcurrido desde el INICIO. Se usa cuando la WS ya no puede enviar su FIN.
     */
    private void cerrarConUltimosDatos(String idWS, String motivo){
        Estacion est = registro.getEstacion(idWS);
        double volumen = est != null ? est.getVolumen() : 0.0;
        LocalDateTime inicio = iniciosRiego.get(idWS);
        int duracion = inicio != null ? (int) Duration.between(inicio, LocalDateTime.now()).getSeconds() : 0;
        cerrarRiego(idWS, motivo, volumen, duracion);
    }

    /**
     * Quién pidió el riego en curso de una WS. Si la Central se ha reiniciado y no lo tiene en
     * memoria, lo busca en la BD (riego sin cerrar) para poder seguir avisando a su operario.
     */
    private String solicitanteDe(String idWS){
        String solicitante = regandoOperarios.get(idWS);
        if(solicitante == null){
            BaseDatos.RiegoAbierto abierto = bd.buscarRiegoAbierto(idWS);
            if(abierto != null){
                solicitante = abierto.solicitante();
                regandoOperarios.put(idWS, solicitante);
                riegosBD.put(idWS, abierto.id());
                //Hora de inicio guardada en la BD, para calcular la duración si hay que cerrarlo
                try {
                    iniciosRiego.putIfAbsent(idWS, LocalDateTime.parse(abierto.inicio()));
                } catch (RuntimeException e) {
                    //Fecha con otro formato: la duración se calculará como 0
                }
            }
        }
        return solicitante;
    }

    /**
     * PASO#idFO#idWS#paso#detalle al operario (solo si lo pidió un FO) y al log de la Central.
     */
    private void paso(String solicitante, String idWS, String paso, String detalle){
        log(idWS + " (" + solicitante + "): " + paso + (detalle.isEmpty() ? "" : " - " + detalle));
        //Todas las autorizaciones y denegaciones pasan por aquí (también las de timeout o fuga):
        //auditando en este punto no se escapa ninguna
        if(paso.equals("AUTORIZADA")){
            auditoria.registrar(actorDe(solicitante, idWS), ipDe(solicitante, idWS), Auditoria.Accion.RIEGO_AUTORIZADO,
                    Auditoria.Resultado.OK, "Riego en " + idWS + " autorizado");
        } else if(paso.equals("DENEGADA")){
            auditoria.registrar(actorDe(solicitante, idWS), ipDe(solicitante, idWS), Auditoria.Accion.RIEGO_DENEGADO,
                    Auditoria.Resultado.KO, "Riego en " + idWS + " denegado: " + detalle);
        }
        if(esOperario(solicitante)){
            publicarEvento(Topics.RIEGO_PASOS_AUTORIZACION, solicitante,
                "PASO#" + solicitante + "#" + idWS + "#" + paso + "#" + detalle);
        }
    }

    /**
     * Quién aparece en la auditoría por un riego: el operario (FO-xx), la Central (CENTRAL) o,
     * si se pidió desde el menú de la propia estación (MANUAL), la estación.
     */
    private static String actorDe(String solicitante, String idWS){
        return "MANUAL".equals(solicitante) ? idWS : solicitante;
    }

    /**
     * IP para la auditoría de un riego: la del FO (la que puso en su SOLICITUD), la del Monitor de
     * la estación si lo pidió ella misma (MANUAL), o ninguna si lo pidió la Central.
     */
    private String ipDe(String solicitante, String idWS){
        if("MANUAL".equals(solicitante)){
            return ipDe(idWS);
        }
        return esIdFO(solicitante) ? ipsFO.get(solicitante) : null;
    }

    /**
     * ¿Es un id de operario (FO-01, FO-12...)?
     */
    private static boolean esIdFO(String id){
        return id != null && id.matches("FO-\\d+");
    }

    /**
     * IP del Monitor de una estación (la del socket), o null si no se conoce.
     */
    private String ipDe(String idWS){
        Estacion est = registro.getEstacion(idWS);
        return est != null ? est.getIp() : null;
    }

    /**
     * Un mensaje de Kafka que no se ha podido procesar. En la auditoría se guarda el topic y el
     * código del mensaje (lo que va antes del primer '#'), no el mensaje entero: puede ser
     * muy largo y, desde el bloque 6, irá cifrado.
     */
    private void auditarDescartado(String topic, String mensaje, String motivo){
        String codigo = mensaje == null ? "null" : mensaje.split("#", 2)[0];
        if(codigo.length() > 30){
            codigo = codigo.substring(0, 30) + "...";
        }
        auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.ERROR, Auditoria.Resultado.ERROR,
                "Mensaje descartado en " + topic + " (código " + codigo + "): " + motivo);
    }

    /**
     * MANUAL (menú de la estación) y CENTRAL no son operarios: no se les envían mensajes.
     */
    private static boolean esOperario(String solicitante){
        return solicitante != null && !solicitante.equals("MANUAL") && !solicitante.equals("CENTRAL");
    }

    public String getOperarioRegando(String idWS){
        return regandoOperarios.get(idWS);
    }

    public void detener(){
        running = false;
        scheduler.shutdown();
        if(producer != null){
            producer.close();
        }
    }

    private void log(String texto){
        //Sin caracteres de control: los mensajes de Kafka podrían traer saltos de línea y escribir
        //líneas falsas en el log
        System.out.println("[" + java.time.LocalTime.now().withNano(0) + "] [RIEGO] " + texto.replaceAll("\\p{Cntrl}", " "));
    }
}
