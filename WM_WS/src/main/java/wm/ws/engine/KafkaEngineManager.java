package wm.ws.engine;

import java.time.Duration;
import java.time.LocalTime;
import java.util.Collections;
import java.util.Properties;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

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
 * Gestiona la conexión de la WS con Kafka, aplicando cifrado AES-256-GCM en la salida
 * y descifrado autenticado en la entrada mediante {@link Cifrado}.
 */
public class KafkaEngineManager {
    private final String direccionKafka;
    private volatile String idWS;
    private KafkaProducer<String, String> producer;
    private KafkaConsumer<String, String> consumer;
    private volatile boolean running = true;
    /** Proveedor de la clave AES activa. */
    private volatile Supplier<String> proveedorClave;
    /** Estado previo de comprensión de órdenes de WM_Central (null, true o false). */
    private volatile Boolean comunicacionOk = null;
    /** Evita repetir el aviso al intentar enviar sin clave. */
    private volatile boolean avisoSinClaveEnvio = false;
    /** Evita repetir el aviso al ignorar órdenes sin clave. */
    private volatile boolean avisoSinClaveConsumo = false;
    /**
     * Inicializa el gestor de Kafka y crea el productor.
     * @param direccionKafka dirección del bróker en formato {@code IP:puerto}
     */
    public KafkaEngineManager(String direccionKafka){
        this.direccionKafka = direccionKafka;
        initProducer();
    }
    /**
     * Registra el proveedor que devuelve la clave AES activa en Base64 (o {@code null} si no hay).
     * @param proveedorClave función proveedora de la clave activa
     */
    public void setProveedorClave(Supplier<String> proveedorClave) {
        this.proveedorClave = proveedorClave;
    }
    /**
     * Inicia el hilo consumidor de órdenes en {@link Topics#ORDENES_RIEGO} para esta estación.
     * @param idWS               identificador de la estación
     * @param procesadorMensajes callback que recibe la clave del registro y la orden en claro
     */
    public void iniciarConsumidor(String idWS, BiConsumer<String, String> procesadorMensajes){
        this.idWS = idWS;
        initConsumer();
        Thread hiloConsumer = new Thread (()-> bucleConsumidor(procesadorMensajes), "kafka-consumer-" + idWS);
        hiloConsumer.start();
    }

    private void initProducer(){
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, direccionKafka);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        this.producer = new KafkaProducer<>(props);
    }
    private void initConsumer(){
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, direccionKafka);
        //Grupo nuevo en cada arranque: si el Engine se cae de golpe, el grupo anterior se queda con la
        //partición hasta que Kafka lo da por muerto (45 s por defecto) y el Engine reiniciado no
        //recibiría órdenes. Con un grupo nuevo + latest, empieza limpio y sin órdenes viejas
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ws-" + idWS + "-" + System.currentTimeMillis());
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 6000);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        //empezar a leer desde los ultimos mensajes recibidos
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        this.consumer =new KafkaConsumer<>(props);
    }
    private String obtenerClaveActiva() {
        Supplier<String> proveedor = this.proveedorClave;
        if (proveedor == null) {
            return null;
        }
        String clave = proveedor.get();
        return (clave == null || clave.isBlank()) ? null : clave;
    }
    private void bucleConsumidor(BiConsumer<String, String> procesadorMensajes){
        consumer.subscribe(Collections.singletonList(Topics.ORDENES_RIEGO));
        log("Escuchando órdenes en topic: " + Topics.ORDENES_RIEGO);
        try{
            while(running){
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for(ConsumerRecord<String, String> record: records){
                    // 1. Filtra primero por la clave del record (idWS o ALL)
                    if (idWS == null || (!idWS.equals(record.key()) && !"ALL".equals(record.key()))) {
                        continue;
                    }
                    // 2. Sin clave activa no se llama a Cifrado.descifrar()
                    String clave = obtenerClaveActiva();
                    if (clave == null) {
                        if (!avisoSinClaveConsumo) {
                            log("Sin clave AES activa: se ignoran órdenes de Kafka hasta recibir clave");
                            avisoSinClaveConsumo = true;
                        }
                        continue;
                    }
                    avisoSinClaveConsumo = false;
                    // 3. Descifra (un mensaje en claro sin "ENC#" también lanza MensajeNoComprensibleException)
                    try {
                        String ordenClara = Cifrado.descifrar(record.value(), clave);
                        if (Boolean.FALSE.equals(comunicacionOk)) {
                            log("Comunicación con WM_Central restablecida");
                        }
                        comunicacionOk = true;
                        procesadorMensajes.accept(record.key(), ordenClara);
                    } catch (MensajeNoComprensibleException e) {
                        if (!Boolean.FALSE.equals(comunicacionOk)) {
                            logErr("Mensajes con WM_Central no comprensibles");
                        }
                        comunicacionOk = false;
                    } catch (IllegalArgumentException e) {
                        // Defensa adicional: una clave corrupta nunca debe matar el hilo consumidor
                        if (!Boolean.FALSE.equals(comunicacionOk)) {
                            logErr("Mensajes con WM_Central no comprensibles (clave local inválida)");
                        }
                        comunicacionOk = false;
                    }
                }
            }
        }catch(Exception e){
            if(running){
                logErr("Error en el consumidor: " + e.getMessage());
            }
        }finally{
            if(consumer!=null){
                consumer.close();
            }
        }
    }
    /**
     * Cifra el mensaje con la clave AES activa y lo publica en Kafka usando {@code idWS} en claro como clave.
     * Si no hay clave disponible, no publica y avisa una sola vez.
     *
     * @param topic   topic de destino
     * @param mensaje texto en claro a cifrar y publicar
     */
    public void enviarMensaje(String topic, String mensaje){
        if(idWS==null){
            logErr("No se puede enviar el mensaje: idWS o mensaje no definido.");
            return;
        }
        String clave = obtenerClaveActiva();
        if (clave == null) {
            if (!avisoSinClaveEnvio) {
                logErr("Sin clave AES activa: no se envían mensajes a Kafka hasta recibir clave");
                avisoSinClaveEnvio = true;
            }
            return;
        }
        avisoSinClaveEnvio = false;
        try {
            String cifrado = Cifrado.cifrar(mensaje, clave);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, idWS, cifrado);
            producer.send(record);
        } catch (IllegalArgumentException e) {
            logErr("Clave AES inválida: mensaje descartado antes de publicar en Kafka");
        }
    }
    /**
     * Detiene el hilo consumidor y cierra el productor de Kafka.
     */
    public void detener(){
        running = false;
        if(producer != null){
            producer.close();
        }
    }
    private static void log(String texto) {
        System.out.println("[" + LocalTime.now().withNano(0) + "] [KAFKA] " + texto);
    }

    private static void logErr(String texto) {
        System.err.println("[" + LocalTime.now().withNano(0) + "] [KAFKA] " + texto);
    }
}
