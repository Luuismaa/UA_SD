package wm.central;

import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import wm.common.protocol.EstadoWS;

/**
 * Deja en la BD una "foto" del estado de la Central, una vez por segundo, para API_Central.
 *
 * API_Central es otro proceso: no puede preguntar a la Central (no hay canal entre ellas), solo
 * leer la BD compartida. Así que la Central escribe ahí lo que la API necesita:
 *  - estado_ws: estado, causas, caudal, volumen, operario, IP y error de cada estación.
 *  - componente CENTRAL: "sigo viva" (latido). Si la API ve que lleva más de 5 s sin
 *    actualizarse, la da por caída.
 *  - componente KAFKA: lo que dice el VigilanteKafka.
 *
 * Por qué una foto por segundo y no un UPDATE en cada cambio:
 *  - Los cambios llegan desde el consumidor de Kafka y desde los hilos de los Monitors. Si cada uno
 *    escribiera en la BD, un bloqueo de la BD por otro proceso (hasta 3 s de busy_timeout) frenaría
 *    a esos hilos: la telemetría, los latidos... justo lo que no puede pararse (R1).
 *  - Con varias WS regando, la telemetría llega varias veces por segundo: la foto las junta todas
 *    en UNA transacción por segundo, pase lo que pase.
 *  - Se escriben solo las estaciones que han cambiado desde la última foto (se compara una
 *    "firma" con sus datos). Así "actualizado" es la hora del último cambio real.
 * El retraso máximo es de 1 s, que es lo mismo que tarda el Front en volver a preguntar a la API.
 *
 * Si la BD falla, se avisa una vez y se reintenta en la siguiente vuelta, escribiéndolo todo.
 */
public class FotoEstado {

    private static final int CADA_S = 1;

    private final RegistroEstaciones registro;
    private final BaseDatos bd;
    private final VigilanteKafka vigilante;
    //Hilo propio: si la BD tarda, no retrasa las tareas del planificador de la Central (Kafka, sincronizar)
    private final ScheduledExecutorService hilo = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "foto-estado");
        t.setDaemon(true);
        return t;
    });

    //Firma de cada estación tal y como está escrita en la BD. Solo la usa el hilo de la foto
    private final Map<String, String> escrito = new HashMap<>();
    //¿Falló la última foto? Para avisar solo al cambiar
    private boolean fallando = false;

    public FotoEstado(RegistroEstaciones registro, BaseDatos bd, VigilanteKafka vigilante) {
        this.registro = registro;
        this.bd = bd;
        this.vigilante = vigilante;
    }

    public void arrancar() {
        hilo.scheduleWithFixedDelay(this::escribir, 0, CADA_S, TimeUnit.SECONDS);
    }

    /**
     * Una foto. Captura todo: una excepción que se escapara cancelaría las siguientes.
     */
    private void escribir() {
        try {
            String ahora = OffsetDateTime.now().format(Auditoria.FORMATO_FECHA);

            List<BaseDatos.FilaEstado> cambiadas = new ArrayList<>();
            Map<String, String> firmas = new HashMap<>();
            Set<String> ids = new LinkedHashSet<>();
            int conectadas = 0;
            for (Estacion est : registro.getEstaciones()) {
                BaseDatos.FilaEstado fila = filaDe(est);
                String firma = firma(fila);
                ids.add(est.getId());
                firmas.put(est.getId(), firma);
                if (!firma.equals(escrito.get(est.getId()))) {
                    cambiadas.add(fila);
                }
                if (est.isConectada()) {
                    conectadas++;
                }
            }

            String latidoKafka = vigilante.getUltimaComprobacion();
            List<BaseDatos.Latido> latidos = List.of(
                    new BaseDatos.Latido("CENTRAL", true, ahora, ids.size() + " estaciones, " + conectadas + " conectadas"),
                    new BaseDatos.Latido("KAFKA", vigilante.isOk(), latidoKafka != null ? latidoKafka : ahora, vigilante.getDetalle()));

            bd.guardarFoto(cambiadas, ids, latidos, ahora);

            //Solo si se ha escrito: si no, en la siguiente vuelta se vuelven a intentar
            escrito.clear();
            escrito.putAll(firmas);
            if (fallando) {
                fallando = false;
                log("vuelve a poder escribir el estado en la BD");
            }
        } catch (Exception e) {
            //No sabemos qué ha quedado escrito (rollback): la próxima vez se escribe todo
            escrito.clear();
            if (!fallando) {
                fallando = true;
                log("no se puede escribir el estado en la BD (" + e.getMessage() + "): se reintenta cada segundo."
                        + " API_Central verá la Central como caída hasta que se arregle");
            }
        }
    }

    /**
     * La fila de estado_ws de una estación, con sus datos de ahora mismo.
     */
    private static BaseDatos.FilaEstado filaDe(Estacion est) {
        List<String> causas = new ArrayList<>();
        for (Estacion.Causa causa : est.getCausas()) {
            causas.add(causa.name());
        }
        //El caudal solo tiene sentido mientras riega (después se queda el último valor en memoria)
        double caudal = est.getEstado() == EstadoWS.REGANDO ? est.getCaudal() : 0.0;
        return new BaseDatos.FilaEstado(est.getId(), est.getEstado().name(),
                causas.isEmpty() ? null : String.join(",", causas),
                unDecimal(caudal), unDecimal(est.getVolumen()), est.getOperario(), est.getIp(), est.getError());
    }

    //Como se muestra en los paneles: la BD guarda lo mismo que compara la firma
    private static double unDecimal(double x) {
        return Math.round(x * 10) / 10.0;
    }

    /**
     * Texto con todos los datos de la fila: si no cambia, no hace falta volver a escribirla.
     * Los decimales se redondean como se muestran, para no reescribir por diferencias invisibles.
     */
    private static String firma(BaseDatos.FilaEstado f) {
        return String.join("|", f.estado(), String.valueOf(f.causasFs()),
                String.format(Locale.ROOT, "%.1f", f.caudal()), String.format(Locale.ROOT, "%.1f", f.volumen()),
                String.valueOf(f.operario()), String.valueOf(f.ip()), String.valueOf(f.error()));
    }

    private void log(String texto) {
        System.out.println("[" + LocalTime.now().withNano(0) + "] [BD] " + texto);
    }
}
