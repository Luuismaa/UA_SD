package wm.central;

import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

/**
 * Registro de auditoría de la Central: un log estructurado de los eventos de seguridad y de
 * operación (enunciado R2, punto 4). Cada evento dice:
 *   cuándo (fecha), quién (actor), desde dónde (ip), qué (accion), cómo acabó (resultado) y
 *   los detalles (descripcion).
 *
 * Cada evento va a dos sitios:
 *  - La tabla auditoria de la BD: la lee API_Central y la muestra el Front.
 *  - Una línea en la consola: se ve en el panel de la Central y en "docker logs".
 *
 * Tres reglas:
 *  1. NUNCA lanza excepciones. Auditar es secundario: si la BD falla, el riego no puede pararse
 *     por no haber podido apuntarlo. El fallo se escribe en la consola y se sigue.
 *  2. NUNCA bloquea a quien llama. El INSERT lo hace un hilo propio (ver escritor): los hilos de
 *     los Monitors y de Kafka no esperan a la BD, aunque otro proceso la tenga ocupada hasta 3 s.
 *  3. NUNCA recibe secretos: ni tokens, ni claves AES, ni contraseñas, ni mensajes cifrados.
 *     Es responsabilidad de quien llama; la descripción solo debe contar QUÉ ha pasado.
 */
public class Auditoria {

    /**
     * Qué ha pasado. Es una lista cerrada (diseño §3): con un enum no se puede escribir una
     * acción con una errata, y API_Central y el Front pueden filtrar por estos nombres.
     * Algunas las usa solo el Registry (ALTA, BAJA, RENOVAR_TOKEN) o se usarán en bloques
     * siguientes (REAUTH, REVOCACION, ERROR_DESCIFRADO, ALERTA_CLIMA, CANCELACION_ALERTA).
     */
    public enum Accion {
        ARRANQUE, AUTH, REAUTH, REVOCACION, ERROR_DESCIFRADO,
        SOLICITUD_RIEGO, RIEGO_AUTORIZADO, RIEGO_DENEGADO, INICIO_RIEGO, FIN_RIEGO,
        FUGA, FUGA_RESUELTA, CAMBIO_ESTADO, BLOQUEO, ACTIVACION,
        ALERTA_CLIMA, CANCELACION_ALERTA, DESCONEXION, ERROR
    }

    /**
     * Cómo ha acabado: OK (correcto), KO (rechazado: credenciales malas, riego denegado...),
     * INFO (un hecho, ni bueno ni malo: un cambio de estado, una fuga) y ERROR (fallo del sistema).
     */
    public enum Resultado { OK, KO, INFO, ERROR }

    //Actores que no son una WS ni un FO
    public static final String CENTRAL = "CENTRAL";
    //Quien se conecta pero todavía no ha dicho quién es, o ha enviado un id con formato inválido
    public static final String DESCONOCIDO = "DESCONOCIDO";

    //Mismo formato de fecha que el Registry (Node): 2026-12-12T10:31:07+01:00.
    //'xxx' escribe siempre el desfase como +HH:MM; con 'XXX' en UTC saldría 'Z' y no coincidiría
    //De paquete: la foto del estado (FotoEstado, VigilanteKafka) usa el mismo formato
    static final DateTimeFormatter FORMATO_FECHA = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ssxxx");

    //Un actor solo puede ser un identificador corto: WS-03, FO-02, CENTRAL... Lo que no lo sea
    //(p. ej. un id inventado que llega en un AUTH) se guarda como DESCONOCIDO
    private static final Pattern ACTOR_VALIDO = Pattern.compile("[A-Z0-9_-]{1,20}");
    //Una IP (v4 o v6) solo tiene dígitos hexadecimales, puntos y ':'. La del socket es fiable,
    //pero la del FO llegará dentro del mensaje de Kafka (bloque 6): si no lo parece, no se guarda
    private static final Pattern IP_VALIDA = Pattern.compile("[0-9a-fA-F:.]{2,45}");
    //Longitud máxima de la descripción: puede incluir datos que llegan de la red
    private static final int MAX_DESCRIPCION = 300;
    //Eventos que pueden esperar en cola si la BD va lenta. Si se llena, se descartan (y se avisa)
    //en lugar de ir llenando la memoria de la Central
    private static final int MAX_PENDIENTES = 10_000;
    //Intentos de guardar cada evento (cada uno espera hasta 3 s si la BD está ocupada)
    private static final int INTENTOS = 3;

    private final BaseDatos bd;

    //Un único hilo que hace los INSERT en orden. Daemon: no impide que la Central se cierre
    private final ThreadPoolExecutor escritor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
            new LinkedBlockingQueue<>(MAX_PENDIENTES), r -> {
                Thread hilo = new Thread(r, "auditoria");
                hilo.setDaemon(true);
                return hilo;
            });

    //Eventos que no han llegado a la BD (cola llena), para avisar sin llenar la consola
    private final AtomicLong descartados = new AtomicLong();

    public Auditoria(BaseDatos bd) {
        this.bd = bd;
    }

    /**
     * Registra un evento. Vuelve enseguida: la línea de consola se escribe ya y el INSERT queda
     * en la cola del hilo escritor. La fecha es la de este momento, no la del INSERT.
     *
     * @param actor       quién: WS-03, FO-02, CENTRAL... (si no tiene formato válido, DESCONOCIDO)
     * @param ip          desde dónde: IP de la WS o del FO, o null si no se sabe (p. ej. la Central)
     * @param accion      qué ha pasado
     * @param resultado   cómo ha acabado
     * @param descripcion detalles del evento, SIN secretos
     */
    public void registrar(String actor, String ip, Accion accion, Resultado resultado, String descripcion) {
        try {
            String fecha = OffsetDateTime.now().format(FORMATO_FECHA);
            String actorLimpio = actor != null && ACTOR_VALIDO.matcher(actor).matches() ? actor : DESCONOCIDO;
            String ipLimpia = ip != null && IP_VALIDA.matcher(ip).matches() ? ip : null;
            String descripcionLimpia = limpiar(descripcion);

            System.out.println("[AUDITORIA] " + fecha + " | " + actorLimpio + " | " + (ipLimpia != null ? ipLimpia : "-")
                    + " | " + accion + " | " + resultado + " | " + descripcionLimpia);

            escritor.execute(() -> guardar(fecha, actorLimpio, ipLimpia, accion, resultado, descripcionLimpia));
        } catch (RejectedExecutionException e) {
            //Cola llena: la BD lleva mucho tiempo sin responder. Se avisa 1 vez de cada 100
            if (descartados.incrementAndGet() % 100 == 1) {
                System.err.println("[AUDITORIA] Cola llena: " + descartados.get() + " eventos sin guardar en la BD");
            }
        } catch (RuntimeException e) {
            System.err.println("[AUDITORIA] No se ha podido registrar el evento " + accion + ": " + e);
        }
    }

    /**
     * Lo ejecuta el hilo escritor: el INSERT de verdad.
     * Si otro proceso tiene la BD ocupada más de 3 s (busy_timeout), el INSERT falla con
     * "database is locked": se reintenta hasta INTENTOS veces (cada intento ya espera hasta 3 s)
     * para no perder el evento. Solo espera este hilo: quien llamó a registrar() ya siguió.
     * Si aun así falla, se apunta en la consola y se sigue con el siguiente evento (la excepción
     * no puede escaparse: mataría el hilo escritor).
     */
    private void guardar(String fecha, String actor, String ip, Accion accion, Resultado resultado, String descripcion) {
        for (int intento = 1; intento <= INTENTOS; intento++) {
            try {
                bd.insertarAuditoria(fecha, actor, ip, accion.name(), resultado.name(), descripcion);
                return;
            } catch (Exception e) {
                if (intento == INTENTOS) {
                    System.err.println("[AUDITORIA] No se ha podido guardar en la BD tras " + INTENTOS + " intentos ("
                            + accion + " de " + actor + "): " + e.getMessage());
                }
            }
        }
    }

    /**
     * La descripción puede llevar datos que llegan de la red (una ubicación, un mensaje mal
     * formado...). Se quitan los saltos de línea y demás caracteres de control para que nadie
     * pueda "inventarse" líneas falsas en el log, y se corta a una longitud razonable.
     */
    private static String limpiar(String texto) {
        if (texto == null) {
            return "";
        }
        String limpio = texto.replaceAll("\\p{Cntrl}", " ");
        return limpio.length() > MAX_DESCRIPCION ? limpio.substring(0, MAX_DESCRIPCION) + "..." : limpio;
    }
}
