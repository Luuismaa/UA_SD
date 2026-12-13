package wm.central;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Cada segundo lee de la BD el clima y el estado de WM_W y de OpenWeather (diseño §10).
 *
 * La Central no habla con WM_W ni con API_Central (D3): WM_W envía el clima a la API, la API lo
 * guarda en la tabla clima, y la Central lo lee de ahí. Así, si WM_W o la API se caen, la Central
 * ni se entera de la caída en sí: simplemente deja de recibir datos nuevos, y se queda con la
 * última alerta conocida (D14: si no se sabe si hiela, no se riega).
 *
 *  1. Clima -> RegistroEstaciones.aplicarClima: pone o quita la causa CLIMA en cada estación.
 *  2. Latidos de WM_W y OPENWEATHER (los escribe la API en cada PUT de WM_W) -> mensajes en el
 *     log, el panel y la auditoría, SOLO al cambiar:
 *       "WM_W no envía datos del clima" / "WM_W vuelve a enviar datos"
 *       "OpenWeather no disponible"     / "OpenWeather restablecido"
 *     WM_W cuenta como vivo si su último PUT es de hace menos de 15 s (como en la API). Si no
 *     llegan PUT, también puede ser que la caída sea de API_Central: desde aquí no se distingue,
 *     y el efecto es el mismo (no llega clima nuevo).
 *
 * Hilo propio (lector-clima): una lectura lenta de la BD no retrasa nada más. Si la BD falla,
 * se mantienen las causas actuales y se reintenta en la siguiente vuelta.
 */
public class LectorClima {

    private static final int CADA_S = 1;
    private static final Duration WMW_VIVO = Duration.ofSeconds(15);

    private final RegistroEstaciones registro;
    private final BaseDatos bd;
    private final Auditoria auditoria;
    private final ScheduledExecutorService hilo = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "lector-clima");
        t.setDaemon(true);
        return t;
    });

    //Lo que se sabe ahora (lo lee el panel desde otro hilo). Se parte de "vivo" para que, si al
    //arrancar no hay datos de WM_W, se avise una vez como cualquier otra caída
    private volatile boolean wmwVivo = true;
    //null = no se sabe (WM_W no está vivo, así que nadie está preguntando a OpenWeather)
    private volatile Boolean openWeatherOk = null;
    private volatile String detalleWmw = "sin datos todavía";
    private boolean fallando = false;

    public LectorClima(RegistroEstaciones registro, BaseDatos bd, Auditoria auditoria) {
        this.registro = registro;
        this.bd = bd;
        this.auditoria = auditoria;
    }

    public void arrancar() {
        hilo.scheduleWithFixedDelay(this::leer, 0, CADA_S, TimeUnit.SECONDS);
    }

    public boolean isWmwVivo() {
        return wmwVivo;
    }

    public Boolean getOpenWeatherOk() {
        return openWeatherOk;
    }

    public String getDetalleWmw() {
        return detalleWmw;
    }

    /**
     * Una vuelta. Captura todo: una excepción que se escapara cancelaría las siguientes.
     */
    private void leer() {
        try {
            registro.aplicarClima(bd.leerClima());
            revisarLatidos(bd.leerLatidos());
            if (fallando) {
                fallando = false;
                log("CLIMA", "vuelve a poder leer el clima de la BD");
            }
        } catch (Exception e) {
            if (!fallando) {
                fallando = true;
                log("CLIMA", "no se puede leer el clima de la BD (" + e.getMessage()
                        + "): se mantienen las alertas actuales hasta que vuelva");
            }
        }
    }

    private void revisarLatidos(Map<String, BaseDatos.LatidoLeido> latidos) {
        BaseDatos.LatidoLeido wmw = latidos.get("WM_W");
        BaseDatos.LatidoLeido ow = latidos.get("OPENWEATHER");

        boolean vivoAhora = wmw != null && reciente(wmw.ultimoLatido());
        detalleWmw = wmw == null ? "sin datos todavía" : "último dato: " + wmw.ultimoLatido();
        if (wmwVivo && !vivoAhora) {
            log("WM_W", "WM_W no envía datos del clima" + (wmw != null ? " desde " + wmw.ultimoLatido() : "")
                    + " (¿WM_W o API_Central caídos?): se mantiene la última alerta conocida de cada estación");
            auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.ERROR, Auditoria.Resultado.ERROR,
                    "WM_W no envía datos del clima: se mantiene la última alerta conocida");
        } else if (!wmwVivo && vivoAhora) {
            log("WM_W", "WM_W vuelve a enviar datos del clima");
            auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.ERROR, Auditoria.Resultado.INFO,
                    "WM_W vuelve a enviar datos del clima");
        }
        wmwVivo = vivoAhora;

        //OpenWeather solo se sabe mientras WM_W está vivo (es WM_W quien le pregunta)
        Boolean owAhora = vivoAhora && ow != null ? ow.ok() : null;
        if (owAhora != null) {
            if (!owAhora && !Boolean.FALSE.equals(openWeatherOk)) {
                log("WM_W", "OpenWeather no disponible (según WM_W): se mantiene la última alerta conocida");
                auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.ERROR, Auditoria.Resultado.ERROR,
                        "OpenWeather no disponible (según WM_W)");
            } else if (owAhora && Boolean.FALSE.equals(openWeatherOk)) {
                log("WM_W", "OpenWeather restablecido");
                auditoria.registrar(Auditoria.CENTRAL, null, Auditoria.Accion.ERROR, Auditoria.Resultado.INFO,
                        "OpenWeather restablecido");
            }
        }
        openWeatherOk = owAhora;
    }

    private static boolean reciente(String fecha) {
        if (fecha == null) {
            return false;
        }
        try {
            return Duration.between(OffsetDateTime.parse(fecha).toInstant(), Instant.now()).compareTo(WMW_VIVO) < 0;
        } catch (DateTimeParseException e) {
            return false;
        }
    }

    private void log(String quien, String texto) {
        System.out.println("[" + LocalTime.now().withNano(0) + "] [" + quien + "] " + texto);
    }
}
