package wm.w;

import java.time.LocalTime;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Módulo de clima (WM_W): consulta el tiempo real en OpenWeatherMap.
 * Uso: WM_W <OPENWEATHER_API_KEY> <CIUDAD> [intervalo_segundos]
 *   - Si intervalo_segundos es 0 (o no se indica), hace una única consulta y termina.
 *   - Si es > 0, consulta periódicamente con ScheduledExecutorService.
 */
public class WM_W {
    /**Constante de clase que fija en 4 segundos la espera entre consultas*/
    private static final int INTERVALO_SEGUNDOS = 4;
    /**Cliente HTTP encargado de comunicarse con la API de OpenWeatherMap*/
    private final OpenWeatherClient cliente;
    /**Nombre de la ciudad que se va a consultar (por ejemplo, "Alicante,ES")*/ 
    private final String ciudad;
    /*Planificador con un único hilo en segundo plano para repetir la consulta periódicamente*/
    private final ScheduledExecutorService planificador = Executors.newSingleThreadScheduledExecutor();
    /**
     * Constructor que recibe la clave de API y la ciudad a monitorizar
     * @param apiKey clave de API válida de OpenWeatherMap
     * @param ciudad nombre de la ciudad a consultar (por ejemplo, "Alicante,ES")
    */
    public WM_W(String apiKey, String ciudad) {
        // Crea la instancia del cliente HTTP guardando la clave de API
        this.cliente = new OpenWeatherClient(apiKey);
        // Guarda la ciudad recibida en el atributo de instancia
        this.ciudad = ciudad;
    }
    /**
     * Inicia el ciclo periódico de consultas a OpenWeatherMap cada 4 segundos
     */
    public void start() {
        // Muestra por consola un aviso con el intervalo y la ciudad configurada
        log("Consultando OpenWeather cada " + INTERVALO_SEGUNDOS + " s para '" + ciudad + "'");
        // Programa consultarYMostrar con 0 s de retraso inicial y 4 s de pausa tras acabar cada consulta
        planificador.scheduleWithFixedDelay(this::consultarYMostrar, 0, INTERVALO_SEGUNDOS, TimeUnit.SECONDS);
    }
    /**
     * Realiza una consulta individual a OpenWeatherMap y muestra el resultado formateado por consola.
     */
    private void consultarYMostrar() {
        try {
            // Llama a la API y guarda el resultado estructurado en un record DatosClima
            OpenWeatherClient.DatosClima clima = cliente.consultar(ciudad);
            // Formatea e imprime todos los campos meteorológicos usando punto decimal (Locale.ROOT)
            log(String.format(Locale.ROOT,
                    // Plantilla de texto: ciudad, país, temperatura, sensación, humedad, viento, lluvia y estado
                    "%s (%s) | %.1f °C (sensación %.1f °C) | Humedad: %d%% | Viento: %.1f m/s | Lluvia 1h: %.1f mm | %s (%s)",
                    // Inserta porcentaje de humedad, velocidad del viento y lluvia en la última hora
                    clima.ciudad(), clima.pais(), clima.temperaturaC(), clima.sensacionC(),
                    // Inserta porcentaje de humedad, velocidad del viento y lluvia en la última hora
                    clima.humedadPct(), clima.vientoMs(), clima.lluvia1hMm(),
                    // Inserta la condición principal y su descripción en español
                    clima.condicion(), clima.descripcion()));
        // Captura la interrupción del hilo
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        // Captura cualquier otro error
        } catch (Exception e) {
            System.err.println("[" + LocalTime.now().withNano(0) + "] [WM_W] Error consultando '" + ciudad + "': " + e.getMessage());
        }
    }
    /**
     * Detiene inmediatamente el planificador de consultas e interrumpe cualquier petición HTTP en curso.
     */
    public void detener() {
        // Comprueba si el planificador todavía no ha sido detenido
        if (!planificador.isShutdown()) {
            // Cancela las tareas pendientes e interrumpe la tarea en curso inmediatamente
            planificador.shutdownNow();
        }
    }
    /**
     * Imprime un mensaje por la salida estándar precedido por la hora actual y la etiqueta WM_W.
     *
     * @param texto mensaje a mostrar por consola
     */
    private static void log(String texto) {
        // Imprime la hora actual sin nanosegundos, la etiqueta [WM_W] y el mensaje recibido
        System.out.println("[" + LocalTime.now().withNano(0) + "] [WM_W] " + texto);
    }
    /**
     * Valida los argumentos de línea de comandos y crea una instancia configurada de {@link WM_W}.
     *
     * Finaliza el proceso con código de salida {@code 1} si faltan argumentos o están vacíos.
     *
     * @param args argumentos recibidos en {@link #main(String[])}: {@code [apiKey, ciudad]}
     * @return instancia lista para ejecutarse de {@link WM_W}
     */
    private static WM_W crearDesdeArgs(String[] args) {
        String uso = "ERR: Uso: <OPENWEATHER_API_KEY> <CIUDAD>";
        // Comprueba que se hayan pasado exactamente 2 argumentos (clave y ciudad)
        if (args.length != 2) {
            // Muestra el mensaje de error por la salida de errores
            System.err.println(uso);
            // Termina el programa con código de salida 1 (error)
            System.exit(1);
        }
        // Obtiene el primer argumento (API key) eliminando espacios sobrantes
        String apiKey = args[0].trim();
        // Obtiene el segundo argumento (ciudad) eliminando espacios sobrantes
        String ciudad = args[1].trim();
        // Comprueba que ninguno de los dos argumentos haya quedado vacío
        if (apiKey.isEmpty() || ciudad.isEmpty()) {
            System.err.println(uso);
            System.exit(1);
        }
        // Devuelve una nueva instancia configurada de WM_W
        return new WM_W(apiKey, ciudad);
    }
    /**
     * Codigo main
     *
     * @param args argumentos de línea de comandos: {@code <OPENWEATHER_API_KEY> <CIUDAD>}
     */
    public static void main(String[] args) {
        // Crea la aplicación validando primero los argumentos recibidos
        WM_W app = crearDesdeArgs(args);
        // Registra un hilo de apagado que llamará a app.detener() al recibir Ctrl+C o SIGTERM
        Runtime.getRuntime().addShutdownHook(new Thread(app::detener));
        // Arranca el ciclo periódico de consultas
        app.start();
    }
}