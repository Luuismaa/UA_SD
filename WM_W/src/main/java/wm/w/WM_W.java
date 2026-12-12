package wm.w;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.LocalTime;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Scanner;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.json.JSONObject;

/**
 * Módulo de clima ({@code WM_W}): lee {@code ciudades.txt} cada 4 segundos, consulta
 * OpenWeatherMap deduplicando ciudades y envía el estado a {@code API_Central}.
 *
 */
public class WM_W {
    /** Constante de clase que fija en 4 segundos la espera entre consultas. */
    private static final int INTERVALO_SEGUNDOS = 4;
    /** Tope práctico de ciudades distintas para tener margen bajo 60 llamadas/minuto en la demo. */
    private static final int MAX_CIUDADES = 3;
    /** Tiempo máximo para abrir la conexión HTTP con API_Central . */
    private static final Duration TIMEOUT_CONEXION = Duration.ofSeconds(3);
    /** Tiempo máximo para completar una petición HTTP hacia API_Central. */
    private static final Duration TIMEOUT_PETICION = Duration.ofSeconds(5);
    /** Condiciones de OpenWeatherMap (weather[0].main) que activan alerta de LLUVIA. */
    private static final Set<String> CONDICIONES_LLUVIA = Set.of("Rain", "Drizzle", "Thunderstorm");

    /** Cliente HTTP encargado de comunicarse con la API de OpenWeatherMap. */
    private final OpenWeatherClient openWeatherClient;
    /** Cliente HTTP reutilizable para enviar PUT y DELETE a API_Central. */
    private final HttpClient apiCentralClient;
    /** URL base de API_Central sin barra final. */
    private final String apiCentralUrl;
    /** Clave Bearer utilizada para autenticar escrituras en API_Central. */
    private final String apiCentralKey;
    /** Ruta del fichero ciudades.txt que se relee en cada ciclo. */
    private final Path ficheroCiudades;
    /** Hilo planificador que ejecuta el ciclo cada 4 segundos sin usar Thread.sleep(). */
    private final ScheduledExecutorService planificador = Executors.newSingleThreadScheduledExecutor();

    // Estado previo para imprimir mensajes solo al cambiar de estado
    /** Estaciones enviadas en ciclos previos, para detectar cuáles se han quitado del fichero. */
    private final Set<String> wsAnteriores = new HashSet<>();
    /** Ciudades normalizadas que ya devolvieron 404, para no repetir el aviso en cada ciclo. */
    private final Set<String> ciudadesNoEncontradas = new HashSet<>();
    /** Último estado registrado por cada estación (NORMAL, ALERTA o ERROR). */
    private final Map<String, String> ultimoEstadoAlertaWs = new HashMap<>();
    /** Estado previo de OpenWeather (null en el primer ciclo, true si OK, false si caído). */
    private Boolean openWeatherOk = null;
    /** Estado previo de API_Central (null en el primer ciclo, true si OK, false si caído). */
    private Boolean apiCentralOk = null;
    /** Estado previo de la lectura de ciudades.txt. */
    private Boolean ficheroOk = null;
    /** Indica si ya se avisó por superar el tope recomendado de ciudades distintas. */
    private boolean excesoCiudadesAvisado = false;

    /**
     * Resultado de consultar una ciudad en OpenWeatherMap: o trae datos válidos o trae un código de error.
     *
     * @param datos       datos meteorológicos obtenidos si la consulta fue correcta
     * @param codigoError código de error del contrato si falló la consulta
     */
    private record ResultadoConsulta(OpenWeatherClient.DatosClima datos, String codigoError) {
        /**
         * Indica si la consulta devolvió datos meteorológicos sin error.
         *
         * @return {@code true} si hay datos y no hay código de error
         */
        boolean esOk() {
            return datos != null && codigoError == null;
        }
    }
    private final Object lockFichero = new Object();

    private void guardarFicheroCiudades(Map<String, String> mapa) throws IOException {
        synchronized (lockFichero) {
            Path padre = ficheroCiudades.toAbsolutePath().getParent();
            if (padre != null) {
                Files.createDirectories(padre);
            }
            StringBuilder sb = new StringBuilder();
            for (Map.Entry<String, String> entry : mapa.entrySet()) {
                sb.append(entry.getKey()).append('=').append(entry.getValue()).append(System.lineSeparator());
            }
            Path dirTemp = padre != null ? padre : Path.of(".");
            Path temp = Files.createTempFile(dirTemp, "ciudades.", ".tmp");
            try {
                Files.writeString(temp, sb.toString(), StandardCharsets.UTF_8);
                try {
                    Files.move(temp, ficheroCiudades, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                } catch (AtomicMoveNotSupportedException e) {
                    Files.move(temp, ficheroCiudades, StandardCopyOption.REPLACE_EXISTING);
                }
            } catch (IOException e) {
                Files.deleteIfExists(temp);
                throw e;
            }
        }
    }

    private static void mostrarMenu() {
        System.out.println("\n--- PANEL DE CONTROL WM_W ---");
        System.out.println(" 1: Ver ciudades actuales");
        System.out.println(" 2: Asignar / cambiar ciudad de una WS");
        System.out.println(" 3: Quitar una WS");
        System.out.println("-----------------------------");
    }

    public void ejecutarMenu() {
        mostrarMenu();
        Scanner scanner = new Scanner(System.in);
        System.out.print("> ");
        while (scanner.hasNextLine()) {
            String opcion = scanner.nextLine().trim();
            switch (opcion) {
                case "1": {
                    Map<String, String> mapa = leerFicheroCiudades();
                    if (mapa == null || mapa.isEmpty()) {
                        System.out.println(" (Sin estaciones en " + ficheroCiudades + ")");
                    } else {
                        mapa.forEach((ws, ciudad) -> System.out.println(" " + ws + " = " + ciudad));
                    }
                    break;
                }
                case "2": {
                    System.out.print(" ID de la WS (ej. WS-03): ");
                    if (!scanner.hasNextLine()) return;
                    String idWs = scanner.nextLine().trim();
                    if (!idWs.matches("WS-\\d{2}")) {
                        System.out.println(" ERR: Formato inválido (use WS-XX)");
                        break;
                    }
                    System.out.print(" Ciudad (ej. Alicante,ES): ");
                    if (!scanner.hasNextLine()) return;
                    String ciudad = scanner.nextLine().trim();
                    if (ciudad.isEmpty() || ciudad.contains("=")) {
                        System.out.println(" ERR: Ciudad inválida");
                        break;
                    }
                    Map<String, String> mapa = leerFicheroCiudades();
                    if (mapa == null) mapa = new LinkedHashMap<>();
                    mapa.put(idWs, ciudad);
                    try {
                        guardarFicheroCiudades(mapa);
                        log("Actualizado " + idWs + "=" + ciudad + " (se aplicará en el próximo ciclo)");
                    } catch (IOException e) {
                        logErr("No se pudo guardar " + ficheroCiudades + ": " + e.getMessage());
                    }
                    break;
                }
                case "3": {
                    System.out.print(" ID de la WS a quitar: ");
                    if (!scanner.hasNextLine()) return;
                    String idWs = scanner.nextLine().trim();
                    Map<String, String> mapa = leerFicheroCiudades();
                    if (mapa == null || mapa.remove(idWs) == null) {
                        System.out.println(" No encontrada en " + ficheroCiudades);
                        break;
                    }
                    try {
                        guardarFicheroCiudades(mapa);
                        log("Eliminada " + idWs + " de " + ficheroCiudades + " (se enviará DELETE en el próximo ciclo)");
                    } catch (IOException e) {
                        logErr("No se pudo guardar " + ficheroCiudades + ": " + e.getMessage());
                    }
                    break;
                }
                case "":
                    break;
                default:
                    System.out.println(" Opción no reconocida.");
                    mostrarMenu();
            }
            System.out.print("> ");
        }
    }

    /**
     * Constructor que inicializa los clientes HTTP y guarda la configuración de WM_W.
     *
     * @param openWeatherApiKey clave de API válida de OpenWeatherMap
     * @param apiCentralUrl     URL base de API_Central (por ejemplo, {@code http://<ELASTIC_IP>:3000})
     * @param apiCentralKey     clave Bearer para autenticar las escrituras en API_Central
     * @param ficheroCiudades   ruta al fichero {@code ciudades.txt}
     */
    public WM_W(String openWeatherApiKey, String apiCentralUrl, String apiCentralKey, Path ficheroCiudades) {
        this.openWeatherClient = new OpenWeatherClient(openWeatherApiKey);
        this.apiCentralClient = HttpClient.newBuilder()
                .connectTimeout(TIMEOUT_CONEXION)
                .build();
        if (apiCentralUrl.endsWith("/")) {
            this.apiCentralUrl = apiCentralUrl.substring(0, apiCentralUrl.length() - 1);
        } else {
            this.apiCentralUrl = apiCentralUrl;
        }
        this.apiCentralKey = apiCentralKey;
        this.ficheroCiudades = ficheroCiudades;
    }

    /**
     * Inicia el ciclo periódico de consultas a OpenWeatherMap cada 4 segundos.
     */
    public void start() {
        log("Iniciado (ciclo " + INTERVALO_SEGUNDOS + " s | fichero: " + ficheroCiudades + " | API_Central: " + apiCentralUrl + ")");
        planificador.scheduleAtFixedRate(this::ejecutarCiclo, 0, INTERVALO_SEGUNDOS, TimeUnit.SECONDS);
    }

    /**
     * Normaliza el nombre de una ciudad para deduplicar sin distinguir mayúsculas/minúsculas.
     *
     * @param ciudad nombre de la ciudad leído del fichero
     * @return clave normalizada en minúsculas sin espacios sobrantes
     */
    private static String normalizarCiudad(String ciudad) {
        return ciudad.trim().toLowerCase(Locale.ROOT);
    }

    /**
     * Lee el fichero ciudades.txt con formato {@code WS-03=Alicante,ES}.
     *
     * @return mapa {@code idWS -> ciudad} manteniendo el orden del fichero, o {@code null} si falla la lectura
     */
    private Map<String, String> leerFicheroCiudades() {
        synchronized (lockFichero) {
            try {
                List<String> lineas = Files.readAllLines(ficheroCiudades, StandardCharsets.UTF_8);
                Map<String, String> mapa = new LinkedHashMap<>();

                for (String linea : lineas) {
                    String limpia = linea.trim();
                    if (limpia.isEmpty() || limpia.startsWith("#")) {
                        continue;
                    }
                    int sep = limpia.indexOf('=');
                    if (sep <= 0 || sep == limpia.length() - 1) {
                        continue;
                    }
                    String idWs = limpia.substring(0, sep).trim();
                    String ciudad = limpia.substring(sep + 1).trim();
                    if (!idWs.isEmpty() && !ciudad.isEmpty()) {
                        mapa.put(idWs, ciudad);
                    }
                }

                if (Boolean.FALSE.equals(ficheroOk)) {
                    log("Lectura de " + ficheroCiudades + " restablecida");
                }
                ficheroOk = true;
                return mapa;
            } catch (IOException e) {
                if (!Boolean.FALSE.equals(ficheroOk)) {
                    logErr("No se puede leer " + ficheroCiudades + ": " + e.getMessage());
                }
                ficheroOk = false;
                return null;
            }
        }
    }

    /**
     * Devuelve HELADA si temperatura < 0, LLUVIA si la condición es Rain/Drizzle/Thunderstorm, o null.
     *
     * @param datos datos meteorológicos de la ciudad
     * @return {@code "HELADA"}, {@code "LLUVIA"} o {@code null} si no hay alerta
     */
    private static String calcularMotivoAlerta(OpenWeatherClient.DatosClima datos) {
        if (datos.temperaturaC() < 0.0) {
            return "HELADA";
        }
        if (CONDICIONES_LLUVIA.contains(datos.condicion())) {
            return "LLUVIA";
        }
        return null;
    }

    /**
     * Construye el JSON de PUT /api/clima/{idWS}
     * Si hay error, se omite el campo "alerta" para que API_Central conserve la última alerta conocida.
     *
     * @param ciudad    ciudad configurada para la estación
     * @param resultado resultado de la consulta a OpenWeatherMap
     * @return objeto JSON listo para enviar en el cuerpo del PUT
     */
    private JSONObject construirJsonClima(String ciudad, ResultadoConsulta resultado) {
        JSONObject json = new JSONObject();
        json.put("ciudad", ciudad);

        if (resultado != null && resultado.esOk()) {
            OpenWeatherClient.DatosClima d = resultado.datos();
            String motivo = calcularMotivoAlerta(d);
            boolean alerta = motivo != null;

            json.put("temperatura", d.temperaturaC());
            json.put("condicion", d.condicion());
            json.put("alerta", alerta);
            json.put("motivo", alerta ? motivo : JSONObject.NULL);
            json.put("error", JSONObject.NULL);
        } else {
            String error = resultado != null ? resultado.codigoError() : OpenWeatherClient.ERROR_NO_DISPONIBLE;
            json.put("temperatura", JSONObject.NULL);
            json.put("condicion", JSONObject.NULL);
            // Sin campo "alerta"
            json.put("motivo", JSONObject.NULL);
            json.put("error", error);
        }

        return json;
    }

    /**
     * Envía {@code PUT /api/clima/{idWS}} a API_Central con autenticación Bearer.
     *
     * @param idWs   identificador de la estación (por ejemplo, {@code WS-03})
     * @param cuerpo JSON con el estado meteorológico o el error
     * @return {@code true} si API_Central responde con código HTTP 2xx; {@code false} si falla
     * @throws InterruptedException si el hilo se interrumpe durante la petición
     */
    private boolean enviarPutClima(String idWs, JSONObject cuerpo) throws InterruptedException {
        String idCodificado = URLEncoder.encode(idWs, StandardCharsets.UTF_8);
        String url = apiCentralUrl + "/api/clima/" + idCodificado;

        HttpRequest peticion = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(TIMEOUT_PETICION)
                .header("Authorization", "Bearer " + apiCentralKey)
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(cuerpo.toString(), StandardCharsets.UTF_8))
                .build();

        try {
            HttpResponse<String> resp = apiCentralClient.send(peticion, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            return resp.statusCode() >= 200 && resp.statusCode() < 300;
        } catch (IOException e) {
            return false;
        }
    }

    /**
     * Envía {@code DELETE /api/clima/{idWS}} a API_Central cuando una estación se quita de {@code ciudades.txt}.
     *
     * @param idWs identificador de la estación eliminada del fichero
     * @return {@code true} si API_Central responde con 2xx o 404 (ya no existía); {@code false} si falla
     * @throws InterruptedException si el hilo se interrumpe durante la petición
     */
    private boolean enviarDeleteClima(String idWs) throws InterruptedException {
        String idCodificado = URLEncoder.encode(idWs, StandardCharsets.UTF_8);
        String url = apiCentralUrl + "/api/clima/" + idCodificado;

        HttpRequest peticion = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(TIMEOUT_PETICION)
                .header("Authorization", "Bearer " + apiCentralKey)
                .DELETE()
                .build();

        try {
            HttpResponse<String> resp = apiCentralClient.send(peticion, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            return (resp.statusCode() >= 200 && resp.statusCode() < 300) || resp.statusCode() == 404;
        } catch (IOException e) {
            return false;
        }
    }

    /**
     * Actualiza el estado de conectividad con OpenWeather e imprime el motivo al cambiar de estado.
     *
     * @param estaOk      {@code true} si OpenWeather respondió correctamente en este ciclo
     * @param motivoError detalle del fallo ({@code getMessage()}) cuando {@code estaOk} es {@code false}
     */
    private void actualizarEstadoOpenWeather(boolean estaOk, String motivoError) {
        String sufijoError = (motivoError != null && !motivoError.isBlank()) ? " (" + motivoError + ")" : "";
        if (openWeatherOk == null) {
            if (!estaOk) {
                logErr("OpenWeather no disponible" + sufijoError);
            }
        } else if (openWeatherOk && !estaOk) {
            logErr("OpenWeather no disponible" + sufijoError);
        } else if (!openWeatherOk && estaOk) {
            log("OpenWeather restablecida");
        }
        openWeatherOk = estaOk;
    }

    /**
     * Actualiza el estado de conectividad con API_Central e imprime aviso solo al cambiar de estado.
     *
     * @param estaOk {@code true} si las llamadas a API_Central fueron correctas en este ciclo
     */
    private void actualizarEstadoApiCentral(boolean estaOk) {
        if (apiCentralOk == null) {
            if (!estaOk) {
                logErr("API_Central no responde");
            }
        } else if (apiCentralOk && !estaOk) {
            logErr("API_Central no responde");
        } else if (!apiCentralOk && estaOk) {
            log("API_Central restablecida");
        }
        apiCentralOk = estaOk;
    }

    /**
     * Muestra una única advertencia si el fichero supera el tope práctico de ciudades distintas.
     *
     * @param numCiudades número de ciudades distintas detectadas en este ciclo
     */
    private void actualizarAvisoExcesoCiudades(int numCiudades) {
        if (numCiudades > MAX_CIUDADES && !excesoCiudadesAvisado) {
            logErr("Aviso: hay " + numCiudades + " ciudades distintas en " + ficheroCiudades
                    + " (tope recomendado: " + MAX_CIUDADES + " para mantener margen bajo 60 llamadas/min)");
            excesoCiudadesAvisado = true;
        } else if (numCiudades <= MAX_CIUDADES) {
            excesoCiudadesAvisado = false;
        }
    }

    /**
     * Registra el estado de alerta de una estación e imprime por consola en la primera
     * observación y cada vez que cambia de estado.
     *
     * @param idWs   identificador de la estación
     * @param ciudad ciudad asignada a la estación
     * @param cuerpo JSON enviado a API_Central en este ciclo
     */
    private void registrarCambioAlertaWs(String idWs, String ciudad, JSONObject cuerpo) {
        String estadoActual;
        if (!cuerpo.isNull("error")) {
            estadoActual = "ERROR:" + cuerpo.getString("error");
        } else if (cuerpo.optBoolean("alerta", false)) {
            estadoActual = "ALERTA:" + cuerpo.getString("motivo");
        } else {
            estadoActual = "NORMAL";
        }

        String anterior = ultimoEstadoAlertaWs.put(idWs, estadoActual);
        if (anterior == null) {
            if (estadoActual.startsWith("ALERTA:")) {
                log(idWs + " (" + ciudad + ") -> Alerta activa (" + estadoActual.substring(7) + ")");
            } else if ("NORMAL".equals(estadoActual)) {
                log(idWs + " (" + ciudad + ") -> Clima normal (sin alerta)");
            }
        } else if (!anterior.equals(estadoActual)) {
            if (estadoActual.startsWith("ALERTA:")) {
                log(idWs + " (" + ciudad + ") -> Alerta activa (" + estadoActual.substring(7) + ")");
            } else if ("NORMAL".equals(estadoActual)) {
                log(idWs + " (" + ciudad + ") -> Clima normalizado (sin alerta)");
            }
        }
    }

    /**
     * Ejecuta un ciclo completo: lee {@code ciudades.txt}, elimina WS ausentes, consulta
     * cada ciudad distinta (sin distinguir mayúsculas) en OpenWeatherMap y actualiza
     * el estado en API_Central saltando el resto al primer fallo de conexión.
     */
    private void ejecutarCiclo() {
        try {
            Map<String, String> wsActuales = leerFicheroCiudades();
            if (wsActuales == null) {
                return;
            }
            boolean falloApiCentral = false;

            // 1. Borrar de API_Central las WS que ya no están en ciudades.txt
            Set<String> wsEliminadas = new HashSet<>(wsAnteriores);
            wsEliminadas.removeAll(wsActuales.keySet());
            for (String idWs : wsEliminadas) {
                if (enviarDeleteClima(idWs)) {
                    wsAnteriores.remove(idWs);
                    ultimoEstadoAlertaWs.remove(idWs);
                } else {
                    falloApiCentral = true;
                    break;
                }
            }

            // 2. Deduplicar ciudades distintas normalizando mayúsculas/minúsculas
            Map<String, String> ciudadesDistintas = new LinkedHashMap<>();
            for (String ciudad : wsActuales.values()) {
                ciudadesDistintas.putIfAbsent(normalizarCiudad(ciudad), ciudad);
            }
            actualizarAvisoExcesoCiudades(ciudadesDistintas.size());

            // 3. Consultar OpenWeather una sola vez por cada ciudad distinta
            Map<String, ResultadoConsulta> resultadosPorCiudad = new HashMap<>();
            boolean falloServicioOpenWeather = false;
            boolean huboExitoOpenWeather = false;
            String motivoErrorOpenWeather = null;

            for (Map.Entry<String, String> entryCiudad : ciudadesDistintas.entrySet()) {
                String claveNorm = entryCiudad.getKey();
                String ciudadConsulta = entryCiudad.getValue();
                try {
                    OpenWeatherClient.DatosClima datos = openWeatherClient.consultar(ciudadConsulta);
                    resultadosPorCiudad.put(claveNorm, new ResultadoConsulta(datos, null));
                    huboExitoOpenWeather = true;
                    ciudadesNoEncontradas.remove(claveNorm);
                } catch (OpenWeatherClient.OpenWeatherException e) {
                    String codigo = e.getCodigoError();
                    resultadosPorCiudad.put(claveNorm, new ResultadoConsulta(null, codigo));

                    if (OpenWeatherClient.ERROR_CIUDAD_NO_ENCONTRADA.equals(codigo)) {
                        huboExitoOpenWeather = true;
                        if (ciudadesNoEncontradas.add(claveNorm)) {
                            logErr("Ciudad " + ciudadConsulta + " no encontrada");
                        }
                    } else {
                        falloServicioOpenWeather = true;
                        if (motivoErrorOpenWeather == null) {
                            motivoErrorOpenWeather = e.getMessage();
                        }
                    }
                }
            }
            if (!ciudadesDistintas.isEmpty()) {
                actualizarEstadoOpenWeather(!falloServicioOpenWeather && huboExitoOpenWeather, motivoErrorOpenWeather);
            }

            // 4. Enviar PUT /api/clima/{idWS} por cada estación; al primer fallo de API_Central, saltar los restantes
            if (!falloApiCentral) {
                for (Map.Entry<String, String> entry : wsActuales.entrySet()) {
                    String idWs = entry.getKey();
                    String ciudad = entry.getValue();
                    ResultadoConsulta resultado = resultadosPorCiudad.get(normalizarCiudad(ciudad));

                    JSONObject cuerpo = construirJsonClima(ciudad, resultado);
                    if (enviarPutClima(idWs, cuerpo)) {
                        wsAnteriores.add(idWs);
                        registrarCambioAlertaWs(idWs, ciudad, cuerpo);
                    } else {
                        falloApiCentral = true;
                        break;
                    }
                }
            }

            if (!wsActuales.isEmpty() || !wsEliminadas.isEmpty()) {
                actualizarEstadoApiCentral(!falloApiCentral);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            logErr("Error inesperado en el ciclo de clima: "
                + (e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName()));
        }
    }

    /**
     * Detiene inmediatamente el planificador de consultas e interrumpe cualquier petición HTTP en curso.
     */
    public void detener() {
        if (!planificador.isShutdown()) {
            planificador.shutdownNow();
        }
    }

    /**
     * Lee una variable de entorno obligatoria; si falta o está vacía, muestra error y cierra el programa.
     *
     * @param nombre nombre de la variable de entorno
     * @return valor limpio (sin espacios alrededor) de la variable
     */
    private static String envObligatoria(String nombre) {
        String valor = System.getenv(nombre);
        if (valor == null || valor.trim().isEmpty()) {
            System.err.println("ERR: Falta la variable de entorno obligatoria " + nombre);
            System.exit(1);
        }
        return valor.trim();
    }

    /**
     * Imprime un mensaje por la salida estándar precedido por la hora actual y la etiqueta WM_W.
     *
     * @param texto mensaje a mostrar por consola
     */
    private static void log(String texto) {
        System.out.println("[" + LocalTime.now().withNano(0) + "] [WM_W] " + texto);
    }

    /**
     * Imprime un mensaje de error por la salida de error estándar precedido por la hora actual y la etiqueta WM_W.
     *
     * @param texto mensaje de error a mostrar
     */
    private static void logErr(String texto) {
        System.err.println("[" + LocalTime.now().withNano(0) + "] [WM_W] " + texto);
    }

    /**
     * Punto de entrada de WM_W: lee la configuración desde variables de entorno
     * ({@code OPENWEATHER_API_KEY}, {@code API_CENTRAL_URL}, {@code API_CENTRAL_KEY} y {@code FICHERO_CIUDADES})
     * y arranca el ciclo de consultas.
     *
     * @param args argumentos de línea de comandos (no se utilizan)
     */
    public static void main(String[] args) {
        String openWeatherKey = envObligatoria("OPENWEATHER_API_KEY");
        String apiCentralUrl = envObligatoria("API_CENTRAL_URL");
        String apiCentralKey = envObligatoria("API_CENTRAL_KEY");

        String rutaFichero = System.getenv("FICHERO_CIUDADES");
        if (rutaFichero == null || rutaFichero.trim().isEmpty()) {
            rutaFichero = "ciudades.txt";
        }

        WM_W app = new WM_W(openWeatherKey, apiCentralUrl, apiCentralKey, Path.of(rutaFichero.trim()));
        Runtime.getRuntime().addShutdownHook(new Thread(app::detener));
        app.start();
        app.ejecutarMenu();
    }
}