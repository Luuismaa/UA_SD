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
import java.util.regex.Pattern;

import org.json.JSONException;
import org.json.JSONObject;

/**
 * Módulo de clima ({@code WM_W}): lee {@code ciudades.txt} cada 4 segundos, consulta
 * OpenWeatherMap deduplicando ciudades y envía el estado a {@code API_Central}.
 */
public class WM_W {
    /** Constante de clase que fija en 4 segundos la espera entre consultas. */
    private static final int INTERVALO_SEGUNDOS = 4;
    /** Tope práctico de ciudades distintas para tener margen bajo 60 llamadas/minuto en la demo. */
    private static final int MAX_CIUDADES = 3;
    /** Tiempo máximo para abrir la conexión HTTP con API_Central. */
    private static final Duration TIMEOUT_CONEXION = Duration.ofSeconds(3);
    /** Tiempo máximo para completar una petición HTTP hacia API_Central. */
    private static final Duration TIMEOUT_PETICION = Duration.ofSeconds(5);
    /** Condiciones de OpenWeatherMap (weather[0].main) que activan alerta de LLUVIA. */
    private static final Set<String> CONDICIONES_LLUVIA = Set.of("Rain", "Drizzle", "Thunderstorm");
    /** Formato válido de identificador de estación. */
    private static final Pattern PATRON_ID_WS = Pattern.compile("WS-\\d{2}");

    /** Cliente HTTP encargado de comunicarse con la API de OpenWeatherMap. */
    private final OpenWeatherClient openWeatherClient;
    /** Cliente HTTP reutilizable para enviar PUT y DELETE a API_Central. */
    private final HttpClient apiCentralClient;
    /** URL base de API_Central sin barra final ni sufijo /api. */
    private final String apiCentralUrl;
    /** Clave Bearer utilizada para autenticar escrituras en API_Central. */
    private final String apiCentralKey;
    /** Ruta del fichero ciudades.txt que se relee en cada ciclo. */
    private final Path ficheroCiudades;
    /** Hilo planificador que ejecuta el ciclo cada 4 segundos sin usar Thread.sleep(). */
    private final ScheduledExecutorService planificador = Executors.newSingleThreadScheduledExecutor();
    /** Cerrojo para coordinar lecturas del ciclo y escrituras desde el menú sobre ciudades.txt. */
    private final Object lockFichero = new Object();

    // Estado previo para imprimir mensajes solo al cambiar de estado
    /** Estaciones enviadas en ciclos previos, para detectar cuáles se han quitado del fichero. */
    private final Set<String> wsAnteriores = new HashSet<>();
    /** Ciudades normalizadas que ya devolvieron 404, para no repetir el aviso en cada ciclo. */
    private final Set<String> ciudadesNoEncontradas = new HashSet<>();
    /** Líneas inválidas ya avisadas en ciudades.txt, para no repetir el aviso en cada ciclo. */
    private final Set<String> lineasInvalidasAvisadas = new HashSet<>();
    /** Último estado registrado por cada estación (NORMAL, ALERTA o ERROR). */
    private final Map<String, String> ultimoEstadoAlertaWs = new HashMap<>();
    /** Último rechazo HTTP 4xx registrado por cada estación, para evitar spam en consola. */
    private final Map<String, String> ultimoRechazoApiWs = new HashMap<>();
    /** Estado previo de OpenWeather (null en el primer ciclo, true si OK, false si caído). */
    private Boolean openWeatherOk = null;
    /** Estado previo de conectividad con API_Central (null en el primer ciclo, true si OK, false si caída). */
    private Boolean apiCentralOk = null;
    /** Estado previo de la lectura de ciudades.txt. */
    private Boolean ficheroOk = null;
    /** Indica si ya se avisó por superar el tope recomendado de ciudades distintas. */
    private boolean excesoCiudadesAvisado = false;

    /**
     * Clasificación del resultado de una llamada HTTP contra API_Central.
     */
    private enum TipoResultadoApi {
        /** Petición aceptada (2xx, o 404 en DELETE). */
        OK,
        /** Petición rechazada por API_Central con error del cliente (4xx). */
        RECHAZADA_4XX,
        /** Error de red/timeout o error 5xx de API_Central. */
        NO_DISPONIBLE
    }

    /**
     * Resultado estructurado de una petición PUT/DELETE hacia API_Central.
     *
     * @param tipo       categoría del resultado
     * @param statusCode código HTTP recibido ({@code 0} si hubo fallo de red/timeout)
     * @param detalle    detalle legible del error si no fue {@code OK}
     */
    private record ResultadoApi(TipoResultadoApi tipo, int statusCode, String detalle) {
        boolean esOk() {
            return tipo == TipoResultadoApi.OK;
        }

        boolean esRechazo4xx() {
            return tipo == TipoResultadoApi.RECHAZADA_4XX;
        }

        boolean esNoDisponible() {
            return tipo == TipoResultadoApi.NO_DISPONIBLE;
        }
    }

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

    /**
     * Guarda el mapa de estaciones en {@code ciudades.txt}. Intenta escritura temporal + renombrado
     * atómico y, si falla sobre un bind-mount de fichero único en Docker, escribe directamente.
     *
     * @param mapa mapa {@code idWS -> ciudad} a guardar
     * @throws IOException si falla la escritura en disco
     */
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
                // Respaldo para bind-mount de archivo único en Docker (rename sobre el mount devuelve EBUSY)
                Files.writeString(ficheroCiudades, sb.toString(), StandardCharsets.UTF_8);
            }
        }
    }

    /**
     * Muestra las opciones del panel interactivo de WM_W por consola.
     */
    private static void mostrarMenu() {
        System.out.println("\n--- PANEL DE CONTROL WM_W ---");
        System.out.println(" 1: Ver ciudades actuales");
        System.out.println(" 2: Asignar / cambiar ciudad de una WS");
        System.out.println(" 3: Quitar una WS");
        System.out.println("-----------------------------");
    }

    /**
     * Bucle interactivo por consola para consultar y editar {@code ciudades.txt} en caliente.
     */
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
                    if (!PATRON_ID_WS.matcher(idWs).matches()) {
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
        this.apiCentralUrl = apiCentralUrl.trim().replaceAll("/+$", "").replaceAll("/api$", "");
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
     * Lee el fichero {@code ciudades.txt} con formato {@code WS-03=Alicante,ES}, validando el
     * formato {@code WS-XX}. Las líneas inválidas se saltan avisando una sola vez.
     *
     * @return mapa {@code idWS -> ciudad} manteniendo el orden del fichero, o {@code null} si falla la lectura
     */
    private Map<String, String> leerFicheroCiudades() {
        synchronized (lockFichero) {
            try {
                List<String> lineas = Files.readAllLines(ficheroCiudades, StandardCharsets.UTF_8);
                Map<String, String> mapa = new LinkedHashMap<>();
                Set<String> invalidasEnCiclo = new HashSet<>();

                for (String linea : lineas) {
                    String limpia = linea.trim();
                    if (limpia.isEmpty() || limpia.startsWith("#")) {
                        continue;
                    }
                    int sep = limpia.indexOf('=');
                    if (sep <= 0 || sep == limpia.length() - 1) {
                        invalidasEnCiclo.add(limpia);
                        if (lineasInvalidasAvisadas.add(limpia)) {
                            logErr("Línea inválida en " + ficheroCiudades + " (se ignora): '" + limpia
                                    + "' (formato esperado: WS-XX=Ciudad,Pais)");
                        }
                        continue;
                    }
                    String idWs = limpia.substring(0, sep).trim();
                    String ciudad = limpia.substring(sep + 1).trim();
                    if (!PATRON_ID_WS.matcher(idWs).matches()) {
                        invalidasEnCiclo.add(limpia);
                        if (lineasInvalidasAvisadas.add(limpia)) {
                            logErr("ID inválido en " + ficheroCiudades + " (se ignora): '" + idWs
                                    + "' (use formato WS-XX)");
                        }
                        continue;
                    }
                    if (ciudad.isEmpty()) {
                        invalidasEnCiclo.add(limpia);
                        if (lineasInvalidasAvisadas.add(limpia)) {
                            logErr("Ciudad vacía en " + ficheroCiudades + " para " + idWs + " (se ignora)");
                        }
                        continue;
                    }
                    mapa.put(idWs, ciudad);
                }

                lineasInvalidasAvisadas.retainAll(invalidasEnCiclo);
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
     * Devuelve HELADA si temperatura &lt; 0, LLUVIA si la condición es Rain/Drizzle/Thunderstorm, o null.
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
     * Construye el JSON de {@code PUT /api/clima/{idWS}}.
     * Si hay error, se omite el campo {@code alerta} para que API_Central conserve la última alerta conocida.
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
     * @return {@link ResultadoApi} diferenciando éxito (2xx), rechazo (4xx) y fallo de red/5xx
     * @throws InterruptedException si el hilo se interrumpe durante la petición
     */
    private ResultadoApi enviarPutClima(String idWs, JSONObject cuerpo) throws InterruptedException {
        String idCodificado = URLEncoder.encode(idWs, StandardCharsets.UTF_8);
        String url = apiCentralUrl + "/api/clima/" + idCodificado;

        HttpRequest peticion = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(TIMEOUT_PETICION)
                .header("Authorization", "Bearer " + apiCentralKey)
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(cuerpo.toString(), StandardCharsets.UTF_8))
                .build();

        return ejecutarPeticionApi(peticion, false);
    }

    /**
     * Envía {@code DELETE /api/clima/{idWS}} a API_Central cuando una estación se quita de {@code ciudades.txt}.
     *
     * @param idWs identificador de la estación eliminada del fichero
     * @return {@link ResultadoApi} diferenciando éxito (2xx o 404), rechazo (4xx) y fallo de red/5xx
     * @throws InterruptedException si el hilo se interrumpe durante la petición
     */
    private ResultadoApi enviarDeleteClima(String idWs) throws InterruptedException {
        String idCodificado = URLEncoder.encode(idWs, StandardCharsets.UTF_8);
        String url = apiCentralUrl + "/api/clima/" + idCodificado;

        HttpRequest peticion = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(TIMEOUT_PETICION)
                .header("Authorization", "Bearer " + apiCentralKey)
                .DELETE()
                .build();

        return ejecutarPeticionApi(peticion, true);
    }

    /**
     * Ejecuta una petición HTTP hacia API_Central y clasifica su resultado.
     *
     * @param peticion       petición HTTP preparada
     * @param aceptar404Ok   {@code true} para tratar HTTP 404 como éxito (en DELETE)
     * @return resultado clasificado
     * @throws InterruptedException si el hilo se interrumpe durante la petición
     */
    private ResultadoApi ejecutarPeticionApi(HttpRequest peticion, boolean aceptar404Ok) throws InterruptedException {
        try {
            HttpResponse<String> resp = apiCentralClient.send(
                    peticion,
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            int status = resp.statusCode();
            if ((status >= 200 && status < 300) || (aceptar404Ok && status == 404)) {
                return new ResultadoApi(TipoResultadoApi.OK, status, null);
            }
            String detalle = extraerErrorApi(resp.body(), status);
            if (status >= 400 && status < 500) {
                return new ResultadoApi(TipoResultadoApi.RECHAZADA_4XX, status, detalle);
            }
            return new ResultadoApi(TipoResultadoApi.NO_DISPONIBLE, status, "HTTP " + status + ": " + detalle);
        } catch (IOException e) {
            return new ResultadoApi(TipoResultadoApi.NO_DISPONIBLE, 0, describirExcepcion(e));
        }
    }

    /**
     * Extrae el campo {@code error} de una respuesta JSON de API_Central o devuelve el cuerpo en bruto.
     */
    private static String extraerErrorApi(String cuerpo, int status) {
        if (cuerpo != null && !cuerpo.isBlank()) {
            try {
                String msg = new JSONObject(cuerpo).optString("error", "");
                if (!msg.isBlank()) {
                    return msg;
                }
            } catch (JSONException ignored) {
                return cuerpo.trim();
            }
            return cuerpo.trim();
        }
        return "HTTP " + status;
    }

    /**
     * Devuelve un texto legible para una excepción sin imprimir {@code null}.
     */
    private static String describirExcepcion(Throwable e) {
        if (e.getMessage() != null && !e.getMessage().isBlank()) {
            return e.getMessage();
        }
        Throwable causa = e.getCause();
        if (causa != null) {
            if (causa.getMessage() != null && !causa.getMessage().isBlank()) {
                return e.getClass().getSimpleName() + ": " + causa.getMessage();
            }
            return e.getClass().getSimpleName() + " (" + causa.getClass().getSimpleName() + ")";
        }
        return e.getClass().getSimpleName();
    }

    /**
     * Registra un rechazo 4xx de API_Central para una estación sin repetir el mensaje en cada ciclo.
     */
    private void registrarRechazoApi(String idWs, ResultadoApi res) {
        String clave = res.statusCode() + ":" + res.detalle();
        if (!clave.equals(ultimoRechazoApiWs.put(idWs, clave))) {
            String extra = res.statusCode() == 401 ? " (revise API_CENTRAL_KEY)" : "";
            logErr("API_Central rechaza " + idWs + " (HTTP " + res.statusCode() + "): " + res.detalle() + extra);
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
     * @param estaOk  {@code true} si API_Central respondió (sin fallo de red ni 5xx) en este ciclo
     * @param detalle detalle del error de conexión o 5xx cuando {@code estaOk} es {@code false}
     */
    private void actualizarEstadoApiCentral(boolean estaOk, String detalle) {
        String sufijo = (detalle != null && !detalle.isBlank()) ? " (" + detalle + ")" : "";
        if (apiCentralOk == null) {
            if (!estaOk) {
                logErr("API_Central no responde" + sufijo);
            }
        } else if (apiCentralOk && !estaOk) {
            logErr("API_Central no responde" + sufijo);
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
     * el estado en API_Central. Los rechazos 4xx se informan sin interrumpir el resto del ciclo;
     * solo los fallos de conexión o 5xx marcan a API_Central como no disponible.
     */
    private void ejecutarCiclo() {
        try {
            Map<String, String> wsActuales = leerFicheroCiudades();
            if (wsActuales == null) {
                return;
            }
            boolean falloConexionApi = false;
            String detalleFalloApi = null;

            // 1. Borrar de API_Central las WS que ya no están en ciudades.txt
            Set<String> wsEliminadas = new HashSet<>(wsAnteriores);
            wsEliminadas.removeAll(wsActuales.keySet());
            for (String idWs : wsEliminadas) {
                ResultadoApi res = enviarDeleteClima(idWs);
                if (res.esOk()) {
                    wsAnteriores.remove(idWs);
                    ultimoEstadoAlertaWs.remove(idWs);
                    ultimoRechazoApiWs.remove(idWs);
                } else if (res.esRechazo4xx()) {
                    registrarRechazoApi(idWs, res);
                } else {
                    falloConexionApi = true;
                    detalleFalloApi = res.detalle();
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

            // 4. Enviar PUT /api/clima/{idWS} por cada estación; 4xx no corta el bucle, conexión/5xx sí
            if (!falloConexionApi) {
                for (Map.Entry<String, String> entry : wsActuales.entrySet()) {
                    String idWs = entry.getKey();
                    String ciudad = entry.getValue();
                    ResultadoConsulta resultado = resultadosPorCiudad.get(normalizarCiudad(ciudad));

                    JSONObject cuerpo = construirJsonClima(ciudad, resultado);
                    ResultadoApi res = enviarPutClima(idWs, cuerpo);
                    if (res.esOk()) {
                        wsAnteriores.add(idWs);
                        ultimoRechazoApiWs.remove(idWs);
                        registrarCambioAlertaWs(idWs, ciudad, cuerpo);
                    } else if (res.esRechazo4xx()) {
                        registrarRechazoApi(idWs, res);
                    } else {
                        falloConexionApi = true;
                        detalleFalloApi = res.detalle();
                        break;
                    }
                }
            }

            if (!wsActuales.isEmpty() || !wsEliminadas.isEmpty()) {
                actualizarEstadoApiCentral(!falloConexionApi, detalleFalloApi);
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