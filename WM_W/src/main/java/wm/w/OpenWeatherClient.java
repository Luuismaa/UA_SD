package wm.w;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

/**
- Cliente HTTP para consultar el estado meteorológico actual en OpenWeatherMap.
 */
public class OpenWeatherClient {
    /** Código de error cuando OpenWeather devuelve HTTP 404 (ciudad inexistente). */
    public static final String ERROR_CIUDAD_NO_ENCONTRADA = "CIUDAD_NO_ENCONTRADA";

    /** Código de error para fallos de red, timeout, JSON inválido u otros códigos HTTP. */
    public static final String ERROR_NO_DISPONIBLE = "OPENWEATHER_NO_DISPONIBLE";

    /** URL base del endpoint de tiempo actual de OpenWeatherMap. */
    private static final String BASE_URL = "https://api.openweathermap.org/data/2.5/weather";

    /** Tiempo máximo para establecer la conexión HTTP (D16: 3 segundos). */
    private static final Duration TIMEOUT_CONEXION = Duration.ofSeconds(3);

    /** Tiempo máximo para recibir la respuesta completa de la petición (D16: 5 segundos). */
    private static final Duration TIMEOUT_PETICION = Duration.ofSeconds(5);

    /**
- Excepción específica de OpenWeather que clasifica los errores
     */
    public static class OpenWeatherException extends IOException {
        /** Código de error del contrato (§9): {@code CIUDAD_NO_ENCONTRADA} o {@code OPENWEATHER_NO_DISPONIBLE}. */
        private final String codigoError;

        /**
- Crea una excepción de OpenWeather con su código de error y mensaje descriptivo.
         *
- @param codigoError código de error clasificado para API_Central
- @param message     detalle legible del fallo
         */
        public OpenWeatherException(String codigoError, String message) {
            super(message);
            this.codigoError = codigoError;
        }

        /**
- Crea una excepción de OpenWeather conservando la excepción original que provocó el fallo.
         *
- @param codigoError código de error clasificado para API_Central
- @param message     detalle legible del fallo
- @param cause       excepción original (por ejemplo, {@link IOException} o {@link JSONException})
         */
        public OpenWeatherException(String codigoError, String message, Throwable cause) {
            super(message, cause);
            this.codigoError = codigoError;
        }

        /**
- Devuelve el código de error clasificado según el contrato de API_Central.
         *
- @return código de error ({@code CIUDAD_NO_ENCONTRADA} o {@code OPENWEATHER_NO_DISPONIBLE})
         */
        public String getCodigoError() {
            return codigoError;
        }
    }

    /**
- Resumen estructurado de los datos meteorológicos devueltos por OpenWeatherMap.
     *
- @param ciudad       nombre de la ciudad devuelto por la API
- @param pais         código ISO de país (por ejemplo, {@code "ES"})
- @param temperaturaC temperatura actual en grados Celsius
- @param sensacionC   sensación térmica en grados Celsius
- @param humedadPct   humedad relativa en porcentaje ({@code 0-100})
- @param vientoMs     velocidad del viento en metros por segundo
- @param lluvia1hMm   precipitación acumulada en la última hora en milímetros
- @param condicion    categoría meteorológica principal (por ejemplo, {@code "Rain"}, {@code "Clear"})
- @param descripcion  descripción textual del tiempo en español
     */
    public record DatosClima(
            String ciudad,
            String pais,
            double temperaturaC,
            double sensacionC,
            int humedadPct,
            double vientoMs,
            double lluvia1hMm,
            String condicion,
            String descripcion
    ) { }

    /** Clave de autenticación de la API de OpenWeatherMap. */
    private final String apiKey;

    /** Cliente HTTP reutilizable configurado con timeout de conexión. */
    private final HttpClient httpClient;

    /**
- Guarda la clave y construye el HttpClient con un límite máximo de 3 segundos para establecer la conexión.
- Si OpenWeather no responde al intento de conexión en ese tiempo, falla.
     *
- @param apiKey clave de API válida de OpenWeatherMap
     */
    public OpenWeatherClient(String apiKey) {
        this.apiKey = apiKey;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(TIMEOUT_CONEXION)
                .build();
    }

    /**
- Realiza una petición HTTP GET real a OpenWeatherMap para la ciudad indicada.
     *
- @param ciudad nombre de la ciudad (por ejemplo, {@code "Alicante,ES"})
- @return objeto {@link DatosClima} con la información meteorológica parseada
- @throws OpenWeatherException si la ciudad no existe ({@code 404}) o OpenWeather no está disponible
- @throws InterruptedException si el hilo se interrumpe mientras espera la respuesta HTTP
     */
    public DatosClima consultar(String ciudad) throws OpenWeatherException, InterruptedException {
        //Codifica la ciudad para que no se rompa si lleva espacios o tildes la URL
        String ciudadCodificada = URLEncoder.encode(ciudad, StandardCharsets.UTF_8);
        //Lo mismo pero para la API key
        String keyCodificada = URLEncoder.encode(apiKey, StandardCharsets.UTF_8);
        //Monta la url final añadiendo los parámetros de la ciudad, clave, sistema métrico e idioma
        String url = BASE_URL + "?q=" + ciudadCodificada + "&appid=" + keyCodificada + "&units=metric&lang=es";
        //Prepara el objeto de petición
        HttpRequest peticion = HttpRequest.newBuilder()
                //Asigna la url construida
                .uri(URI.create(url))
                //tiempo total máximo esperando a que llegue la respuesta
                .timeout(TIMEOUT_PETICION)
                .GET()
                .build();
        //Envía la petición por internet espera la respuesta y convierte los bytes a String
        HttpResponse<String> respuesta;
        try {
            respuesta = httpClient.send(
                    peticion,
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new OpenWeatherException(ERROR_NO_DISPONIBLE, "Error de red o timeout con OpenWeather: " + e.getMessage(), e);
        }
        //Comprueba el código HTTP devuelto por OpenWeather
        int status = respuesta.statusCode();
        //Si es 404 la ciudad escrita en ciudades.txt no existe
        if (status == 404) {
            throw new OpenWeatherException(ERROR_CIUDAD_NO_ENCONTRADA, "Ciudad no encontrada: " + ciudad);
        }
        //Cualquier otro código distinto de 200 se trata como fallo del servicio
        if (status != 200) {
            String detalle = extraerMensajeError(respuesta.body());
            throw new OpenWeatherException(ERROR_NO_DISPONIBLE, "OpenWeather devolvió HTTP " + status + ": " + detalle);
        }
        //Parsea el JSON y clasifica un JSON roto como servicio no disponible
        try {
            return parsearRespuesta(respuesta.body());
        } catch (JSONException e) {
            throw new OpenWeatherException(ERROR_NO_DISPONIBLE, "Respuesta JSON inválida de OpenWeather: " + e.getMessage(), e);
        }
    }

    /**
- Convierte el cuerpo JSON devuelto por OpenWeatherMap en una instancia de {@link DatosClima}.
     *
- @param cuerpoJson cadena JSON de respuesta de la API
- @return instancia de {@link DatosClima} con los campos extraídos
     */
    private DatosClima parsearRespuesta(String cuerpoJson) {
        //Convierte la cadena de texto en un objeto JSON
        JSONObject root = new JSONObject(cuerpoJson);
        //Lee el campo name si no hay pone Desconocida
        String nombre = root.optString("name", "Desconocida");
        //Entra en el bloque "sys" (si existe) y saca "country" (ej. "ES").
        JSONObject sys = root.optJSONObject("sys");
        String pais;
        if (sys != null) {
            pais = sys.optString("country", "");
        } else {
            pais = "";
        }
        //Lee el bloque main donde están las temperaturas
        JSONObject main = root.getJSONObject("main");
        //Extrae la temperatura
        double temp = main.getDouble("temp");
        //Extrae la sensación, si no hay reutiliza temp
        double sensacion = main.optDouble("feels_like", temp);
        //Extrae el porcentaje de humedad 0 si no viene nada
        int humedad = main.optInt("humidity", 0);
        //Lee el bloque wind
        JSONObject wind = root.optJSONObject("wind");
        //Extrae la velocidad del viento
        double viento;
        if (wind != null) {
            viento = wind.optDouble("speed", 0.0);
        } else {
            viento = 0.0;
        }
        //Lee el bloque rain para saber si está lloviendo o no
        JSONObject rain = root.optJSONObject("rain");
        double lluvia1h;
        if (rain != null) {
            lluvia1h = rain.optDouble("1h", 0.0);
        } else {
            lluvia1h = 0.0;
        }
        //Valores por defecto por si el bloque weather viene vacío o ausente
        String condicion = "Desconocida";
        String descripcion = "";
        JSONArray weather = root.optJSONArray("weather");
        //Comprobamos que la lista no está vacía
        if (weather != null && !weather.isEmpty()) {
            JSONObject primero = weather.getJSONObject(0);
            condicion = primero.optString("main", condicion);
            descripcion = primero.optString("description", "");
        }
        return new DatosClima(nombre, pais, temp, sensacion, humedad, viento, lluvia1h, condicion, descripcion);
    }

    /**
- Extrae el campo {@code message} de una respuesta JSON de error de OpenWeatherMap,
- o devuelve el cuerpo en bruto si no es un JSON válido.
     *
- @param cuerpo contenido de la respuesta de error
- @return mensaje descriptivo del error
     */
    private static String extraerMensajeError(String cuerpo) {
        try {
            return new JSONObject(cuerpo).optString("message", cuerpo);
        } catch (Exception e) {
            return cuerpo;
        }
    }
}