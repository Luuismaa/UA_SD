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
import org.json.JSONObject;
/**
 * Cliente HTTP para consultar el estado meteorológico actual en OpenWeatherMap.
 * 
 */
public class OpenWeatherClient {
    /** URL base del endpoint de tiempo actual de OpenWeatherMap. */
    private static final String BASE_URL = "https://api.openweathermap.org/data/2.5/weather";
    /**
     * Resumen estructurado de los datos meteorológicos devueltos por OpenWeatherMap.
     *
     * @param ciudad       nombre de la ciudad devuelto por la API
     * @param pais         código ISO de país (por ejemplo, {@code "ES"})
     * @param temperaturaC temperatura actual en grados Celsius
     * @param sensacionC   sensación térmica en grados Celsius
     * @param humedadPct   humedad relativa en porcentaje ({@code 0-100})
     * @param vientoMs     velocidad del viento en metros por segundo
     * @param lluvia1hMm   precipitación acumulada en la última hora en milímetros
     * @param condicion    categoría meteorológica principal (por ejemplo, {@code "Rain"}, {@code "Clear"})
     * @param descripcion  descripción textual del tiempo en español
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
     * Guarda la clave y construye el Httpclient con un límite máximo de 10 segundos para establecer la conexión.
     * Si openweather no responde al intento de conexión en ese tiempo, falla.
     */
    public OpenWeatherClient(String apiKey){
        this.apiKey = apiKey;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();
    }
    /**
     * Realiza una petición HTTP GET real a OpenWeatherMap para la ciudad indicada.
     *
     * @param ciudad nombre de la ciudad (por ejemplo, {@code "Alicante,ES"})
     * @return objeto {@link DatosClima} con la información meteorológica parseada
     * @throws IOException          si ocurre un error de red o si la API responde con un código distinto de {@code 200}
     * @throws InterruptedException si el hilo se interrumpe mientras espera la respuesta HTTP
     */
    public DatosClima consultar(String ciudad) throws IOException, InterruptedException {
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
                .timeout(Duration.ofSeconds(10))
                .GET()
                .build();
        //Envía la petición por internet espera la respuesta y convierte los bytes a String
        HttpResponse<String> respuesta = httpClient.send(peticion, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (respuesta.statusCode() != 200) {
            String detalle = extraerMensajeError(respuesta.body());
            //401 clave inválida, 404 ciudad inexistente, 500 fallo del servidor
            throw new IOException("OpenWeather devolvió HTTP " + respuesta.statusCode() + ": " + detalle);
        }

        return parsearRespuesta(respuesta.body());
    }

    /**
     * Convierte el cuerpo JSON devuelto por OpenWeatherMap en una instancia de {@link DatosClima}.
     *
     * @param cuerpoJson cadena JSON de respuesta de la API
     * @return instancia de {@link DatosClima} con los campos extraídos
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
        //Extraela velocidad del viento
        double viento;
        if(wind != null){
            viento = wind.optDouble("speed", 0.0);
        }
        else{
            viento = 0.0;
        }
        //Lee el bloque rain para saber si está lloviendo o no
        JSONObject rain = root.optJSONObject("rain");
        double lluvia1h;
        if(rain!=null){
            lluvia1h = rain.optDouble("1h", 0.0);
        }
        else{
            lluvia1h = 0.0;
        }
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
     * Extrae el campo {@code message} de una respuesta JSON de error de OpenWeatherMap,
     * o devuelve el cuerpo en bruto si no es un JSON válido.
     *
     * @param cuerpo contenido de la respuesta de error
     * @return mensaje descriptivo del error
     */
    private static String extraerMensajeError(String cuerpo) {
        try {
            return new JSONObject(cuerpo).optString("message", cuerpo);
        } catch (Exception e) {
            return cuerpo;
        }
    }
}
