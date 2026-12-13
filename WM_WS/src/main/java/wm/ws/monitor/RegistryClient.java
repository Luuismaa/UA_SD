package wm.ws.monitor;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import javax.net.ssl.SSLContext;

import org.json.JSONException;
import org.json.JSONObject;

/**
 * Cliente HTTPS para WM_Registry que reutiliza el {@link SSLContext} de
 * {@link wm.common.security.ConfiguracionTLS} con verificación de hostname activa
 * y autenticación Bearer. Nunca imprime tokens ni claves en consola.
 */
public class RegistryClient {
    private static final Duration TIMEOUT_CONEXION = Duration.ofSeconds(3);
    private static final Duration TIMEOUT_PETICION = Duration.ofSeconds(5);

    /**
     * Resultado estructurado de una petición a WM_Registry.
     *
     * @param statusCode código HTTP devuelto
     * @param token      token emitido (en alta o renovación correcta; {@code null} en otro caso)
     * @param expiraEn   fecha ISO-8601 de caducidad devuelta por el Registry
     * @param error      mensaje de error del servidor si la operación falló
     */
    public record RespuestaRegistry(
        int statusCode, 
        String token, 
        String expiraEn, 
        String error
    ){ }

    private final String baseUrl;
    private final String apiKey;
    private final HttpClient httpClient;

    /**
     * Construye el cliente HTTPS usando el contexto TLS compartido del Monitor.
     *
     * @param registryUrl URL base de WM_Registry ({@code https://...})
     * @param apiKey      clave Bearer ({@code REGISTRY_API_KEY})
     * @param contextoTLS contexto TLS cliente (de {@code ConfiguracionTLS.clienteDesdeEntorno()}),
     *                    o {@code null} solo en modo desarrollo explícito
     */
    public RegistryClient(String registryUrl, String apiKey, SSLContext contextoTLS) {
        this.baseUrl = registryUrl.endsWith("/")
                ? registryUrl.substring(0, registryUrl.length() - 1)
                : registryUrl;
        this.apiKey = apiKey;

        HttpClient.Builder builder = HttpClient.newBuilder()
                .connectTimeout(TIMEOUT_CONEXION);
        if (contextoTLS != null) {
            builder.sslContext(contextoTLS);
        }
        this.httpClient = builder.build();
    }

    /**
     * Da de alta la estación en WM_Registry ({@code POST /estaciones}).
     */
    public RespuestaRegistry registrar(String idWS, String ubicacion) throws IOException, InterruptedException {
        JSONObject body = new JSONObject();
        body.put("id", idWS);
        body.put("ubicacion", ubicacion);

        HttpRequest peticion = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/estaciones"))
                .timeout(TIMEOUT_PETICION)
                .header("Authorization", "Bearer " + apiKey)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body.toString(), StandardCharsets.UTF_8))
                .build();
        return ejecutar(peticion);
    }

    /**
     * Renueva el token en WM_Registry ({@code PUT /estaciones/:id/token}).
     */
    public RespuestaRegistry renovarToken(String idWS, String tokenActual) throws IOException, InterruptedException {
        JSONObject body = new JSONObject();
        body.put("tokenActual", tokenActual);

        String idCodificado = URLEncoder.encode(idWS, StandardCharsets.UTF_8);
        HttpRequest peticion = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/estaciones/" + idCodificado + "/token"))
                .timeout(TIMEOUT_PETICION)
                .header("Authorization", "Bearer " + apiKey)
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body.toString(), StandardCharsets.UTF_8))
                .build();

        return ejecutar(peticion);
    }

    /**
     * Da de baja la estación en WM_Registry ({@code DELETE /estaciones/:id}).
     */
    public RespuestaRegistry darDeBaja(String idWS) throws IOException, InterruptedException {
        String idCodificado = URLEncoder.encode(idWS, StandardCharsets.UTF_8);
        HttpRequest peticion = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/estaciones/" + idCodificado))
                .timeout(TIMEOUT_PETICION)
                .header("Authorization", "Bearer " + apiKey)
                .DELETE()
                .build();

        return ejecutar(peticion);
    }

    private RespuestaRegistry ejecutar(HttpRequest peticion) throws IOException, InterruptedException {
        HttpResponse<String> resp;
        try {
            resp = httpClient.send(peticion, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new IOException(describirExcepcion(e), e);
        }

        int status = resp.statusCode();
        String cuerpo = resp.body();
        String token = null;
        String expiraEn = null;
        String error = null;

        if (cuerpo != null && !cuerpo.isBlank()) {
            try {
                JSONObject json = new JSONObject(cuerpo);
                if (!json.isNull("token")) {
                    token = json.optString("token", null);
                }
                if (!json.isNull("expiraEn")) {
                    expiraEn = json.optString("expiraEn", null);
                }
                if (!json.isNull("error")) {
                    error = json.optString("error", null);
                }
            } catch (JSONException e) {
                if (status < 200 || status >= 300) {
                    error = cuerpo;
                }
            }
        }
        return new RespuestaRegistry(status, token, expiraEn, error);
    }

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
}