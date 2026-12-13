package wm.ws.monitor;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Set;

import org.json.JSONException;
import org.json.JSONObject;
/**
 * Persistencia segura del token de la estación en {@code DIR_TOKEN/token_<id>.json} (D13).
 * Escribe en un fichero temporal, lo renombra atómicamente y fija permisos {@code 600} si es POSIX.
 */
public class TokenStore {
    /**
     * Datos del token almacenados en disco.
     *
     * @param token     token opaco emitido por WM_Registry (nunca se muestra en consola)
     * @param caducidad fecha de expiración en formato ISO-8601
     */
    public record TokenData(
        String token, 
        String caducidad
    ){ }

    private static final Set<PosixFilePermission> PERMISOS_600 = PosixFilePermissions.fromString("rw-------");

    private final Path directorio;
    private final Path ficheroToken;

    private static void aplicarPermisos600(Path ruta) {
        try {
            Files.setPosixFilePermissions(ruta, PERMISOS_600);
        } catch (UnsupportedOperationException | IOException ignored) {
            // En sistemas no POSIX (p. ej. Windows) no existen permisos UNIX
        }
    }
    /**
     * Crea el almacén de token para una estación concreta.
     *
     * @param directorio directorio destino ({@code DIR_TOKEN})
     * @param idWS       identificador de la estación (por ejemplo, {@code WS-03})
     */
    public TokenStore(Path directorio, String idWS) {
        this.directorio = directorio;
        this.ficheroToken = directorio.resolve("token_" + idWS + ".json");
    }
    /**
     * Guarda token y caducidad mediante escritura temporal y renombrado atómico.
     * @param datos token y caducidad a persistir
     * @throws IOException si falla la escritura en disco
     */
    public synchronized void guardar(TokenData datos) throws IOException {
        Files.createDirectories(directorio);
        JSONObject json = new JSONObject();
        json.put("token", datos.token());
        json.put("caducidad", datos.caducidad() != null ? datos.caducidad() : JSONObject.NULL);
        Path temporal = Files.createTempFile(directorio, ficheroToken.getFileName().toString() + ".", ".tmp");
        try {
            aplicarPermisos600(temporal);
            Files.writeString(temporal, json.toString(2), StandardCharsets.UTF_8);
            aplicarPermisos600(temporal);
            try {
                Files.move(temporal, ficheroToken, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temporal, ficheroToken, StandardCopyOption.REPLACE_EXISTING);
            }
            aplicarPermisos600(ficheroToken);
        } catch (IOException e) {
            Files.deleteIfExists(temporal);
            throw e;
        }
    }
    /**
     * Carga el token almacenado si existe y contiene un JSON válido.
     * @return datos del token o {@code null} si no existe o está dañado
     */
    public synchronized TokenData cargar() {
        if (!Files.exists(ficheroToken)) {
            return null;
        }
        try {
            String contenido = Files.readString(ficheroToken, StandardCharsets.UTF_8);
            JSONObject json = new JSONObject(contenido);
            String token = json.optString("token", "");
            if (token.isBlank()) {
                return null;
            }
            String caducidad = json.isNull("caducidad") ? null : json.optString("caducidad", null);
            return new TokenData(token, caducidad);
        } catch (IOException | JSONException e) {
            return null;
        }
    }
    /**
     * Elimina el fichero de token del disco si existe.
     * @throws IOException si ocurre un fallo al borrarlo
     */
    public synchronized void borrar() throws IOException {
        Files.deleteIfExists(ficheroToken);
    }
}
