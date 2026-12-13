package wm.central;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.HexFormat;

/**
 * Comprueba si las credenciales que presenta un Monitor son válidas (diseño §5).
 *
 * Es lógica pura: recibe lo que hay en la BD y lo que ha llegado por el socket, y devuelve un
 * veredicto. No toca la BD, ni la red, ni el estado de las estaciones (eso es de
 * RegistroEstaciones). Por eso se puede probar sola y es fácil de razonar.
 *
 * Quién hace qué con el token:
 *  - El Registry lo GENERA (32 bytes aleatorios en hex), se lo da UNA vez al Monitor y guarda en
 *    la BD solo su SHA-256 (token_hash) y su caducidad (token_expira).
 *  - El Monitor lo GUARDA (en un fichero) y lo PRESENTA en cada AUTH.
 *  - La Central lo COMPRUEBA: calcula el SHA-256 de lo que recibe y lo compara con token_hash.
 *    La Central nunca ve el token guardado en ningún sitio: solo el que le llega en el AUTH.
 */
public final class Autenticador {

    private Autenticador() { }

    /**
     * Las comprobaciones del AUTH, en el orden del diseño. La primera que falla decide el motivo.
     *
     * El orden importa: la información "delicada" solo se le dice a quien ya ha demostrado que
     * tiene el token correcto. Alguien con un token inventado recibe TOKEN_INVALIDO y no se entera
     * de si el token de verdad está caducado ni de si la WS está revocada.
     *
     * @param cred   lo que hay en la BD para ese id (null si no existe la fila)
     * @param token  el token recibido en el AUTH/REAUTH
     * @param reauth true si es REAUTH (desde el menú): una WS revocada puede volver con él
     * @param ahora  el instante actual (se pasa como parámetro para poder probarlo con otras horas)
     * @return OK, o el motivo del rechazo
     */
    public static ResultadoAuth verificar(BaseDatos.Credenciales cred, String token, boolean reauth, Instant ahora) {
        //1) ¿Está dada de alta en el Registry? (una fila con registrada = 0 es una baja o una WS de la R1)
        if (cred == null || !cred.registrada()) {
            return ResultadoAuth.NO_REGISTRADA;
        }
        //2) ¿Es su token? Se compara el hash del recibido con el guardado
        if (cred.tokenHash() == null || !mismoHash(hashToken(token), cred.tokenHash())) {
            return ResultadoAuth.TOKEN_INVALIDO;
        }
        //3) ¿Sigue vigente? Si no hay fecha o no se entiende, se trata como caducado: renovarlo
        //   (PUT del Registry) escribe una fecha nueva y lo arregla. Ante la duda, se rechaza
        if (caducado(cred.tokenExpira(), ahora)) {
            return ResultadoAuth.TOKEN_CADUCADO;
        }
        //4) ¿Le han revocado las claves? Solo un REAUTH (que pide el operario desde el menú) la recupera
        if (!reauth && cred.revocada()) {
            return ResultadoAuth.REVOCADA;
        }
        return ResultadoAuth.OK;
    }

    /**
     * SHA-256 del token, en hexadecimal en minúsculas: exactamente lo mismo que guarda el Registry
     * (crypto.createHash("sha256").update(token).digest("hex") en Node). El hash se calcula sobre
     * el texto del token (sus 64 caracteres hex en UTF-8), no sobre los 32 bytes que representa.
     */
    public static String hashToken(String token) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            //Todas las JVM traen SHA-256 por especificación: no puede pasar
            throw new IllegalStateException("SHA-256 no disponible", e);
        }
    }

    /**
     * Compara dos hashes en tiempo constante (MessageDigest.isEqual recorre siempre todos los
     * bytes). Un equals() normal para en el primer carácter distinto, y midiendo cuánto tarda la
     * respuesta se podría ir deduciendo el valor carácter a carácter (ataque de temporización).
     * Es lo mismo que hace el Registry con crypto.timingSafeEqual.
     */
    private static boolean mismoHash(String calculado, String guardado) {
        return MessageDigest.isEqual(calculado.getBytes(StandardCharsets.US_ASCII),
                guardado.toLowerCase().getBytes(StandardCharsets.US_ASCII));
    }

    /**
     * ¿Ha pasado ya la fecha de caducidad? token_expira la escribe el Registry con zona horaria
     * (2026-12-12T18:00:00+01:00): OffsetDateTime la entiende y toInstant() la pasa a un instante
     * absoluto, así que da igual en qué zona horaria esté cada proceso.
     * El Registry y la Central corren en la misma máquina (el EC2): comparten el reloj.
     */
    private static boolean caducado(String tokenExpira, Instant ahora) {
        if (tokenExpira == null) {
            return true;
        }
        try {
            return !ahora.isBefore(OffsetDateTime.parse(tokenExpira).toInstant());
        } catch (DateTimeParseException e) {
            return true;
        }
    }
}
