package wm.common.security;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Base64;

import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * Cifrado simétrico de los mensajes entre WM_Central y las WS (Kafka y socket), con AES-256-GCM.
 *
 * La usan los dos extremos (Central, y Monitor + Engine), así los dos cifran exactamente igual.
 *
 * Formato de un mensaje cifrado (texto, para que quepa en un String de Kafka o en una trama):
 *
 *     "ENC#" + Base64( IV[12 bytes] | texto cifrado | tag[16 bytes] )
 *
 *   - ENC#  : marca que el mensaje va cifrado (decisión D8 del diseño).
 *   - IV    : número aleatorio distinto en cada mensaje. No es secreto; viaja con el mensaje
 *             porque el receptor lo necesita para descifrar.
 *   - tag   : "LRC con clave" que calcula GCM. Si al descifrar no coincide (otra clave o
 *             mensaje alterado), Java lanza AEADBadTagException.
 *   - Base64: convierte los bytes en texto. Sin él, un byte 0x03 del cifrado se confundiría con
 *             el ETX de nuestras tramas. Su alfabeto (A-Z a-z 0-9 + / =) no incluye '#', así que
 *             no rompe los mensajes CODIGO#campo#campo.
 *
 * Las claves también viajan y se guardan en Base64 (32 bytes = 256 bits). Nunca están escritas
 * en el código: se generan en tiempo de ejecución con generarClave().
 *
 * Clase sin estado: todos los métodos son estáticos y se pueden llamar desde varios hilos a la vez.
 */
public final class Cifrado {

    /** Prefijo que llevan todos los mensajes cifrados. */
    public static final String PREFIJO = "ENC#";

    /**
     * Algoritmo/modo/relleno. Hay que escribirlo completo: Cipher.getInstance("AES") a secas
     * usaría el modo ECB, que deja ver los patrones (el mismo texto daría siempre el mismo cifrado).
     * GCM no necesita relleno, por eso NoPadding.
     */
    private static final String TRANSFORMACION = "AES/GCM/NoPadding";

    /** Tamaño de la clave AES: 256 bits (32 bytes). */
    private static final int BITS_CLAVE = 256;
    private static final int BYTES_CLAVE = BITS_CLAVE / 8;

    /** Tamaño del IV recomendado para GCM: 12 bytes. */
    private static final int BYTES_IV = 12;

    /** Tamaño del tag de autenticación: 128 bits (16 bytes), el máximo y el recomendado. */
    private static final int BITS_TAG = 128;
    private static final int BYTES_TAG = BITS_TAG / 8;

    /**
     * Generador de números aleatorios criptográfico (imposibles de predecir).
     * Nunca usar java.util.Random ni Math.random() para claves o IVs: son predecibles.
     * SecureRandom se puede compartir entre hilos.
     */
    private static final SecureRandom ALEATORIO = new SecureRandom();

    /** Clase de utilidad: no se crean objetos de ella. */
    private Cifrado() { }

    /**
     * Genera una clave AES-256 nueva y aleatoria.
     *
     * La usa la Central en cada autenticación correcta que necesite clave nueva (primer AUTH,
     * REAUTH o tras una revocación). Cada WS recibe la suya, distinta de las demás.
     *
     * @return la clave en Base64 (44 caracteres), lista para guardar en la BD o enviar en AUTH_OK
     */
    public static String generarClave() {
        try {
            KeyGenerator generador = KeyGenerator.getInstance("AES");
            //256 bits, usando nuestro generador criptográfico como fuente de aleatoriedad
            generador.init(BITS_CLAVE, ALEATORIO);
            SecretKey clave = generador.generateKey();
            return Base64.getEncoder().encodeToString(clave.getEncoded());
        } catch (GeneralSecurityException e) {
            //Todo Java 17 trae AES: si falla aquí, la instalación de Java está rota
            throw new IllegalStateException("AES no disponible en esta JVM", e);
        }
    }

    /**
     * Cifra un mensaje con la clave de una WS.
     *
     * Pasos:
     *   1. Genera un IV aleatorio nuevo (así el mismo texto nunca da el mismo cifrado).
     *   2. Cifra el texto con AES-GCM; Java añade el tag de 16 bytes al final del cifrado.
     *   3. Junta IV + cifrado + tag en un solo array y lo pasa a Base64.
     *   4. Le pone delante el prefijo "ENC#".
     *
     * @param texto    mensaje en claro, p. ej. "TELEMETRIA#WS-03#12.4#186.0"
     * @param claveB64 clave AES de esa WS, en Base64
     * @return el mensaje cifrado: "ENC#..."
     * @throws IllegalArgumentException si la clave no es Base64 válido o no mide 32 bytes
     *         (es un error de programación o de configuración, no de comunicación)
     */
    public static String cifrar(String texto, String claveB64) {
        SecretKey clave = decodificarClave(claveB64);

        //1) IV aleatorio de 12 bytes, nuevo para este mensaje
        byte[] iv = new byte[BYTES_IV];
        ALEATORIO.nextBytes(iv);

        try {
            //2) Cifrar. Se crea un Cipher nuevo en cada llamada porque Cipher NO se puede
            //   compartir entre hilos (guarda estado interno mientras cifra)
            Cipher cipher = Cipher.getInstance(TRANSFORMACION);
            cipher.init(Cipher.ENCRYPT_MODE, clave, new GCMParameterSpec(BITS_TAG, iv));
            //doFinal devuelve el texto cifrado con el tag ya pegado al final
            byte[] cifradoConTag = cipher.doFinal(texto.getBytes(StandardCharsets.UTF_8));

            //3) IV | cifrado | tag en un único array
            byte[] paquete = ByteBuffer.allocate(iv.length + cifradoConTag.length)
                    .put(iv)
                    .put(cifradoConTag)
                    .array();

            //4) A texto y con el prefijo
            return PREFIJO + Base64.getEncoder().encodeToString(paquete);
        } catch (GeneralSecurityException e) {
            //Con una clave ya validada y AES/GCM disponible, cifrar no puede fallar
            throw new IllegalStateException("Error inesperado al cifrar", e);
        }
    }

    /**
     * Descifra un mensaje "ENC#..." con la clave de una WS.
     *
     * Pasos (los de cifrar() al revés):
     *   1. Comprueba que empieza por "ENC#" y quita el prefijo.
     *   2. Decodifica el Base64 y separa los 12 primeros bytes (IV) del resto (cifrado + tag).
     *   3. Descifra con AES-GCM. Antes de devolver nada, GCM recalcula el tag con NUESTRA clave
     *      y lo compara con el recibido: si no coinciden lanza AEADBadTagException.
     *
     * Así se detecta, sin ambigüedad, una clave distinta en un extremo o un mensaje alterado:
     * nunca se devuelve "basura".
     *
     * @param mensaje  mensaje recibido, "ENC#..."
     * @param claveB64 clave AES de la WS que lo envió (o a la que va dirigido), en Base64
     * @return el texto en claro, p. ej. "TELEMETRIA#WS-03#12.4#186.0"
     * @throws MensajeNoComprensibleException si no está cifrado, está mal formado, se cifró con
     *         otra clave o ha sido modificado. Quien llama muestra "Mensajes no comprensibles".
     * @throws IllegalArgumentException si NUESTRA clave no es Base64 válido o no mide 32 bytes
     */
    public static String descifrar(String mensaje, String claveB64) throws MensajeNoComprensibleException {
        SecretKey clave = decodificarClave(claveB64);

        //1) Tiene que venir cifrado
        if (!estaCifrado(mensaje)) {
            throw new MensajeNoComprensibleException("El mensaje no está cifrado (no empieza por " + PREFIJO + ")");
        }

        //2) Base64 -> bytes
        byte[] paquete;
        try {
            paquete = Base64.getDecoder().decode(mensaje.substring(PREFIJO.length()));
        } catch (IllegalArgumentException e) {
            throw new MensajeNoComprensibleException("El mensaje cifrado no es Base64 válido", e);
        }
        //Como mínimo debe traer el IV y el tag (un texto vacío cifrado ocupa justo eso)
        if (paquete.length < BYTES_IV + BYTES_TAG) {
            throw new MensajeNoComprensibleException("El mensaje cifrado es demasiado corto");
        }

        try {
            //3) Descifrar: el IV son los 12 primeros bytes; el resto, cifrado + tag
            Cipher cipher = Cipher.getInstance(TRANSFORMACION);
            cipher.init(Cipher.DECRYPT_MODE, clave, new GCMParameterSpec(BITS_TAG, paquete, 0, BYTES_IV));
            byte[] texto = cipher.doFinal(paquete, BYTES_IV, paquete.length - BYTES_IV);
            return new String(texto, StandardCharsets.UTF_8);
        } catch (AEADBadTagException e) {
            //El caso importante: el tag no cuadra con nuestra clave
            throw new MensajeNoComprensibleException("Clave incorrecta o mensaje alterado (tag GCM no válido)", e);
        } catch (GeneralSecurityException e) {
            throw new MensajeNoComprensibleException("No se ha podido descifrar el mensaje", e);
        }
    }

    /**
     * Indica si un mensaje va cifrado, mirando solo el prefijo (no comprueba que sea válido).
     *
     * La Central lo usa en el topic solicitarRiego para decidir si descifra (mensaje de una WS)
     * o lo trata como texto en claro (petición de un FO).
     *
     * @param mensaje mensaje recibido (puede ser null)
     * @return true si empieza por "ENC#"
     */
    public static boolean estaCifrado(String mensaje) {
        return mensaje != null && mensaje.startsWith(PREFIJO);
    }

    /**
     * Convierte una clave en Base64 al objeto SecretKey que necesita Cipher, comprobando que
     * mide exactamente 32 bytes (AES-256).
     *
     * @param claveB64 clave en Base64
     * @return la clave lista para usar con AES
     * @throws IllegalArgumentException si es null, no es Base64 válido o no mide 32 bytes
     */
    private static SecretKey decodificarClave(String claveB64) {
        if (claveB64 == null) {
            throw new IllegalArgumentException("Clave AES nula");
        }
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(claveB64);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("La clave AES no es Base64 válido", e);
        }
        if (bytes.length != BYTES_CLAVE) {
            throw new IllegalArgumentException("La clave AES debe medir " + BYTES_CLAVE + " bytes y mide " + bytes.length);
        }
        return new SecretKeySpec(bytes, "AES");
    }
}
