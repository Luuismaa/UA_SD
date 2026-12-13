package wm.common.security;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.security.GeneralSecurityException;
import java.security.KeyStore;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * Prepara los "contextos TLS" (SSLContext) que necesitan SocketServer y SocketClient.
 *
 * Un SSLContext es la configuración de seguridad de un extremo:
 *   - Servidor (Central): lleva su IDENTIDAD -> keystore con su clave privada y su certificado.
 *     Con ella demuestra a los clientes que es la Central de verdad.
 *   - Cliente (Monitor): lleva en quién CONFÍA -> truststore con los certificados públicos de los
 *     servidores (Central y Registry). Si el servidor presenta otro certificado, se corta.
 *
 * Los ficheros y sus contraseñas llegan por variables de entorno, nunca escritos en el código.
 * Formato de los ficheros: PKCS12 (.p12), el estándar actual (keytool lo genera por defecto).
 */
public final class ConfiguracionTLS {

    /** Versión de TLS que usamos en los dos extremos (los dos son nuestros, no hace falta otra). */
    public static final String PROTOCOLO = "TLSv1.3";

    /** Variables de entorno del servidor (Central). */
    public static final String ENV_KEYSTORE = "KEYSTORE_PATH";
    public static final String ENV_KEYSTORE_PASSWORD = "KEYSTORE_PASSWORD";

    /** Variables de entorno del cliente (Monitor). */
    public static final String ENV_TRUSTSTORE = "TRUSTSTORE_PATH";
    public static final String ENV_TRUSTSTORE_PASSWORD = "TRUSTSTORE_PASSWORD";

    /** Clase de utilidad: no se crean objetos de ella. */
    private ConfiguracionTLS() { }

    /**
     * Crea el contexto TLS de un SERVIDOR a partir de su keystore.
     *
     * KeyManagerFactory saca del keystore la clave privada y el certificado que el servidor
     * presentará en cada handshake.
     *
     * @param rutaKeystore ruta del fichero .p12 con la clave privada y el certificado
     * @param password     contraseña del keystore (la misma protege la clave privada)
     * @return contexto listo para crear un SSLServerSocket
     * @throws IOException si no se puede leer el fichero o la contraseña es incorrecta
     * @throws GeneralSecurityException si el fichero no es un keystore válido
     */
    public static SSLContext contextoServidor(String rutaKeystore, char[] password)
            throws IOException, GeneralSecurityException {
        KeyStore keystore = cargar(rutaKeystore, password);
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keystore, password);

        SSLContext contexto = SSLContext.getInstance(PROTOCOLO);
        //(gestores de claves = nuestra identidad, gestores de confianza = ninguno, aleatoriedad por defecto)
        contexto.init(kmf.getKeyManagers(), null, null);
        return contexto;
    }

    /**
     * Crea el contexto TLS de un CLIENTE a partir de su truststore.
     *
     * TrustManagerFactory usa los certificados del truststore para decidir, en cada handshake,
     * si el certificado que presenta el servidor es de confianza. Solo se confía en esos
     * certificados concretos, no en las autoridades (CA) que trae Java.
     *
     * El mismo contexto le sirve al Monitor para el socket con la Central y para el HttpClient
     * del Registry (HttpClient.newBuilder().sslContext(contexto)).
     *
     * @param rutaTruststore ruta del fichero .p12 con los certificados públicos de confianza
     * @param password       contraseña del truststore
     * @return contexto listo para crear un SSLSocket
     * @throws IOException si no se puede leer el fichero o la contraseña es incorrecta
     * @throws GeneralSecurityException si el fichero no es un truststore válido
     */
    public static SSLContext contextoCliente(String rutaTruststore, char[] password)
            throws IOException, GeneralSecurityException {
        KeyStore truststore = cargar(rutaTruststore, password);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(truststore);

        SSLContext contexto = SSLContext.getInstance(PROTOCOLO);
        //(identidad propia = ninguna, gestores de confianza = nuestro truststore, aleatoriedad por defecto)
        contexto.init(null, tmf.getTrustManagers(), null);
        return contexto;
    }

    /**
     * Contexto de servidor leído de las variables KEYSTORE_PATH y KEYSTORE_PASSWORD.
     *
     * @return el contexto, o null si KEYSTORE_PATH no está definida (modo desarrollo sin TLS;
     *         quien llama debe avisar bien visible). En Docker la variable siempre está definida.
     * @throws IOException si la variable está definida pero el fichero o la contraseña fallan
     * @throws GeneralSecurityException si el fichero no es un keystore válido
     */
    public static SSLContext servidorDesdeEntorno() throws IOException, GeneralSecurityException {
        String ruta = System.getenv(ENV_KEYSTORE);
        if (ruta == null || ruta.isBlank()) {
            return null;
        }
        return contextoServidor(ruta, passwordDeEntorno(ENV_KEYSTORE_PASSWORD));
    }

    /**
     * Contexto de cliente leído de las variables TRUSTSTORE_PATH y TRUSTSTORE_PASSWORD.
     *
     * @return el contexto, o null si TRUSTSTORE_PATH no está definida (modo desarrollo sin TLS)
     * @throws IOException si la variable está definida pero el fichero o la contraseña fallan
     * @throws GeneralSecurityException si el fichero no es un truststore válido
     */
    public static SSLContext clienteDesdeEntorno() throws IOException, GeneralSecurityException {
        String ruta = System.getenv(ENV_TRUSTSTORE);
        if (ruta == null || ruta.isBlank()) {
            return null;
        }
        return contextoCliente(ruta, passwordDeEntorno(ENV_TRUSTSTORE_PASSWORD));
    }

    /**
     * Abre un fichero PKCS12 (keystore o truststore, el formato es el mismo).
     *
     * @param ruta     ruta del fichero .p12
     * @param password contraseña del fichero
     * @return el almacén cargado en memoria
     * @throws IOException si el fichero no existe o la contraseña no es la correcta
     * @throws GeneralSecurityException si el contenido no es un PKCS12 válido
     */
    private static KeyStore cargar(String ruta, char[] password) throws IOException, GeneralSecurityException {
        KeyStore almacen = KeyStore.getInstance("PKCS12");
        try (InputStream in = new FileInputStream(ruta)) {
            almacen.load(in, password);
        }
        return almacen;
    }

    /**
     * Lee una contraseña de una variable de entorno.
     *
     * @param variable nombre de la variable
     * @return la contraseña como char[] (es lo que piden las APIs de Java)
     * @throws IOException si la variable no está definida
     */
    private static char[] passwordDeEntorno(String variable) throws IOException {
        String valor = System.getenv(variable);
        if (valor == null || valor.isEmpty()) {
            throw new IOException("Falta la variable de entorno " + variable);
        }
        return valor.toCharArray();
    }
}
