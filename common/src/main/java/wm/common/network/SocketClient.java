package wm.common.network;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;

import wm.common.interfaces.INetworkClient;
import wm.common.protocol.SocketProtocol;
import wm.common.security.ConfiguracionTLS;
/**
 * Clase que implementa la interfaz INetworkClient para establecer una conexión de red mediante sockets.
 * Esta clase permite conectarse a un servidor, enviar y recibir mensajes, y desconectarse de manera sencilla.
 * El trabajo de empaquetar, validar y confirmar tramas lo hace ConexionesTramas: aquí solo
 * se abre el socket, se hace el saludo y se delega.
 *
 * Puede conectar con TLS (Monitor -> Central, R2) o sin él (Engine -> Monitor, dentro de la WS).
 */
public class SocketClient implements INetworkClient{
    /**
     * Conexión por tramas con el servidor (null mientras no estemos conectados).
     */
    private ConexionesTramas conexion;
    /**
     * Configuración TLS (truststore con los certificados de confianza). null = sin TLS.
     */
    private final SSLContext contextoTLS;

    /**
     * Cliente SIN TLS (lo usa el Engine para conectar con su Monitor).
     */
    public SocketClient() {
        this(null);
    }

    /**
     * Cliente CON TLS si contextoTLS no es null (lo usa el Monitor para conectar con la Central).
     * @param contextoTLS contexto de cliente (ConfiguracionTLS.contextoCliente), o null para no usar TLS
     */
    public SocketClient(SSLContext contextoTLS) {
        this.contextoTLS = contextoTLS;
    }
    /**    (non-Javadoc)
     * @see wm.common.interfaces.INetworkClient#connect()
     */
    @Override
    public void connect(String ip, int port) throws IOException {
        connect(ip, port, 0);
    }
    /**
     * Conecta al servidor estableciendo un timeout.
     * @param ip Dirección del servidor.
     * @param port Puerto del servidor.
     * @param timeoutMs Tiempo máximo de espera en milisegundos (0 = infinito).
     */
    public void connect(String ip, int port, int timeoutMs) throws IOException {
        Socket socket = new Socket();
        try {
            // Timeout también para establecer la conexión
            socket.connect(new InetSocketAddress(ip, port), timeoutMs);
            if (contextoTLS != null) {
                //Con TLS: se envuelve el socket ya conectado y se hace el handshake aquí mismo
                socket = handshakeTLS(socket, ip, port, timeoutMs);
            }
            conexion = new ConexionesTramas(socket);
            // Timeout para las lecturas, incluyendo la espera del ACK
            conexion.setTimeout(timeoutMs);
            // Saludo: ENQ -> el servidor debe responder ACK
            conexion.enviarByte(SocketProtocol.ENQ);
            if (conexion.leerByte() != SocketProtocol.ACK) {
                throw new IOException("El servidor no ha respondido ACK al ENQ");
            }
            System.out.println("Conectado al servidor en " + ip + ":" + port);
        } catch (IOException e) {
            conexion = null;
            try {
                socket.close();
            } catch (IOException ignored) {
            }
            throw e;
        }
    }
    /**
     * Pone TLS encima de un socket TCP ya conectado y hace el handshake.
     *
     * Durante el handshake el servidor presenta su certificado y aquí se comprueban DOS cosas
     * (si falla cualquiera, se lanza SSLHandshakeException y no se envía nada):
     *   1. Confianza: el certificado está en nuestro truststore (lo hace el TrustManager).
     *   2. Identidad: el certificado es para la dirección a la que hemos conectado (la IP o el
     *      nombre debe aparecer en su campo SAN). Sin esta comprobación, quien tuviera OTRO
     *      certificado de nuestro truststore (p. ej. el del Registry) podría hacerse pasar por la Central.
     *
     * @param tcp       socket TCP ya conectado
     * @param ip        IP o nombre al que se ha conectado (se compara con el certificado)
     * @param port      puerto del servidor
     * @param timeoutMs tiempo máximo para el handshake (0 = infinito)
     * @return el mismo canal, ahora cifrado (un SSLSocket, que ES un Socket)
     * @throws IOException si el handshake falla (servidor sin TLS, certificado no confiable o de otra dirección)
     */
    private Socket handshakeTLS(Socket tcp, String ip, int port, int timeoutMs) throws IOException {
        //true = al cerrar el SSLSocket se cierra también el socket TCP de debajo
        SSLSocket ssl = (SSLSocket) contextoTLS.getSocketFactory().createSocket(tcp, ip, port, true);
        SSLParameters parametros = ssl.getSSLParameters();
        parametros.setProtocols(new String[]{ConfiguracionTLS.PROTOCOLO});
        //"HTTPS" = comprobar que la IP/nombre coincide con el certificado (la misma regla que un navegador)
        parametros.setEndpointIdentificationAlgorithm("HTTPS");
        ssl.setSSLParameters(parametros);
        ssl.setSoTimeout(timeoutMs);
        try {
            ssl.startHandshake();
        } catch (IOException e) {
            ssl.close();
            throw e;
        }
        return ssl;
    }

    /**    (non-Javadoc)
     * @see wm.common.interfaces.INetworkClient#disconnect()
     */
    @Override
    public void disconnect(){
        if (conexion == null) {
            return;
        }
        try {
            //Despedida ordenada: el servidor sabrá que no es una caída
            conexion.enviarByte(SocketProtocol.EOT);
        } catch (IOException e) {
            //La conexión ya estaba rota: no hay a quién despedirse
        }
        conexion.cerrar();
        conexion = null;
        System.out.println("Desconectado del servidor.");
    }
    /**    (non-Javadoc)
     * @see wm.common.interfaces.INetworkClient#receiveMessage()
     */
    @Override
    public String receiveMessage() throws IOException {
        comprobarConectado();
        return conexion.recibirMensaje();
    }
    /**    (non-Javadoc)
     * @see wm.common.interfaces.INetworkClient#sendMessage()
     */
    @Override
    public void sendMessage(String p_Datos) throws IOException {
        comprobarConectado();
        conexion.enviarMensaje(p_Datos);
    }
    /**
     * Evita un NullPointerException si alguien envía o recibe sin haber llamado a connect().
     */
    private void comprobarConectado() throws IOException {
        if (conexion == null) {
            throw new IOException("No hay conexión con el servidor");
        }
    }
}
