package wm.common.network;

import wm.common.interfaces.INetworkServer;
import wm.common.interfaces.ManejadorConexion;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;

import wm.common.security.ConfiguracionTLS;

/**
 * Servidor de sockets concurrente y genérico: acepta conexiones y atiende cada una en un hilo
 * propio. Qué se hace con cada conexión lo decide el ManejadorConexion que recibe.
 *
 * Lo usan la Central (para los Monitors) y el Monitor (para su Engine).
 *
 * Puede escuchar con TLS (Central, R2) o sin él (Monitor -> Engine, dentro de la WS).
 * Con TLS, cada socket aceptado es un SSLSocket, que ES un Socket: el manejador y
 * ConexionesTramas trabajan exactamente igual, sin enterarse de que va cifrado.
 */
public class SocketServer implements INetworkServer {

    //Lógica que se ejecuta para cada cliente
    private final ManejadorConexion manejador;

    //volatile: stopServer() lo cambia desde otro hilo y el bucle de accept debe verlo al momento
    private volatile boolean activo = false;

    private ServerSocket serverSocket;

    //Conexiones abiertas, para poder cerrarlas todas en stopServer().
    //Set concurrente porque los hilos de cada cliente añaden y quitan a la vez
    private final Set<Socket> conexiones = ConcurrentHashMap.newKeySet();

    //Configuración TLS (keystore de la Central). null = sin TLS
    private final SSLContext contextoTLS;

    /**
     * Servidor SIN TLS (lo usa el Monitor para su Engine).
     * @param manejador lógica que se ejecuta para cada cliente
     */
    public SocketServer(ManejadorConexion manejador) {
        this(manejador, null);
    }

    /**
     * Servidor CON TLS si contextoTLS no es null (lo usa la Central para los Monitors).
     * @param manejador   lógica que se ejecuta para cada cliente
     * @param contextoTLS contexto de servidor (ConfiguracionTLS.contextoServidor), o null para no usar TLS
     */
    public SocketServer(ManejadorConexion manejador, SSLContext contextoTLS) {
        this.manejador = manejador;
        this.contextoTLS = contextoTLS;
    }

    /**    (non-Javadoc)
     * @see wm.common.interfaces.INetworkServer#startServer(int)
     */
    @Override
    public void startServer(int port) throws IOException {
        serverSocket = crearServerSocket(port);
        activo = true;
        System.out.println("[SERVIDOR] Escuchando en el puerto " + port + (contextoTLS != null ? " (TLS 1.3)" : " (sin TLS)"));

        while (activo) {
            Socket socket;
            try {
                //Bloquea hasta que se conecta un cliente
                socket = serverSocket.accept();
            } catch (IOException e) {
                //Si nos han parado, el close() de stopServer() desbloquea el accept con una excepción
                if (!activo) {
                    break;
                }
                //Fallo puntual al aceptar a un cliente: lo registramos y seguimos atendiendo a los demás
                System.err.println("[SERVIDOR] Error al aceptar conexión: " + e.getMessage());
                continue;
            }

            //Un hilo por cliente: el bucle vuelve enseguida al accept para el siguiente
            Thread hilo = new Thread(() -> atender(socket), "cliente-" + socket.getRemoteSocketAddress());
            hilo.start();
        }
        System.out.println("[SERVIDOR] Detenido");
    }

    /**
     * Abre el puerto de escucha, con TLS o sin él.
     *
     * Con TLS no se hace aquí el handshake: se hace en el hilo de cada cliente, la primera vez
     * que se lee o se escribe en su socket. Así un cliente lento o malicioso nunca bloquea el
     * bucle de accept, y el timeout de lectura del manejador también limita el handshake.
     *
     * @param port puerto de escucha
     * @return ServerSocket normal o SSLServerSocket
     * @throws IOException si no se puede abrir el puerto
     */
    private ServerSocket crearServerSocket(int port) throws IOException {
        if (contextoTLS == null) {
            return new ServerSocket(port);
        }
        SSLServerSocket ssl = (SSLServerSocket) contextoTLS.getServerSocketFactory().createServerSocket(port);
        //Solo TLS 1.3: los dos extremos son nuestros, no hace falta aceptar versiones antiguas
        ssl.setEnabledProtocols(new String[]{ConfiguracionTLS.PROTOCOLO});
        return ssl;
    }

    /**
     * Ejecuta el manejador para un cliente y garantiza que el socket se cierra al terminar,
     * pase lo que pase dentro del manejador.
     */
    private void atender(Socket socket) {
        conexiones.add(socket);
        try {
            manejador.atender(socket);
        } catch (RuntimeException e) {
            //Un error inesperado en un cliente no debe tumbar el servidor ni a los demás clientes
            System.err.println("[SERVIDOR] Error inesperado atendiendo a " + socket.getRemoteSocketAddress() + ": " + e);
        } finally {
            conexiones.remove(socket);
            try {
                socket.close();
            } catch (IOException e) {
                //Ya estaba cerrado
            }
        }
    }

    /**    (non-Javadoc)
     * @see wm.common.interfaces.INetworkServer#stopServer()
     */
    @Override
    public void stopServer() {
        activo = false;
        try {
            if (serverSocket != null) {
                serverSocket.close();
            }
        } catch (IOException e) {
            //Ya estaba cerrado
        }
        //Cerrar cada socket desbloquea la lectura de su hilo, que termina por su cuenta
        for (Socket s : conexiones) {
            try {
                s.close();
            } catch (IOException e) {
                //Ya estaba cerrado
            }
        }
    }
}
