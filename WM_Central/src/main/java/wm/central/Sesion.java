package wm.central;

import java.io.IOException;
import java.net.Socket;

/**
 * La conexión autenticada de UN Monitor con la Central.
 *
 * El hilo de ManejadorMonitor pasa casi todo el tiempo bloqueado leyendo del socket. Si otra
 * parte de la Central necesita echar a ese Monitor (la WS se ha dado de baja en el Registry o,
 * en el bloque 7, se le revocan las claves), no puede "avisar" a ese hilo: lo que hace es cerrar
 * el socket. La lectura bloqueada falla al momento y el hilo sale por su finally, que es el que
 * marca la estación como DESCONECTADA (igual que en cualquier otra desconexión).
 *
 * El motivo se guarda antes de cerrar para que la auditoría de la desconexión diga el motivo real,
 * y no un "Socket closed" genérico.
 */
public class Sesion {

    private final Socket socket;
    private final String ip;
    //null mientras la Central no haya cerrado la conexión por su cuenta
    private volatile String motivoCierre;

    public Sesion(Socket socket, String ip) {
        this.socket = socket;
        this.ip = ip;
    }

    public String getIp() {
        return ip;
    }

    /**
     * Cierra la conexión desde fuera del hilo que la atiende. Si ya se había cerrado, no hace nada.
     * @param motivo por qué se echa al Monitor (para el log y la auditoría)
     */
    public synchronized void cerrar(String motivo) {
        if (motivoCierre != null) {
            return;
        }
        motivoCierre = motivo;
        try {
            socket.close();
        } catch (IOException e) {
            //Ya estaba cerrado o roto: el resultado es el mismo
        }
    }

    /**
     * Por qué la ha cerrado la Central, o null si no la ha cerrado ella.
     */
    public String getMotivoCierre() {
        return motivoCierre;
    }
}
