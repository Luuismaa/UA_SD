package wm.central;

import wm.common.network.ConexionesTramas;

import java.io.IOException;
import java.net.Socket;

/**
 * La conexión autenticada de UN Monitor con la Central.
 *
 * El hilo de ManejadorMonitor pasa casi todo el tiempo bloqueado leyendo del socket. Si otra
 * parte de la Central necesita echar a ese Monitor (la WS se ha dado de baja en el Registry o se
 * le revocan las claves), no puede "avisar" a ese hilo: lo que hace es cerrar el socket. La
 * lectura bloqueada falla al momento y el hilo sale por su finally, que es el que marca la
 * estación como DESCONECTADA (igual que en cualquier otra desconexión).
 *
 * El motivo se guarda antes de cerrar para que la auditoría de la desconexión diga el motivo real,
 * y no un "Socket closed" genérico.
 */
public class Sesion {

    private final Socket socket;
    //Para poder enviar un último aviso antes de cerrar (la revocación)
    private final ConexionesTramas conexion;
    private final String ip;
    //null mientras la Central no haya cerrado la conexión por su cuenta
    private volatile String motivoCierre;

    public Sesion(Socket socket, ConexionesTramas conexion, String ip) {
        this.socket = socket;
        this.conexion = conexion;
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
     * Envía un último mensaje al Monitor y cierra la conexión (revocación: ENC#REVOCADA#WS-03).
     *
     * El mensaje sale sin esperar el ACK (ver ConexionesTramas.enviarSinConfirmar): el hilo de
     * ManejadorMonitor está leyendo de este mismo socket y se quedaría con él. Si el envío falla
     * (el Monitor ya se había caído), se cierra igualmente: lo importante es que no siga conectado
     * con la clave revocada. Si no llega a leer el aviso, al reconectarse recibirá AUTH_KO#REVOCADA.
     *
     * @param mensaje el aviso, ya cifrado
     * @param motivo  por qué se cierra (log y auditoría)
     * @return true si el aviso se ha podido escribir en el socket
     */
    public synchronized boolean avisarYCerrar(String mensaje, String motivo) {
        if (motivoCierre != null) {
            return false;
        }
        boolean enviado;
        try {
            conexion.enviarSinConfirmar(mensaje);
            enviado = true;
        } catch (IOException e) {
            enviado = false;
        }
        cerrar(motivo);
        return enviado;
    }

    /**
     * Por qué la ha cerrado la Central, o null si no la ha cerrado ella.
     */
    public String getMotivoCierre() {
        return motivoCierre;
    }
}
