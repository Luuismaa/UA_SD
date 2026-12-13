package wm.common.network;

import java.io.IOException;

/**
 * Esperábamos un ACK y el otro extremo nos ha enviado un mensaje completo.
 *
 * Pasa en un único caso del protocolo: la Central revoca las claves de una WS, le envía
 * ENC#REVOCADA#WS-03 y cierra la conexión (sin esperar ACK). El Monitor solo lee del socket
 * mientras espera el ACK de su LATIDO, así que es justo ahí donde le llega el aviso.
 *
 * Es una IOException: el código que ya trataba cualquier fallo de envío como "conexión perdida"
 * sigue funcionando igual. Quien quiera leer el aviso, la captura antes y usa getTexto().
 */
public class TramaInesperadaException extends IOException {

    //El mensaje que ha llegado (con el LRC ya comprobado). Puede venir cifrado (ENC#...)
    private final String texto;

    public TramaInesperadaException(String texto) {
        super("Se esperaba ACK y ha llegado un mensaje: la Central ha cerrado la conexión");
        this.texto = texto;
    }

    public String getTexto() {
        return texto;
    }
}
