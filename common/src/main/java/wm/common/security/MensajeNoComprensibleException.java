package wm.common.security;

/**
 * Se lanza cuando un mensaje cifrado no se puede descifrar.
 *
 * Puede pasar por tres motivos, y los tres significan lo mismo para quien recibe el mensaje:
 * "no entiendo lo que me han enviado".
 *   - El otro extremo ha cifrado con OTRA clave (clave cambiada en un solo extremo, o revocada).
 *   - Alguien ha modificado el mensaje por el camino (ataque MITM).
 *   - El mensaje está mal formado (no empieza por "ENC#", Base64 roto, demasiado corto...).
 *
 * Es una excepción comprobada (checked): el compilador obliga a quien llama a descifrar() a
 * decidir qué hacer, y en este proyecto lo que se hace es mostrar el error
 * "Mensajes no comprensibles" en lugar de dejar que el hilo se caiga.
 */
public class MensajeNoComprensibleException extends Exception {

    /**
     * @param motivo explicación legible del fallo (se puede mostrar en el log)
     */
    public MensajeNoComprensibleException(String motivo) {
        super(motivo);
    }

    /**
     * @param motivo explicación legible del fallo
     * @param causa  excepción original de Java (p. ej. AEADBadTagException), para no perder el detalle
     */
    public MensajeNoComprensibleException(String motivo, Throwable causa) {
        super(motivo, causa);
    }
}
