package wm.central;

/**
 * Resultado de un AUTH o REAUTH. El nombre de cada valor (salvo OK y ERROR_INTERNO) es el motivo
 * que viaja al Monitor en AUTH_KO#idWS#motivo (diseño §5), y el Monitor actúa según cuál sea:
 *
 *  - NO_REGISTRADA     la WS no está dada de alta en el Registry -> "use la opción 1 del menú".
 *  - TOKEN_INVALIDO    el token no es el que el Registry emitió para esa WS.
 *  - TOKEN_CADUCADO    el token es correcto pero ha pasado su fecha -> el Monitor lo renueva en el
 *                      Registry (PUT /estaciones/{id}/token) y reintenta él solo.
 *  - REVOCADA          sus claves están revocadas: un AUTH no basta, hace falta REAUTH (menú).
 *  - ID_DUPLICADO      ya hay otro Monitor conectado con ese id.
 *  - FORMATO_INVALIDO  el primer mensaje no es AUTH#id#token ni REAUTH#id#token.
 *  - ERROR_INTERNO     fallo de la Central (p. ej. la BD no responde). NO se envía AUTH_KO: se
 *                      cierra la conexión y el Monitor reintenta como si la Central no estuviera.
 */
public enum ResultadoAuth {
    OK, NO_REGISTRADA, TOKEN_INVALIDO, TOKEN_CADUCADO, REVOCADA, ID_DUPLICADO, FORMATO_INVALIDO, ERROR_INTERNO
}
