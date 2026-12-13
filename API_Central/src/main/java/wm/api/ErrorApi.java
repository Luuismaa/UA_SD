package wm.api;

/**
 * Una petición que no se puede atender por culpa de quien la hace (400, 401, 404, 405, 413).
 * La lanza cualquier parte de la API y ServidorApi la convierte en la respuesta HTTP
 * {"error": "..."} con ese código. Así cada endpoint solo dice QUÉ ha fallado, y la forma de
 * responder está en un único sitio.
 */
public class ErrorApi extends Exception {

    private final int codigo;

    public ErrorApi(int codigo, String mensaje) {
        super(mensaje);
        this.codigo = codigo;
    }

    public int getCodigo() {
        return codigo;
    }
}
