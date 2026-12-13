package wm.api;

import java.io.IOException;

/**
 * API_Central: API REST de solo lectura (para el Front) más dos operaciones de escritura (para
 * WM_W), sobre la BD compartida con la Central y el Registry (diseño §9).
 *
 * Es un proceso aparte a propósito: la Central nunca la llama. Si la API se cae, el riego sigue
 * igual; si se cae la Central, la API sigue respondiendo (y dice que la Central está caída, porque
 * su latido en la BD deja de avanzar).
 *
 * Configuración por variables de entorno (nada fijo en el código):
 *   PUERTO          puerto HTTP (3000 por defecto)
 *   RUTA_DB         la SQLite compartida (central.db por defecto; en Docker, /data/central.db)
 *   API_CENTRAL_KEY clave que tiene que traer WM_W en "Authorization: Bearer ..." para escribir.
 *                   Obligatoria: sin ella cualquiera podría inventarse una alerta de helada.
 */
public class API_Central {

    //Una clave corta se adivina: se exige un mínimo (p. ej. openssl rand -hex 32 da 64 caracteres)
    private static final int LONGITUD_MINIMA_CLAVE = 16;

    public static void main(String[] args) {
        int puerto;
        try {
            puerto = Integer.parseInt(entorno("PUERTO", "3000"));
        } catch (NumberFormatException e) {
            System.err.println("[API] PUERTO no es un número");
            System.exit(1);
            return;
        }
        String rutaDB = entorno("RUTA_DB", "central.db");
        String clave = System.getenv("API_CENTRAL_KEY");
        if (clave == null || clave.isBlank() || clave.length() < LONGITUD_MINIMA_CLAVE) {
            System.err.println("[API] Falta API_CENTRAL_KEY (o tiene menos de " + LONGITUD_MINIMA_CLAVE
                    + " caracteres): sin ella no se pueden proteger las escrituras. Genera una con: openssl rand -hex 32");
            System.exit(1);
            return;
        }

        BaseDatosApi bd = new BaseDatosApi(rutaDB);
        //Solo para avisar: si la BD aún no existe (la crea la Central), la API arranca igual y
        //responde 503 hasta que exista
        System.out.println("[API] BD " + rutaDB + ": " + (bd.disponible()
                ? "lista" : "todavía no disponible (¿ha arrancado ya la Central?). Se responderá 503 hasta que lo esté"));
        try {
            new ServidorApi(bd, puerto, clave).arrancar();
        } catch (IOException e) {
            System.err.println("[API] No se puede escuchar en el puerto " + puerto + ": " + e.getMessage());
            System.exit(1);
        }
    }

    private static String entorno(String nombre, String porDefecto) {
        String valor = System.getenv(nombre);
        return valor == null || valor.isBlank() ? porDefecto : valor;
    }
}
