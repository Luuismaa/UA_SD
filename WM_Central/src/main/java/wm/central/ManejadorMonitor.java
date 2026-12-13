package wm.central;

import wm.common.interfaces.ManejadorConexion;
import wm.common.network.ConexionesTramas;
import wm.common.protocol.SocketProtocol;
import wm.common.security.Cifrado;
import wm.common.security.MensajeNoComprensibleException;

import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalTime;
import java.util.regex.Pattern;

import javax.net.ssl.SSLException;

/**
 * Conversación de la Central con UN Monitor de estación.
 * El SocketServer ejecuta atender() en un hilo propio por cada Monitor que se conecta.
 *
 * Flujo (diseño §5):
 *   1. Saludo: ENQ -> ACK (como en la R1)
 *   2. Autenticación: el primer mensaje debe ser AUTH#idWS#token o REAUTH#idWS#token
 *        -> AUTH_OK#idWS#claveAES  o  AUTH_KO#idWS#motivo
 *      Va sin cifrar con AES porque todavía no hay clave, pero va dentro del canal TLS (bloque 2):
 *      nadie puede leer ni el token ni la clave que se entrega.
 *   3. Bucle: todos los mensajes llegan cifrados con la clave de la WS (ENC#...):
 *        LATIDO, FUGA, FUGA_RESUELTA, CLAVE_OK... hasta EOT, caída, falta de latidos o hasta que
 *        la Central cierre la conexión (baja en el Registry o revocación: Sesion)
 *   4. Al salir (sea como sea): la estación pasa a DESCONECTADA
 */
public class ManejadorMonitor implements ManejadorConexion {

    //El Monitor envía un LATIDO por segundo: si en 3 s no llega nada, lo damos por caído
    private static final int TIMEOUT_LATIDO_MS = 3000;
    //Formato de un id de estación (el mismo que exige el Registry al dar de alta)
    private static final Pattern ID_WS = Pattern.compile("WS-\\d{2}");

    //Compartido por todos los Monitors (un único RegistroEstaciones para toda la Central)
    private final RegistroEstaciones registro;
    //Para leer las credenciales de la WS (hash del token, caducidad, clave, revocada)
    private final BaseDatos bd;
    //Autenticaciones (correctas y fallidas), errores de descifrado y desconexiones, con la IP
    private final Auditoria auditoria;

    public ManejadorMonitor(RegistroEstaciones registro, BaseDatos bd, Auditoria auditoria) {
        this.registro = registro;
        this.bd = bd;
        this.auditoria = auditoria;
    }

    /**
     * El primer mensaje ya separado en sus partes.
     * @param reauth true si es REAUTH (desde el menú del Monitor: siempre clave nueva)
     */
    private record Peticion(boolean reauth, String id, String token) {
        Auditoria.Accion accion() {
            return reauth ? Auditoria.Accion.REAUTH : Auditoria.Accion.AUTH;
        }
    }

    @Override
    public void atender(Socket socket) {
        String origen = String.valueOf(socket.getRemoteSocketAddress());
        //IP del Monitor (sin el puerto) para la auditoría: "desde dónde" se produce cada evento
        String ip = socket.getInetAddress().getHostAddress();
        //Permite que otro hilo de la Central cierre esta conexión (baja en el Registry o revocación).
        //Se crea en cuanto existe la ConexionesTramas (la revocación envía por ella un último aviso)
        Sesion sesion = null;
        //null hasta que la autenticación sea correcta: así el finally solo desconecta
        //estaciones que de verdad estaban conectadas a través de ESTA conexión
        String idWS = null;
        //Por qué termina la conexión (para la auditoría de la desconexión)
        String motivoFin = "desconocido";

        try {
            ConexionesTramas conexion = new ConexionesTramas(socket);
            sesion = new Sesion(socket, conexion, ip);
            //Cualquier lectura que tarde más de 3 s lanzará SocketTimeoutException
            conexion.setTimeout(TIMEOUT_LATIDO_MS);

            //1) Salud
            if (conexion.leerByte() != SocketProtocol.ENQ) {
                log(origen, "no ha empezado con ENQ, se cierra la conexión");
                auditoria.registrar(Auditoria.DESCONOCIDO, ip, Auditoria.Accion.AUTH, Auditoria.Resultado.KO,
                        "La conexión no empieza con ENQ (no sigue el protocolo)");
                return;
            }
            conexion.enviarByte(SocketProtocol.ACK);

            //2) Autenticación
            String mensaje = conexion.recibirMensaje();
            if (mensaje == null) {
                return; //Se ha despedido (EOT) sin llegar a autenticarse
            }
            Peticion peticion = leerPeticion(mensaje);
            if (peticion == null) {
                rechazarFormato(conexion, mensaje, origen, ip);
                return;
            }

            RegistroEstaciones.ResultadoConexion resultado = autenticar(peticion, ip, sesion);
            switch (resultado.resultado()) {
                case OK -> { }
                case ERROR_INTERNO -> {
                    //Fallo nuestro (la BD): no se responde. El Monitor lo verá como una Central
                    //caída y reintentará, que es justo lo que tiene que hacer
                    log(origen, peticion.id() + ": error interno durante el AUTH, se cierra la conexión");
                    return;
                }
                default -> {
                    //El rechazo ya está auditado (lo audita quien lo decide)
                    log(origen, peticion.accion() + " de " + peticion.id() + " rechazado: " + resultado.resultado());
                    conexion.enviarMensaje("AUTH_KO#" + peticion.id() + "#" + resultado.resultado().name());
                    return;
                }
            }

            //A partir de aquí la estación figura como conectada: si algo falla, el finally la desconecta
            idWS = peticion.id();
            String clave = resultado.clave();
            //La clave viaja aquí sin cifrar con AES, pero dentro de TLS. NUNCA se escribe en el log
            conexion.enviarMensaje("AUTH_OK#" + idWS + "#" + clave);
            log(origen, idWS + " autenticada (" + (resultado.claveNueva() ? "clave nueva" : "reutiliza su clave") + ")");

            //3) Bucle de vida: todo cifrado
            motivoFin = bucleMensajes(conexion, idWS, clave, ip);

        } catch (SocketTimeoutException e) {
            log(idWS != null ? idWS : origen, "sin mensajes durante " + (TIMEOUT_LATIDO_MS / 1000) + " s, se da por caída");
            motivoFin = "sin latidos durante " + (TIMEOUT_LATIDO_MS / 1000) + " s";
            if (idWS == null) {
                //Se conectó y no llegó a autenticarse (p. ej. un cliente sin TLS contra el puerto TLS)
                auditoria.registrar(Auditoria.DESCONOCIDO, ip, Auditoria.Accion.AUTH, Auditoria.Resultado.KO,
                        "Conexión sin autenticarse en " + (TIMEOUT_LATIDO_MS / 1000) + " s");
            }
        } catch (EOFException e) {
            log(idWS != null ? idWS : origen, "conexión cerrada sin despedirse (posible caída del Monitor)");
            motivoFin = "conexión cerrada sin despedirse (posible caída del Monitor)";
        } catch (SSLException e) {
            //Va antes que IOException porque es una subclase suya. Normalmente: un cliente sin TLS
            //o que no confía en nuestro certificado. No llega a enviarse ni un mensaje.
            log(idWS != null ? idWS : origen, "handshake TLS fallido (¿cliente sin TLS o sin nuestro certificado?): " + e.getMessage());
            motivoFin = "error TLS: " + e.getMessage();
            if (idWS == null) {
                auditoria.registrar(Auditoria.DESCONOCIDO, ip, Auditoria.Accion.AUTH, Auditoria.Resultado.KO,
                        "Handshake TLS fallido: " + e.getMessage());
            }
        } catch (IOException e) {
            //Si la ha cerrado la propia Central (baja o revocación), el "Socket closed" no es un
            //error: el finally escribe el motivo real
            if (sesion == null || sesion.getMotivoCierre() == null) {
                log(idWS != null ? idWS : origen, "error de comunicación: " + e.getMessage());
            }
            motivoFin = "error de comunicación: " + e.getMessage();
        } finally {
            //4) Salga como salga: si estaba autenticada, pasa a DESCONECTADA.
            //El socket lo cierra el SocketServer al terminar este método.
            if (idWS != null) {
                //Si la ha cerrado la Central (Sesion.cerrar), la lectura bloqueada falla con un error
                //genérico ("Socket closed"): el motivo real es el que se guardó al cerrarla
                if (sesion != null && sesion.getMotivoCierre() != null) {
                    motivoFin = "la Central cierra la conexión: " + sesion.getMotivoCierre();
                    log(idWS, motivoFin);
                }
                auditoria.registrar(idWS, ip, Auditoria.Accion.DESCONEXION, Auditoria.Resultado.INFO, motivoFin);
                registro.desconectar(idWS);
            }
        }
    }

    /**
     * Separa el primer mensaje: AUTH#idWS#token o REAUTH#idWS#token.
     * @return la petición, o null si no tiene ese formato (o el id no es WS-XX, o falta el token)
     */
    private static Peticion leerPeticion(String mensaje) {
        String[] campos = mensaje.split("#", -1);
        if (campos.length != 3 || !ID_WS.matcher(campos[1]).matches() || campos[2].isEmpty()) {
            return null;
        }
        return switch (campos[0]) {
            case "AUTH" -> new Peticion(false, campos[1], campos[2]);
            case "REAUTH" -> new Peticion(true, campos[1], campos[2]);
            default -> null;
        };
    }

    /**
     * El primer mensaje no es un AUTH/REAUTH válido. Se responde AUTH_KO#...#FORMATO_INVALIDO.
     * En el log y la auditoría NO se escribe el mensaje: podría llevar un token (p. ej. un AUTH
     * con un campo de más). Solo el código y el número de campos.
     */
    private void rechazarFormato(ConexionesTramas conexion, String mensaje, String origen, String ip) throws IOException {
        String[] campos = mensaje.split("#", -1);
        //El id solo se devuelve si tiene formato de id: no se devuelve texto arbitrario al cliente
        String id = campos.length > 1 && ID_WS.matcher(campos[1]).matches() ? campos[1] : "?";
        String resumen = "código " + campos[0] + ", " + campos.length + " campos";
        log(origen, "primer mensaje no válido (" + resumen + ")");
        conexion.enviarMensaje("AUTH_KO#" + id + "#" + ResultadoAuth.FORMATO_INVALIDO.name());
        auditoria.registrar(id, ip, Auditoria.Accion.AUTH, Auditoria.Resultado.KO,
                ResultadoAuth.FORMATO_INVALIDO.name() + " (" + resumen + ")");
    }

    /**
     * Comprueba las credenciales y, si son buenas, conecta la estación.
     * Primera mitad (aquí, sin bloquear a nadie): leer la BD y verificar el token. Segunda mitad
     * (registro.conectar, synchronized): ID duplicado, clave y estado.
     * Así, la lectura de la BD y el SHA-256 no hacen esperar al resto de la Central.
     */
    private RegistroEstaciones.ResultadoConexion autenticar(Peticion peticion, String ip, Sesion sesion) {
        BaseDatos.Credenciales cred;
        try {
            cred = bd.leerCredenciales(peticion.id());
        } catch (SQLException e) {
            //No se confunde con NO_REGISTRADA: no sabemos si lo está
            auditoria.registrar(peticion.id(), ip, peticion.accion(), Auditoria.Resultado.ERROR,
                    "No se han podido leer sus credenciales: " + e.getMessage());
            return RegistroEstaciones.ResultadoConexion.rechazo(ResultadoAuth.ERROR_INTERNO);
        }

        ResultadoAuth veredicto = Autenticador.verificar(cred, peticion.token(), peticion.reauth(), Instant.now());
        if (veredicto != ResultadoAuth.OK) {
            auditoria.registrar(peticion.id(), ip, peticion.accion(), Auditoria.Resultado.KO, veredicto.name());
            return RegistroEstaciones.ResultadoConexion.rechazo(veredicto);
        }
        return registro.conectar(cred, ip, peticion.reauth(), sesion);
    }

    /**
     * Fase 3: atiende los mensajes del Monitor hasta que se despide con EOT. Todos deben llegar
     * cifrados con la clave de esta WS.
     *
     * Si uno no se puede descifrar (no viene cifrado, o la clave no cuadra: el tag GCM falla), se
     * ignora su contenido: nunca se actúa sobre algo que no se ha podido verificar. La conexión
     * sigue (que llegue algo ya cuenta como latido) y el problema se audita UNA vez cuando
     * empieza y otra cuando se arregla, no una vez por segundo.
     *
     * @return el motivo de la desconexión (EOT). Las caídas y cierres salen por excepción
     */
    private String bucleMensajes(ConexionesTramas conexion, String idWS, String clave, String ip) throws IOException {
        int fallosSeguidos = 0;
        while (true) {
            String mensaje = conexion.recibirMensaje();
            if (mensaje == null) {
                log(idWS, "se ha despedido (EOT)");
                return "el Monitor se ha despedido (EOT)";
            }

            String texto;
            try {
                texto = Cifrado.descifrar(mensaje, clave);
            } catch (MensajeNoComprensibleException e) {
                fallosSeguidos++;
                if (fallosSeguidos == 1) {
                    log(idWS, "mensaje que no se puede descifrar, se ignora: " + e.getMessage());
                    auditoria.registrar(idWS, ip, Auditoria.Accion.ERROR_DESCIFRADO, Auditoria.Resultado.ERROR,
                            "Mensajes del Monitor que no se pueden descifrar (" + e.getMessage() + "): se ignoran");
                }
                continue;
            }
            if (fallosSeguidos > 0) {
                log(idWS, "vuelven a llegar mensajes que se pueden descifrar (tras " + fallosSeguidos + " fallidos)");
                auditoria.registrar(idWS, ip, Auditoria.Accion.ERROR_DESCIFRADO, Auditoria.Resultado.INFO,
                        "Vuelven a llegar mensajes descifrables tras " + fallosSeguidos + " fallidos");
                fallosSeguidos = 0;
            }

            String[] campos = texto.split("#", -1);
            //Todos los mensajes de esta fase son CODIGO#idWS, y el id debe ser el de esta conexión
            if (campos.length != 2 || !campos[1].equals(idWS)) {
                log(idWS, "mensaje ignorado (formato o id incorrecto): '" + texto + "'");
                continue;
            }

            switch (campos[0]) {
                case "LATIDO":
                    //Nada que hacer: recibirlo ya ha reiniciado el timeout de 3 s
                    break;
                case "FUGA":
                    registro.marcarFuga(idWS);
                    break;
                case "FUGA_RESUELTA":
                    registro.resolverFuga(idWS);
                    break;
                case "CLAVE_OK":
                    //El Engine ya tiene la clave: tras un REAUTH deja de estar revocada, y la Central le
                    //envía ACTIVAR o BLOQUEAR según lo que tenga apuntado (antes no: no lo entendería)
                    log(idWS, "el Engine confirma que tiene la clave (CLAVE_OK)");
                    registro.claveConfirmada(idWS);
                    break;
                default:
                    log(idWS, "código desconocido, ignorado: '" + campos[0] + "'");
            }
        }
    }

    private void log(String quien, String texto) {
        //Los mensajes que llegan del socket pueden traer saltos de línea: se quitan para que nadie
        //pueda escribir líneas falsas en el log (lo mismo que hace Auditoria con la descripción)
        System.out.println("[" + LocalTime.now().withNano(0) + "] [SOCKET " + quien + "] " + texto.replaceAll("\\p{Cntrl}", " "));
    }
}
