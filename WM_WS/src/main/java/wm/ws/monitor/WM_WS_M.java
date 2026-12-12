package wm.ws.monitor;

import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.Objects;
import java.util.Scanner;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;

import wm.common.interfaces.INetworkClient;
import wm.common.network.ConexionesTramas;
import wm.common.network.SocketClient;
import wm.common.network.SocketServer;
import wm.common.protocol.SocketProtocol;
import wm.common.security.Cifrado;
import wm.common.security.ConfiguracionTLS;
import wm.common.security.MensajeNoComprensibleException;
/**
 * Monitor de una estación de riego (WM_WS_M).
 *
 * Rol cliente: gestiona alta/renovación/baja en WM_Registry (HTTPS) y se autentica en WM_Central
 * sobre TLS 1.3 con AUTH/REAUTH + token, recibiendo la clave AES-256 para cifrar LATIDO/FUGA.
 * Rol servidor: atiende a su Engine local sin TLS, le propaga CLAVE#/SIN_CLAVE en el ciclo de salud
 * y detecta fugas o caídas.
 */
public class WM_WS_M {

    private static final int TIMEOUT_CENTRAL_MS = 30000;
    /**
     * Cada cuánto se envía un LATIDO a la Central (la Central da la WS por caída a los 3 s)
     */
    private static final int LATIDO_MS = 1000;
    /**
     * Espera entre intentos de conexión cuando la Central no está disponible
     */
    private static final int REINTENTO_MS = 3000;
    private static final int BYTES_CLAVE_AES = 32;
    /** Flag explícito para permitir arrancar sin TRUSTSTORE_PATH solo en desarrollo local. */
    private static final String ENV_DEV_SIN_TLS = "WM_DEV_SIN_TLS";
    /**
     * Puerto de escucha del servidor de sockets que ofrece a WM_WS_E
     */
    private final int puertoEscucha;
    /**
     * IP de la Central a la que se conectará esta WS
     */
    private final String ipCentral;
    /**
     * Puerto de la Central a la que se conectará esta WS
     */
    private final int puertoCentral;
    /**
     * ID de la WS: Identificador único con que esa WS está dada de alta en la red (formato WS-03).
     */
    private final String idWS;
    /**
     * Ubicación de la WS (parque o jardín). Se envía a la Central en el AUTH.
     */
    private final String ubicacion;

    /** Contexto TLS compartido para WM_Central (SocketClient) y WM_Registry (HttpClient). */
    private final SSLContext contextoTLS;
    private final RegistryClient registryClient;
    private final TokenStore tokenStore;

    private final Object lockEnvioCentral = new Object();
    /**
     * Conexión actual con la Central, ya autenticada. null mientras no estemos conectados.
     * volatile: la escribe el hilo de conexión y la lee el hilo que notifique fugas.
     */
    private volatile INetworkClient central = null;
    private volatile String token = null;
    private volatile String tokenCaducidad = null;
    private volatile String claveAES = null;
    private volatile boolean reconectarAuto = true;
    private volatile String modoProximoAuth = "AUTH";
    /**
     * ¿Hay ahora mismo una fuga activa? Se recuerda para reenviar FUGA tras reconectar:
     * al autenticarse, la Central pone la WS en DISPONIBLE y no sabría que sigue con fuga.
     */
    private volatile boolean enFuga = false;
    private volatile boolean engineConectado = false;
    /**
   * Planificador de tareas:
   * - Reintentos de conexión con CENTRAL.
   * - Envío periódico de latidos.
   * - Comprobación de salud del Engine.
   *
   * Tiene tres hilos para permitir que estas tareas se ejecuten
   * concurrentemente y que una espera de respuesta del Engine
   * no bloquee los latidos hacia CENTRAL.
   */
    private final ScheduledExecutorService planificador = Executors.newScheduledThreadPool(3);
    /**
     * Tarea periódica del latido, para poder cancelarla cuando se pierde la conexión.
     * Solo la usa el hilo del planificador.
     */
    private volatile ScheduledFuture<?> tareaLatido = null;
    private volatile ScheduledFuture<?> tareaReintento = null;
    /**
     * Servidor de sockets que ofrece a WM_WS_E para que se conecte.
     */
    private SocketServer engineServer;

    private static class EstadoConexionEngine {
        String ultimaClaveEnviada = null;
    }

    private static boolean esClaveValida(String claveB64) {
        if (claveB64 == null || claveB64.isBlank()) {
            return false;
        }
        try {
            return Base64.getDecoder().decode(claveB64).length == BYTES_CLAVE_AES;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
    /**
     * Crea el Monitor con la configuración de red, contexto TLS, cliente del Registry y almacén de token.
     */
    public WM_WS_M(int puertoEscucha, String ipCentral, int puertoCentral, String idWS, String ubicacion,
                   SSLContext contextoTLS, RegistryClient registryClient, TokenStore tokenStore) {
        this.puertoEscucha = puertoEscucha;
        this.ipCentral = ipCentral;
        this.puertoCentral = puertoCentral;
        this.idWS = idWS;
        this.ubicacion = ubicacion;
        this.contextoTLS = contextoTLS;
        this.registryClient = registryClient;
        this.tokenStore = tokenStore;
    }

    /**
     * Carga el token de disco (si existe), lanza el intento de conexión y arranca el servidor de Engine.
     */
    public void start() {
        log("Iniciando monitor de la estación " + idWS + " (" + ubicacion + ")");
        TokenStore.TokenData guardado = tokenStore.cargar();
        if (guardado != null) {
            this.token = guardado.token();
            this.tokenCaducidad = guardado.caducidad();
            log("Token cargado desde disco (caduca: " + (tokenCaducidad != null ? tokenCaducidad : "desconocida") + ")");
        }
        planificador.execute(this::intentarConectar);
        startServer();
    }
    /**
     * Inicia el servidor de sockets que ofrece a WM_WS_E para que se conecte.
     * Se ejecuta en un hilo aparte para no bloquear el hilo principal.
     */
    private void startServer(){
      engineServer = new SocketServer(this::atenderEngine);
      new Thread(() -> {
        try {
          engineServer.startServer(puertoEscucha);
        } catch (IOException e) {
          System.err.println("Error al iniciar el servidor de sockets para WM_WS_E: " + e.getMessage());
          System.exit(1);
        }
      }, "Servidor-Engine").start();
    }
    /**
     * Manejador que ejecutará SocketServer por cada conexión que recibe.
     * @param socket
     */
    private void atenderEngine(Socket socket){
      String origen = String.valueOf(socket.getRemoteSocketAddress());
      CompletableFuture<Void> finConexion = new CompletableFuture<>();
      ConexionesTramas conexion = null;
      try{
        log("Engine conectado desde " + origen);
        conexion = new ConexionesTramas(socket);
        conexion.setTimeout(3000);
        //Saludo inicial
        if(conexion.leerByte() != SocketProtocol.ENQ){
          log("Engine en " + origen + " no ha empezado con ENQ, se cierra la conexión");
          return;
        }
        conexion.enviarByte(SocketProtocol.ACK);
        //Enviar el ID asignado a la estación
        conexion.enviarMensaje("IDWS#" + this.idWS);
        engineConectado = true;
        log("Engine conectado desde " + origen + " asignado a " + this.idWS);
        EstadoConexionEngine estadoEngine = new EstadoConexionEngine();
        ejecutarCicloSalud(conexion, origen, estadoEngine, finConexion);
        finConexion.join();
      }catch(Exception e){
        log("Error inicial en la conexión con Engine en " + origen + ": " + e.getMessage());
        engineConectado=false;
        if(!enFuga){
          notificarFuga();
        }
        if(conexion!=null){
          conexion.cerrar();
        }
      }
    }
    /**
     * Ciclo periódico hacia el Engine (1 s). Si {@code claveAES} cambió desde la última enviada,
     * envía {@code CLAVE#<k>} o {@code SIN_CLAVE} en lugar de {@code SALUD}.
     */
    private void ejecutarCicloSalud(ConexionesTramas conexion, String origen,
                                    EstadoConexionEngine estadoEngine, CompletableFuture<Void> finConexion) {
        try {
            String claveActual = this.claveAES;
            boolean cambioClave = !Objects.equals(claveActual, estadoEngine.ultimaClaveEnviada);
            if (cambioClave) {
                if (claveActual != null) {
                    conexion.enviarMensaje("CLAVE#" + claveActual);
                } else {
                    conexion.enviarMensaje("SIN_CLAVE");
                }
            } else {
                conexion.enviarMensaje("SALUD");
            }

            String respuesta = conexion.recibirMensaje();
            if (respuesta == null) {
                log("Engine " + idWS + " se ha despedido (EOT)");
                cerrarConexionEngine(conexion, finConexion);
                return;
            }

            if (cambioClave) {
                estadoEngine.ultimaClaveEnviada = claveActual;
                if (claveActual != null) {
                    log("Clave AES sincronizada con Engine " + idWS);
                    enviarACentral("CLAVE_OK#" + idWS);
                } else {
                    log("Retirada de clave (SIN_CLAVE) notificada a Engine " + idWS);
                }
            }
            if ("KO".equals(respuesta)) {
                if (!enFuga) {
                    log("Engine " + idWS + " responde KO: hay fuga");
                    notificarFuga();
                }
            } else if ("OK".equals(respuesta)) {
                if (enFuga) {
                    log("Engine " + idWS + " responde OK: fuga resuelta");
                    notificarFugaResuelta();
                }
            } else {
                log("Engine " + idWS + " responde inesperado: '" + respuesta + "'");
            }
            if (!planificador.isShutdown()) {
                planificador.schedule(
                        () -> ejecutarCicloSalud(conexion, origen, estadoEngine, finConexion),
                        1000,
                        TimeUnit.MILLISECONDS);
            }
        } catch (SocketTimeoutException e) {
            log("Engine " + idWS + " no ha respondido en 3 s, se asume avería/fuga");
            manejarFalloEngine(conexion, finConexion);
        } catch (EOFException e) {
            log("Engine " + idWS + " cerró la conexión abruptamente");
            manejarFalloEngine(conexion, finConexion);
        } catch (IOException e) {
            log("Error de comunicación con Engine " + idWS + ": " + e.getMessage());
            manejarFalloEngine(conexion, finConexion);
        }
    }
    private void manejarFalloEngine(ConexionesTramas conexion, CompletableFuture<Void> finConexion){
      if(!enFuga){
        notificarFuga();
      }
      cerrarConexionEngine(conexion, finConexion);
    }

    private void cerrarConexionEngine(ConexionesTramas conexion, CompletableFuture<Void> finConexion){
      engineConectado=false;
      if(conexion!= null){
        conexion.cerrar();
      }
      finConexion.complete(null);
    }
    /**
     * UN intento de conectar y autenticarse en la Central.
     *  - Si sale bien, programa el latido cada segundo.
     *  - Si falla, programa el siguiente intento dentro de REINTENTO_MS y termina (no espera).
     */
    private void intentarConectar() {
        if (!reconectarAuto || central != null) {
            return;
        }
        String tokenActual = this.token;
        if (tokenActual == null || tokenActual.isBlank()) {
            log("WS no registrada: use la opción 1");
            reconectarAuto = false;
            return;
        }
        String modo = this.modoProximoAuth;
        this.modoProximoAuth = "AUTH";
        SocketClient cliente = new SocketClient(contextoTLS);
        try {
            cliente.connect(ipCentral, puertoCentral, TIMEOUT_CENTRAL_MS);
            cliente.sendMessage(modo + "#" + idWS + "#" + tokenActual);
            String respuesta = cliente.receiveMessage();
            if (respuesta == null) {
                throw new IOException("la Central ha cerrado la conexión sin responder al " + modo);
            }
            String[] campos = respuesta.split("#", -1);
            if ("AUTH_OK".equals(campos[0])) {
                String claveRecibida = campos.length > 2 ? campos[2] : null;
                if (!esClaveValida(claveRecibida)) {
                    throw new IOException("AUTH_OK recibido sin clave AES-256 válida");
                }
                this.claveAES = claveRecibida;
                this.central = cliente;
                log("Autenticada en WM_Central (" + modo + ")");
                if (enFuga) {
                    log("Fuga todavía activa: se reenvía FUGA cifrada a la Central");
                    synchronized (lockEnvioCentral) {
                        cliente.sendMessage(Cifrado.cifrar("FUGA#" + idWS, claveRecibida));
                    }
                }
                cancelarTareaLatido();
                tareaLatido = planificador.scheduleAtFixedRate(
                        this::enviarLatido, LATIDO_MS, LATIDO_MS, TimeUnit.MILLISECONDS);
                iniciarEscuchaCentral(cliente, claveRecibida);
                return;
            } else if ("AUTH_KO".equals(campos[0])) {
                String motivo = campos.length > 2 ? campos[2] : "DESCONOCIDO";
                cliente.disconnect();
                central = null;
                manejarAuthKo(motivo, tokenActual, modo);
                return;
            } else {
                log("Respuesta inesperada al " + modo + " de WM_Central");
            }
        } catch (SSLException e) {
            log("Fallo TLS con WM_Central (" + e.getMessage()
                    + " — ¿falta el truststore o el certificado no incluye esta IP en el SAN?). Reintentando en "
                    + (REINTENTO_MS / 1000) + " s...");
        } catch (SocketTimeoutException e) {
            log("Timeout al conectar con WM_Central (" + e.getMessage()
                    + " — ¿falta el truststore?). Reintentando en "
                    + (REINTENTO_MS / 1000) + " s...");
        } catch (IOException | IllegalArgumentException e) {
            log("Imposible conectar con WM_Central (" + e.getMessage() + "). Reintentando en "
                    + (REINTENTO_MS / 1000) + " s...");
        }
        central = null;
        cliente.disconnect();
        if (reconectarAuto) {
            programarReintento();
        }
    }
    /**
     * Gestiona las respuestas AUTH_KO sin terminar el proceso.
     */
    private void manejarAuthKo(String motivo, String tokenActual, String modoUsado) {
        switch (motivo) {
            case "TOKEN_CADUCADO":
                log("Token caducado según WM_Central. Renovando en WM_Registry...");
                try {
                    RegistryClient.RespuestaRegistry resp = registryClient.renovarToken(idWS, tokenActual);
                    if (resp.statusCode() == 200 && resp.token() != null && !resp.token().isBlank()) {
                        guardarToken(resp.token(), resp.expiraEn());
                        log("Token renovado automáticamente en WM_Registry. Reintentando conexión...");
                        if ("REAUTH".equals(modoUsado)) {
                            modoProximoAuth = "REAUTH";
                        }
                        planificador.execute(this::intentarConectar);
                    } else if (resp.statusCode() == 401 || resp.statusCode() == 404) {
                        log("WM_Registry rechazó la renovación (HTTP " + resp.statusCode()
                                + "): realice baja (opción 4) y alta (opción 1)");
                        reconectarAuto = false;
                    } else {
                        log("WM_Registry devolvió HTTP " + resp.statusCode()
                                + " al renovar token. Reintentando en " + (REINTENTO_MS / 1000) + " s...");
                        programarReintento();
                    }
                } catch (IOException e) {
                    log("WM_Registry no responde al renovar token (" + e.getMessage()
                            + "). Reintentando en " + (REINTENTO_MS / 1000) + " s...");
                    programarReintento();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                break;
            case "TOKEN_INVALIDO":
                log("WM_Central indica TOKEN_INVALIDO: solo baja (opción 4) y alta (opción 1) lo arregla");
                reconectarAuto = false;
                break;
            case "NO_REGISTRADA":
                log("WM_Central indica NO_REGISTRADA: use la opción 1 para registrarse");
                token = null;
                tokenCaducidad = null;
                claveAES = null;
                reconectarAuto = false;
                break;
            case "REVOCADA":
                log("WM_Central indica REVOCADA: use la opción 2 para reautenticarse");
                claveAES = null;
                reconectarAuto = false;
                break;
            case "ID_DUPLICADO":
                if ("REAUTH".equals(modoUsado)) {
                    modoProximoAuth = "REAUTH";
                }
                log("WM_Central indica ID_DUPLICADO. Reintentando en " + (REINTENTO_MS / 1000) + " s...");
                programarReintento();
                break;
            case "FORMATO_INVALIDO":
                log("WM_Central rechaza la autenticación: FORMATO_INVALIDO");
                reconectarAuto = false;
                break;
            default:
                log("WM_Central rechaza la autenticación: " + motivo);
                reconectarAuto = false;
                break;
        }
    }
    /**
     * Envía un LATIDO cifrado a la Central. Sin clave no se envía.
     */
    private void enviarLatido() {
        INetworkClient c = central;
        String clave = claveAES;
        if (c == null || clave == null) {
            return;
        }
        try {
            String cifrado = Cifrado.cifrar("LATIDO#" + idWS, clave);
            synchronized (lockEnvioCentral) {
                c.sendMessage(cifrado);
            }
        } catch (IOException | IllegalArgumentException e) {
            manejarDesconexionCentral(c, e.getMessage());
        }
    }
    private void cancelarTareaLatido() {
        ScheduledFuture<?> t = tareaLatido;
        if (t != null) {
            t.cancel(false);
            tareaLatido = null;
        }
    }
    private void cancelarTareaReintento() {
        ScheduledFuture<?> t = tareaReintento;
        if (t != null) {
            t.cancel(false);
            tareaReintento = null;
        }
    }
    private void programarReintento() {
        cancelarTareaReintento();
        if (!planificador.isShutdown() && reconectarAuto) {
            tareaReintento = planificador.schedule(this::intentarConectar, REINTENTO_MS, TimeUnit.MILLISECONDS);
        }
    }
    /**
     * Programa un nuevo intento de conexión dentro de REINTENTO_MS (sin bloquear ningún hilo).
     */
    private void desconectarDeCentralEnPlanificador() {
        cancelarTareaLatido();
        cancelarTareaReintento();
        INetworkClient c = central;
        central = null;
        if (c != null) {
            c.disconnect();
        }
    }
    private void guardarToken(String nuevoToken, String nuevaCaducidad) {
        this.token = nuevoToken;
        this.tokenCaducidad = nuevaCaducidad;
        try {
            tokenStore.guardar(new TokenStore.TokenData(nuevoToken, nuevaCaducidad));
        } catch (IOException e) {
            log("Aviso: no se pudo guardar el token en disco (" + e.getMessage() + ")");
        }
    }

    /**
     * Avisa a la Central de que hay una fuga (el Engine responde KO o no responde).
     * Si ahora mismo no hay conexión, se enviará al reconectar (gracias a enFuga).
     */
    public void notificarFuga(){
      enFuga = true;
      log("FUGA detectada");
      enviarACentral("FUGA#" + idWS);
    }

    /**
     * Avisa a la Central de que la fuga se ha resuelto (el Engine vuelve a responder OK).
     */
    public void notificarFugaResuelta(){
      enFuga = false;
      log("Fuga resuelta");
      enviarACentral("FUGA_RESUELTA#" + idWS);
    }

    private void enviarACentral(String mensaje) {
        INetworkClient c = central;
        String clave = claveAES;
        if (c == null || clave == null) {
            log("Sin conexión o sin clave AES con WM_Central: '" + mensaje + "' no se ha podido enviar");
            return;
        }
        try {
            String cifrado = Cifrado.cifrar(mensaje, clave);
            synchronized (lockEnvioCentral) {
                c.sendMessage(cifrado);
            }
        } catch (IOException | IllegalArgumentException e) {
            log("No se ha podido enviar '" + mensaje + "' a WM_Central: " + e.getMessage());
        }
    }

    private void opcionRegistrarse() {
        log("Solicitando alta en WM_Registry...");
        try {
            RegistryClient.RespuestaRegistry resp = registryClient.registrar(idWS, ubicacion);
            if (resp.statusCode() == 201 && resp.token() != null && !resp.token().isBlank()) {
                guardarToken(resp.token(), resp.expiraEn());
                log("Estación registrada en WM_Registry (token válido hasta: "
                        + (resp.expiraEn() != null ? resp.expiraEn() : "desconocida") + ")");
                planificador.execute(() -> {
                    reconectarAuto = true;
                    modoProximoAuth = "AUTH";
                    cancelarTareaReintento();
                    intentarConectar();
                });
            } else if (resp.statusCode() == 409) {
                log("Estación ya registrada en WM_Registry (si perdió el token: baja y alta)");
            } else if (resp.statusCode() == 401) {
                log("Clave del Registry incorrecta (REGISTRY_API_KEY)");
            } else {
                log("Error al registrar en WM_Registry (HTTP " + resp.statusCode() + "): "
                        + (resp.error() != null ? resp.error() : "sin detalle"));
            }
        } catch (IOException e) {
            log("No se pudo conectar con WM_Registry: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void opcionReautenticarse() {
        if (token == null || token.isBlank()) {
            log("No hay token local: regístrese primero con la opción 1");
            return;
        }
        log("Solicitando reautenticación (REAUTH) con WM_Central...");
        planificador.execute(() -> {
            reconectarAuto = true;
            modoProximoAuth = "REAUTH";
            desconectarDeCentralEnPlanificador();
            intentarConectar();
        });
    }

    private void opcionRenovarToken() {
        String tokenActual = this.token;
        if (tokenActual == null || tokenActual.isBlank()) {
            log("No hay token local para renovar: use la opción 1 para registrarse");
            return;
        }
        log("Solicitando renovación de token en WM_Registry...");
        try {
            RegistryClient.RespuestaRegistry resp = registryClient.renovarToken(idWS, tokenActual);
            if (resp.statusCode() == 200 && resp.token() != null && !resp.token().isBlank()) {
                guardarToken(resp.token(), resp.expiraEn());
                log("Token renovado correctamente (válido hasta: "
                        + (resp.expiraEn() != null ? resp.expiraEn() : "desconocida") + ")");
            } else if (resp.statusCode() == 401) {
                log("WM_Registry rechazó la renovación (API key o tokenActual inválido)");
            } else if (resp.statusCode() == 404) {
                log("La estación no está registrada en WM_Registry (use la opción 1)");
            } else {
                log("Error renovando token (HTTP " + resp.statusCode() + "): "
                        + (resp.error() != null ? resp.error() : "sin detalle"));
            }
        } catch (IOException e) {
            log("No se pudo conectar con WM_Registry: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void opcionDarseDeBaja() {
        log("Solicitando baja de la estación en WM_Registry...");
        try {
            RegistryClient.RespuestaRegistry resp = registryClient.darDeBaja(idWS);
            if (resp.statusCode() == 200 || resp.statusCode() == 404) {
                try {
                    tokenStore.borrar();
                } catch (IOException e) {
                    log("Aviso: no se pudo borrar el fichero de token (" + e.getMessage() + ")");
                }
                token = null;
                tokenCaducidad = null;
                claveAES = null;
                reconectarAuto = false;
                planificador.execute(this::desconectarDeCentralEnPlanificador);
                log(resp.statusCode() == 200
                        ? "Estación dada de baja en WM_Registry y desconectada de WM_Central"
                        : "La estación ya no figuraba en WM_Registry; estado local limpiado");
            } else if (resp.statusCode() == 401) {
                log("Clave del Registry incorrecta (REGISTRY_API_KEY)");
            } else {
                log("Error al dar de baja (HTTP " + resp.statusCode() + "): "
                        + (resp.error() != null ? resp.error() : "sin detalle"));
            }
        } catch (IOException e) {
            log("No se pudo conectar con WM_Registry: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void opcionEstado() {
        boolean tieneToken = token != null && !token.isBlank();
        String estadoToken;
        if (!tieneToken) {
            estadoToken = "NO (sin token)";
        } else if (tokenCaducidad == null || tokenCaducidad.isBlank()) {
            estadoToken = "Desconocido";
        } else {
            try {
                boolean vigente = Instant.now().isBefore(OffsetDateTime.parse(tokenCaducidad).toInstant());
                estadoToken = (vigente ? "SÍ" : "CADUCADO") + " (caduca: " + tokenCaducidad + ")";
            } catch (DateTimeParseException e) {
                estadoToken = "Desconocido (caduca: " + tokenCaducidad + ")";
            }
        }
        System.out.println("\n--- ESTADO DEL MONITOR ---");
        System.out.println(" ID:             " + idWS);
        System.out.println(" Ubicación:      " + ubicacion);
        System.out.println(" Registrada:     " + (tieneToken ? "SÍ" : "NO"));
        System.out.println(" Token vigente:  " + estadoToken);
        System.out.println(" TLS cliente:    " + (contextoTLS != null ? "ACTIVO (TLS 1.3)" : "DESACTIVADO (modo dev)"));
        System.out.println(" WM_Central:     " + (central != null ? "CONECTADA" : "DESCONECTADA")
                + " (reconexión auto: " + (reconectarAuto ? "SÍ" : "NO") + ")");
        System.out.println(" Clave AES:      " + (claveAES != null ? "SÍ" : "NO"));
        System.out.println(" Engine:         " + (engineConectado ? "CONECTADO" : "DESCONECTADO"));
        System.out.println(" Fuga activa:    " + (enFuga ? "SÍ" : "NO"));
        System.out.println("--------------------------");
    }

    private void log(String texto){
      System.out.println("[" + LocalTime.now().withNano(0) + "] [MONITOR " + idWS + "] " + texto);
    }

    private static void mostrarMenu() {
        System.out.println("\n--- PANEL DE CONTROL MONITOR ---");
        System.out.println(" 1: Registrarse en WM_Registry");
        System.out.println(" 2: Reautenticarse en WM_Central (REAUTH)");
        System.out.println(" 3: Renovar token en WM_Registry");
        System.out.println(" 4: Darse de baja en WM_Registry");
        System.out.println(" 5: Mostrar estado");
        System.out.println("--------------------------------");
    }

    public void ejecutarMenu() {
        mostrarMenu();
        Scanner scanner = new Scanner(System.in);
        System.out.print("> ");
        while (scanner.hasNextLine()) {
            String opcion = scanner.nextLine().trim();
            switch (opcion) {
                case "1":
                    opcionRegistrarse();
                    break;
                case "2":
                    opcionReautenticarse();
                    break;
                case "3":
                    opcionRenovarToken();
                    break;
                case "4":
                    opcionDarseDeBaja();
                    break;
                case "5":
                    opcionEstado();
                    break;
                case "":
                    break;
                default:
                    System.out.println(" Opción no reconocida.");
                    mostrarMenu();
            }
            System.out.print("> ");
        }
    }

    public void detener() {
        reconectarAuto = false;
        cancelarTareaLatido();
        cancelarTareaReintento();
        INetworkClient c = central;
        central = null;
        if (c != null) {
            c.disconnect();
        }
        if (!planificador.isShutdown()) {
            planificador.shutdownNow();
        }
    }
    private static String envObligatoria(String nombre) {
        String valor = System.getenv(nombre);
        if (valor == null || valor.trim().isEmpty()) {
            System.err.println("ERR: Falta la variable de entorno obligatoria " + nombre);
            System.exit(1);
        }
        return valor.trim();
    }

    /**
     * Carga el contexto TLS cliente desde TRUSTSTORE_PATH y TRUSTSTORE_PASSWORD usando
     * {@link ConfiguracionTLS#clienteDesdeEntorno()}. Si falta TRUSTSTORE_PATH, impide arrancar
     * salvo que WM_DEV_SIN_TLS=true esté definido explícitamente.
     */
    private static SSLContext cargarTLS() {
        boolean permitirSinTls = "true".equalsIgnoreCase(System.getenv(ENV_DEV_SIN_TLS));
        try {
            SSLContext contexto = ConfiguracionTLS.clienteDesdeEntorno();
            if (contexto == null) {
                if (!permitirSinTls) {
                    System.err.println("[TLS] ERR: " + ConfiguracionTLS.ENV_TRUSTSTORE + " no está definida. "
                            + "El Monitor no arranca sin TLS para no exponer el token ante un servidor sin autenticar. "
                            + "Defina " + ConfiguracionTLS.ENV_TRUSTSTORE + " y "
                            + ConfiguracionTLS.ENV_TRUSTSTORE_PASSWORD
                            + " (o " + ENV_DEV_SIN_TLS + "=true solo en desarrollo local).");
                    System.exit(1);
                }
                System.err.println("[TLS] ATENCIÓN: " + ConfiguracionTLS.ENV_TRUSTSTORE
                        + " no está definida y " + ENV_DEV_SIN_TLS + "=true. "
                        + "Conexión con WM_Central SIN TLS (solo para desarrollo local).");
            } else {
                System.out.println("[TLS] Truststore cargado (" + System.getenv(ConfiguracionTLS.ENV_TRUSTSTORE)
                        + "): conexiones con WM_Central y WM_Registry por TLS 1.3");
            }
            return contexto;
        } catch (Exception e) {
            System.err.println("[TLS] No se puede cargar el truststore ("
                    + System.getenv(ConfiguracionTLS.ENV_TRUSTSTORE) + "): " + e.getMessage());
            System.exit(1);
            return null;
        }
    }
    /**
     * Escucha mensajes entrantes desde WM_Central (principalmente ENC#REVOCADA#idWS).
     * Ignora SocketTimeoutException porque en operación normal la Central no envía nada.
     */
    private void iniciarEscuchaCentral(INetworkClient cliente, String claveConexion) {
        Thread lector = new Thread(() -> {
            while (this.central == cliente) {
                try {
                    String trama = cliente.receiveMessage();
                    if (trama == null) {
                        manejarDesconexionCentral(cliente, "la Central cerró la conexión (EOT)");
                        return;
                    }
                    String claro = Cifrado.descifrar(trama, claveConexion);
                    if (claro.equals("REVOCADA#" + idWS) || claro.startsWith("REVOCADA#")) {
                        log("Claves revocadas: vuelva a autenticarse desde el menú (opción 2)");
                        reconectarAuto = false;
                        claveAES = null;
                        desconectarSiEsActual(cliente);
                        return;
                    }
                    log("Mensaje inesperado de WM_Central ignorado: " + claro);
                } catch (SocketTimeoutException e) {
                    // Timeout de lectura normal (30 s sin mensajes desde la Central): seguir esperando
                } catch (MensajeNoComprensibleException | IllegalArgumentException e) {
                    log("Mensaje no comprensible recibido desde WM_Central");
                } catch (IOException e) {
                    manejarDesconexionCentral(cliente, e.getMessage());
                    return;
                }
            }
        }, "Lector-Central-" + idWS);
        lector.setDaemon(true);
        lector.start();
    }

    private synchronized void desconectarSiEsActual(INetworkClient cliente) {
        if (this.central != cliente) {
            return;
        }
        cancelarTareaLatido();
        this.central = null;
        cliente.disconnect();
    }

    private void manejarDesconexionCentral(INetworkClient cliente, String motivo) {
        synchronized (this) {
            if (this.central != cliente) {
                return;
            }
            cancelarTareaLatido();
            this.central = null;
        }
        cliente.disconnect();
        log("Conexión con WM_Central perdida (" + motivo + ")."
                + (reconectarAuto ? " Reintentando en " + (REINTENTO_MS / 1000) + " s..." : ""));
        if (reconectarAuto) {
            programarReintento();
        }
    }

    /**
     * Verifica los argumentos de entrada y crea el monitor. Si algo no es válido, termina.
     * @param args Argumentos recibidos por consola al iniciar la aplicación.
     */
    private static WM_WS_M crearDesdeArgs(String[] args) {
        String uso = "ERR: <Puerto local para WS_E> <IP:Puerto Central> <ID de la WS (WS-03)> <Ubicación>";
        if (args.length != 4 || !args[1].contains(":")) {
            System.err.println(uso);
            System.exit(1);
        }
        try {
            int puertoEscucha = Integer.parseInt(args[0]);
            String[] ipPuerto = args[1].split(":");
            String ipCentral = ipPuerto[0];
            int puertoCentral = Integer.parseInt(ipPuerto[1]);
            String idWS = args[2];
            String ubicacion = args[3].trim();
            if (!idWS.matches("WS-\\d{2}")) {
                System.err.println("ERR: El ID de la WS debe tener el formato WS- y dos dígitos (p. ej. WS-03)");
                System.exit(1);
            }
            if (ubicacion.isEmpty() || ubicacion.contains("#")) {
                System.err.println("ERR: La ubicación no puede estar vacía ni contener '#'");
                System.exit(1);
            }
            SSLContext contextoTLS = cargarTLS();
            String registryUrl = envObligatoria("REGISTRY_URL");
            String registryApiKey = envObligatoria("REGISTRY_API_KEY");
            String dirToken = System.getenv("DIR_TOKEN");
            if (dirToken == null || dirToken.trim().isEmpty()) {
                dirToken = ".";
            }
            RegistryClient registryClient = new RegistryClient(registryUrl, registryApiKey, contextoTLS);
            TokenStore tokenStore = new TokenStore(Path.of(dirToken.trim()), idWS);
            return new WM_WS_M(
                    puertoEscucha, ipCentral, puertoCentral, idWS, ubicacion,
                    contextoTLS, registryClient, tokenStore);
        } catch (NumberFormatException e) {
            System.err.println("ERR: Puerto debe ser un número. " + e.getMessage());
            System.exit(1);
            return null;
        }
    }
    /**
     * El orden de los parámetros de entrada por línea de comandos es:
     * 1. Puerto del servidor de sockets que ofrece a WM_WS_E
     * 2. IP y Puerto de la Central en formato "IP:Puerto" (ej. "127.0.0.1:5050").
     * 3. ID de la WS: Identificador único con que esa WS está dada de alta en la red (ej. "WS-03").
     * 4. Ubicación de la WS, entre comillas si tiene espacios (ej. "Parque Central").
     *
     * @param args Argumentos recibidos por consola al iniciar la aplicación.
     */
    public static void main(String[] args) {
        WM_WS_M monitor = crearDesdeArgs(args);
        Runtime.getRuntime().addShutdownHook(new Thread(monitor::detener));
        monitor.start();
        monitor.ejecutarMenu();
    }
}
