package wm.central;

import wm.common.protocol.EstadoWS;

/**
 * Ficha de una estación de riego tal y como la conoce la Central.
 *
 * Solo RegistroEstaciones modifica estos datos (por eso los setters no son públicos):
 * así todos los cambios de estado pasan por un único sitio sincronizado.
 * Los campos que cambian son volatile para que cualquier hilo que los lea (p. ej. el panel)
 * vea siempre el último valor escrito por otro hilo.
 */
public class Estacion {

    private final String id;
    private volatile String ubicacion;

    //Hasta que su Monitor no se autentica, la Central no sabe el estado real (punto 1 de la mecánica)
    private volatile EstadoWS estado = EstadoWS.DESCONECTADA;

    //¿Hay ahora mismo un Monitor conectado y autenticado con este ID?
    private volatile boolean conectada = false;

    //¿La ha bloqueado la Central? Se guarda en la BD y sobrevive a reinicios. Mientras esté
    //bloqueada, al conectarse o al resolver una fuga pasa a FUERA_SERVICIO en vez de DISPONIBLE
    private volatile boolean bloqueada;

    //Datos del riego en curso para el panel (llegan con la telemetría de la WS)
    private volatile double caudal = 0.0;      //L/min
    private volatile double volumen = 0.0;     //L acumulados (se queda el del último riego)
    private volatile String operario = null;   //quién lo pidió: FO-xx, MANUAL o CENTRAL

    //IP del Monitor (la del socket), para la auditoría: los mensajes de Kafka no traen la IP de
    //quien los envía, pero el Engine está en el mismo PC que su Monitor. Se queda la última conocida
    private volatile String ip = null;

    //Clave AES-256 de esta WS (Base64), la de la BD (D12). Se queda en memoria aunque el Monitor
    //se desconecte: el Engine puede seguir regando y la Central tiene que descifrar su FIN (bloque 6).
    //No tiene getter público ni sale en toString(): es un secreto
    private volatile String claveAes = null;

    //Conexión del Monitor mientras está autenticado (null si no lo está). Permite que otro hilo
    //lo eche: baja en el Registry o revocación
    private volatile Sesion sesion = null;

    //Problema de comunicación por Kafka con esta WS, p. ej. "MENSAJES_NO_COMPRENSIBLES" (su Engine
    //cifra con otra clave). null = sin problema. Se ve en el panel (y en estado_ws, bloque 8)
    private volatile String error = null;

    public Estacion(String id, String ubicacion, boolean bloqueada) {
        this.id = id;
        this.ubicacion = ubicacion;
        this.bloqueada = bloqueada;
    }

    public String getId() {
        return id;
    }

    public String getUbicacion() {
        return ubicacion;
    }

    public EstadoWS getEstado() {
        return estado;
    }

    public boolean isConectada() {
        return conectada;
    }

    public boolean isBloqueada() {
        return bloqueada;
    }

    public double getCaudal() {
        return caudal;
    }

    public double getVolumen() {
        return volumen;
    }

    public String getOperario() {
        return operario;
    }

    public String getIp() {
        return ip;
    }

    //De paquete: solo la usan las clases de la Central (descifrar y cifrar mensajes de esta WS)
    String getClaveAes() {
        return claveAes;
    }

    Sesion getSesion() {
        return sesion;
    }

    public String getError() {
        return error;
    }

    //Setters de paquete: solo los usa RegistroEstaciones

    void setIp(String ip) {
        this.ip = ip;
    }

    void setClaveAes(String claveAes) {
        this.claveAes = claveAes;
    }

    void setSesion(Sesion sesion) {
        this.sesion = sesion;
    }

    void setError(String error) {
        this.error = error;
    }

    void setUbicacion(String ubicacion) {
        this.ubicacion = ubicacion;
    }

    void setEstado(EstadoWS estado) {
        this.estado = estado;
    }

    void setConectada(boolean conectada) {
        this.conectada = conectada;
    }

    void setBloqueada(boolean bloqueada) {
        this.bloqueada = bloqueada;
    }

    void setCaudal(double caudal) {
        this.caudal = caudal;
    }

    void setVolumen(double volumen) {
        this.volumen = volumen;
    }

    void setOperario(String operario) {
        this.operario = operario;
    }

    @Override
    public String toString() {
        return id + " (" + ubicacion + ") " + estado + (bloqueada ? " [bloqueada]" : "");
    }
}
