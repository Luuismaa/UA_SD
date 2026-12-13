package wm.central;

import wm.common.protocol.EstadoWS;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

/**
 * Ficha de una estación de riego tal y como la conoce la Central.
 *
 * Solo RegistroEstaciones modifica estos datos (por eso los setters no son públicos):
 * así todos los cambios de estado pasan por un único sitio sincronizado.
 * Los campos que cambian son volatile para que cualquier hilo que los lea (p. ej. el panel)
 * vea siempre el último valor escrito por otro hilo.
 */
public class Estacion {

    /**
     * Por qué está FUERA_SERVICIO (D11). Pueden coincidir varias: una WS bloqueada a mano a la que
     * además le revocan las claves sigue bloqueada cuando vuelve con REAUTH. Solo está disponible
     * cuando no le queda ninguna.
     */
    public enum Causa {
        MANUAL("bloqueada desde la Central"),          //Bloquear/Activar del panel. Se guarda en la BD (fuera_servicio)
        CLIMA("alerta meteorológica"),                 //La pone y la quita el clima (bloque 10)
        REVOCADA("claves revocadas");                  //Se guarda en la BD (revocada). Se quita con el CLAVE_OK tras el REAUTH

        private final String descripcion;

        Causa(String descripcion) {
            this.descripcion = descripcion;
        }

        public String getDescripcion() {
            return descripcion;
        }
    }

    private final String id;
    private volatile String ubicacion;

    //Hasta que su Monitor no se autentica, la Central no sabe el estado real (punto 1 de la mecánica)
    private volatile EstadoWS estado = EstadoWS.DESCONECTADA;

    //¿Hay ahora mismo un Monitor conectado y autenticado con este ID?
    private volatile boolean conectada = false;

    //Causas de fuera de servicio. Mientras quede alguna, al conectarse o al resolver una fuga
    //pasa a FUERA_SERVICIO en vez de DISPONIBLE. Es un conjunto que no se modifica: cada cambio
    //pone uno nuevo (copia al escribir), así el panel puede leerlo desde otro hilo sin cerrojos
    //y nunca ve un conjunto a medio cambiar
    private volatile Set<Causa> causas;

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

    //Último clima conocido (de la tabla clima), solo para mostrarlo en el panel. null = WM_W no la vigila.
    //La alerta que cuenta es la causa CLIMA, que pone y quita RegistroEstaciones.aplicarClima
    private volatile BaseDatos.FilaClima clima = null;

    /**
     * @param bloqueada causa MANUAL (columna fuera_servicio de la BD)
     * @param revocada  causa REVOCADA (columna revocada de la BD)
     */
    public Estacion(String id, String ubicacion, boolean bloqueada, boolean revocada) {
        this.id = id;
        this.ubicacion = ubicacion;
        EnumSet<Causa> iniciales = EnumSet.noneOf(Causa.class);
        if (bloqueada) {
            iniciales.add(Causa.MANUAL);
        }
        if (revocada) {
            iniciales.add(Causa.REVOCADA);
        }
        this.causas = Collections.unmodifiableSet(iniciales);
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

    /**
     * Las causas de fuera de servicio que tiene ahora (vacío = ninguna). No se puede modificar.
     */
    public Set<Causa> getCausas() {
        return causas;
    }

    public boolean tieneCausa(Causa causa) {
        return causas.contains(causa);
    }

    //Bloqueada a mano desde la Central (la causa MANUAL)
    public boolean isBloqueada() {
        return causas.contains(Causa.MANUAL);
    }

    public boolean isRevocada() {
        return causas.contains(Causa.REVOCADA);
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

    public BaseDatos.FilaClima getClima() {
        return clima;
    }

    void setClima(BaseDatos.FilaClima clima) {
        this.clima = clima;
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

    /**
     * Añade o quita una causa (de paquete: solo RegistroEstaciones, dentro de sus métodos synchronized).
     * @return true si ha cambiado algo
     */
    boolean cambiarCausa(Causa causa, boolean presente) {
        if (causas.contains(causa) == presente) {
            return false;
        }
        EnumSet<Causa> nuevas = causas.isEmpty() ? EnumSet.noneOf(Causa.class) : EnumSet.copyOf(causas);
        if (presente) {
            nuevas.add(causa);
        } else {
            nuevas.remove(causa);
        }
        causas = Collections.unmodifiableSet(nuevas);
        return true;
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
        return id + " (" + ubicacion + ") " + estado + (causas.isEmpty() ? "" : " " + causas);
    }
}
