package wm.fo;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.GridLayout;
import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import javax.swing.BorderFactory;
import javax.swing.JButton;
import javax.swing.JComboBox;
import javax.swing.JFileChooser;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JSpinner;
import javax.swing.JSplitPane;
import javax.swing.JTable;
import javax.swing.JTextArea;
import javax.swing.SpinnerNumberModel;
import javax.swing.SwingConstants;
import javax.swing.SwingUtilities;
import javax.swing.table.DefaultTableCellRenderer;
import javax.swing.table.DefaultTableModel;

import wm.common.kafka.Topics;

public class WM_FO extends JFrame{
    private volatile long ultimoLatidoCentral = System.currentTimeMillis();
    private final ScheduledExecutorService watchdog = Executors.newSingleThreadScheduledExecutor();

    private List<String> lineasFichero = null;
    private int indiceFichero = 0;

    private final String broker;
    private final String idFO;
    private final KafkaFOManager kafkaManager;
    
    //Componentes de la interfaz Swing
    private JComboBox<String> comboEstaciones;
    private JSpinner spinnerDuracion;
    private JButton btnSolicitar;
    private JButton btnCargarFichero;
    private JTextArea txtLog;
    private JLabel lblCaudal;
    private JLabel lblVolumen;
    private JLabel lblEstadoRiego;

    //Table de estaciones globales
    private DefaultTableModel modelTabla;
    private final ScheduledExecutorService executorFichero = Executors.newSingleThreadScheduledExecutor();

    public WM_FO(String broker, String idFO){
        super("Operario de campo - "+idFO);
        this.broker=broker;
        this.idFO=idFO;
        this.kafkaManager = new KafkaFOManager(broker, idFO);
        initGUI();
        iniciarKafka();
    }
    private void initGUI(){
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        setSize(850, 600);
        setLocationRelativeTo(null);
        setLayout(new BorderLayout(10, 10));

        //PANEL SUPERIOR: Cabecera e Identificación
        JPanel panelHeader = new JPanel(new FlowLayout(FlowLayout.LEFT));
        panelHeader.setBackground(new Color(45,52,54));
        JLabel lblTitulo = new JLabel("OPERARIO: " +idFO + " | Broker: " + broker);
        lblTitulo.setForeground(Color.WHITE);
        lblTitulo.setFont(new Font("SansSerif", Font.BOLD, 14));
        panelHeader.add(lblTitulo);
        add(panelHeader, BorderLayout.NORTH);

        //PANEL CENTRAL: Izqierda(Acciones y telemetria) - Derecha(Table WS)
        JSplitPane splitCentral = new JSplitPane(JSplitPane.HORIZONTAL_SPLIT);
        splitCentral.setResizeWeight(0.5);

        //Subpanel Izquierdo: Conrtoles
        JPanel panelIzquierdo = new JPanel(new BorderLayout(10,10));

        //Formulario de solicitud manual
        JPanel panelForm = new JPanel(new GridLayout(4,2,5,5));
        panelForm.setBorder(BorderFactory.createTitledBorder("Solicitud manual de riego"));
        panelForm.add(new JLabel(" Estacion (WS):"));
        comboEstaciones = new JComboBox<>();
        panelForm.add(comboEstaciones);
        panelForm.add(new JLabel(" Duracion (segs)"));
        spinnerDuracion = new JSpinner(new SpinnerNumberModel(30,5,3600,5));
        panelForm.add(spinnerDuracion);
        btnSolicitar = new JButton("Solicitar Riego");
        btnSolicitar.setBackground(new Color(46,204,113));
        btnSolicitar.setForeground(Color.WHITE);
        btnSolicitar.setFont(new Font("SansSerif", Font.BOLD,12));
        btnSolicitar.addActionListener(e->enviarSolicitudManual());
        panelForm.add(btnSolicitar);
        btnCargarFichero = new JButton("Ejecutar Fichero...");
        btnCargarFichero.addActionListener(e -> cargarFicheroProcesos());
        panelForm.add(btnCargarFichero);

        panelIzquierdo.add(panelForm, BorderLayout.NORTH);

        //Panel de telemetria activa
        JPanel panelTelemetria = new JPanel(new GridLayout(3,1,5,5));
        panelTelemetria.setBorder(BorderFactory.createTitledBorder("Telemetria en tiempo real"));
        lblEstadoRiego = new JLabel("Estado: en reposo", SwingConstants.CENTER);
        lblEstadoRiego.setFont(new Font("SansSerif", Font.BOLD, 13));
        lblCaudal = new JLabel("Caudal: -- L/min", SwingConstants.CENTER);
        lblVolumen = new JLabel("Volumen acumulado: -- L", SwingConstants.CENTER);
        panelTelemetria.add(lblEstadoRiego);
        panelTelemetria.add(lblCaudal);
        panelTelemetria.add(lblVolumen);
        panelIzquierdo.add(panelTelemetria, BorderLayout.CENTER);

        splitCentral.setLeftComponent(panelIzquierdo);

        //Subpanel Derecho: Tabla de WS disponibles
        String[] columnas = {"ID Estación", "Ubicación", "Estado"};
        modelTabla = new DefaultTableModel(columnas, 0){
            @Override 
            public boolean isCellEditable(int row, int col){
                return false;
            }
        };
        JTable tablaWS = new JTable(modelTabla);
        tablaWS.setDefaultRenderer(Object.class, new RenderizadorEstadoWS());
        JScrollPane scrollTabla = new JScrollPane(tablaWS);
        scrollTabla.setBorder(BorderFactory.createTitledBorder("Red Global de Estaciones (WS)"));
        
        splitCentral.setRightComponent(scrollTabla);
        add(splitCentral, BorderLayout.CENTER);

        //PANEL INFERIOR: Consola de mensajes
        txtLog = new JTextArea(8,50);
        txtLog.setEditable(false);
        txtLog.setFont(new Font("Monospaced", Font.PLAIN, 11));
        JScrollPane scrollLog = new JScrollPane(txtLog);
        scrollLog.setBorder(BorderFactory.createTitledBorder("Registro de aplicación / Mensajes central"));
        add(scrollLog, BorderLayout.SOUTH);

        //Iniciar el watchdog
        watchdog.scheduleAtFixedRate(()->{
            if(System.currentTimeMillis() - ultimoLatidoCentral > 10000){
                SwingUtilities.invokeLater(()->{
                    lblEstadoRiego.setText("Imposible conectar con WM_Central");
                    lblEstadoRiego.setForeground(Color.RED);
                });
            }
        }, 10, 2, TimeUnit.SECONDS);
    }
    private void iniciarKafka(){
        log("COnectando a Kafka...");
        kafkaManager.iniciarEscucha((topic,mensaje)->
            SwingUtilities.invokeLater(() ->
                procesarEvento(topic,mensaje)
        ));
    }
    private void procesarEvento(String topic, String mensaje){
        switch(topic){
            case Topics.RIEGO_PASOS_AUTORIZACION -> {
                log("[AUTORIZACIÓN] "+ mensaje);
                //Formato esperado: PASO#F0-01#WS-03#DENEGADA#motivo
                String[] partes = mensaje.split("#");
                if (partes.length >= 4 && "DENEGADA".equals(partes[3])) {
                    lblEstadoRiego.setText("Estado: Petición Denegada");
                    lblEstadoRiego.setForeground(Color.RED);
                    
                    // Si estamos en modo fichero, continuar al siguiente a los 4 segundos
                    if (lineasFichero != null && indiceFichero < lineasFichero.size()) {
                        executorFichero.schedule(
                            () -> SwingUtilities.invokeLater(this::programarSiguienteOrden),
                            4,
                            TimeUnit.SECONDS
                        );
                    }
                }
            }
            case Topics.ESTADO_RIEGO_FO -> actualizarTelemetria(mensaje);
            case Topics.RESUMEN_RIEGO -> {
                log("[FIN RIEGO] Resumen final: " + mensaje);
                lblEstadoRiego.setText("Estado: Finalizado");
                lblEstadoRiego.setForeground((Color.BLACK));
                //Continuar 4s DESPUÉS de que concluya el riego
                if(lineasFichero != null){
                    executorFichero.schedule(
                        () -> SwingUtilities.invokeLater(this::programarSiguienteOrden),
                        4,
                        TimeUnit.SECONDS
                    );
                }
            }
            case Topics.FUGA_RIEGO -> {
                log("[¡ALERTA FUGA!] "+ mensaje);
                lblEstadoRiego.setText("Estado: ¡FUGA DETECTADA!");
                lblEstadoRiego.setForeground(Color.RED);
            }
            case Topics.ESTADO_GLOBAL_WS -> actualizarEstadoGlobalWS(mensaje);
            
        }
    }
    private void actualizarTelemetria(String mensaje){
        //Formato: TELEMETRIA#idFO#idWS#caudal#volumen
        String[] partes = mensaje.split("#");
        if(partes.length >= 5){
            lblEstadoRiego.setText("Regando en estacion: " + partes[2]);
            lblEstadoRiego.setForeground(new Color(39,174,96));
            lblCaudal.setText("Caudal: " + partes[3] + " L/min");
            lblVolumen.setText("Volumen acumulado: " + partes[4] + " L");
        }
    }
    private void actualizarEstadoGlobalWS(String mensaje){
        ultimoLatidoCentral = System.currentTimeMillis();
        //Ahora si se borra el mensaje al reconectar
        if(lblEstadoRiego.getText().equals("Imposible conectar con WM_Central")){
            lblEstadoRiego.setText("Estado: conexión con WM_Central recuperada");
            lblEstadoRiego.setForeground(Color.BLACK);
        }
        // Formato: ESTADO_WS#idWS#ubicacion#estado
        String[] partes = mensaje.split("#");
        if(partes.length >=4){
            String id = partes[1];
            String ubi = partes[2];
            String est = partes[3];
            boolean encontrada = false;
            for(int i=0; i <modelTabla.getRowCount(); i++){
                if(modelTabla.getValueAt(i, 0).equals(id)){
                    modelTabla.setValueAt(ubi, i, 1);
                    modelTabla.setValueAt(est, i, 2);
                    encontrada = true;
                    break;
                }
            }
            if(!encontrada){
                modelTabla.addRow(new Object[]{id,ubi,est});
                comboEstaciones.addItem(id);
            }
        }
    }
    private void enviarSolicitudManual(){
        String estacionSel = (String) comboEstaciones.getSelectedItem();
        if(estacionSel ==null){
            JOptionPane.showMessageDialog(this, "Seleccione una estación de la lista.", 
                "Aviso",JOptionPane.WARNING_MESSAGE);
            return;
        }
        int duracion = (Integer) spinnerDuracion.getValue();
        log("Enviando solicitud a CENTRAL para " + estacionSel + " (" + duracion +
            " s)...");
        kafkaManager.solicitarRiego(estacionSel, duracion);
    }
    private void cargarFicheroProcesos(){
        JFileChooser chooser = new JFileChooser();
        if(chooser.showOpenDialog(this) == JFileChooser.APPROVE_OPTION){
            File file = chooser.getSelectedFile();
            procesarFichero(file);
        }
    }
    private void procesarFichero(File file){
        log("Leyendo fichero de automatización: " + file.getName());
        lineasFichero= new ArrayList<>();
        try(BufferedReader reader = new BufferedReader(new FileReader(file))){
            String linea;
            while((linea = reader.readLine()) != null){
                linea = linea.trim();
                if(!linea.isEmpty() && !linea.startsWith("#")){
                    lineasFichero.add(linea);
                }
            }
            //Iniciar procesamiento secuencial con pausa programada de 4 segundos
            indiceFichero = 0;
            programarSiguienteOrden();
        }catch(Exception e){
            log("ERR al procesar fichero: " + e.getMessage());
        }
    }
    private void programarSiguienteOrden(){
        // Garantizar que este método se ejecuta en el hilo de Swing
        if(!SwingUtilities.isEventDispatchThread()){
            SwingUtilities.invokeLater(this::programarSiguienteOrden);
            return;
        }
        // Si no hay ningún fichero cargado, no hacemos nada
        if(lineasFichero == null){
            return;
        }
        // Avanzar por las líneas hasta encontrar una orden válida
        while(indiceFichero < lineasFichero.size()){
            int numeroOrden = indiceFichero + 1;
            String linea = lineasFichero.get(indiceFichero);
            indiceFichero++;
            String[] partes = linea.split("#", -1);
            // Formato esperado: WS-03#60
            if(partes.length < 2){
                log("[FICHERO] Orden " + numeroOrden + " ignorada: formato incorrecto");
                continue;
            }
            String idWS = partes[0].trim();
            int duracion;
            try{
                duracion = Integer.parseInt(partes[1].trim());
            }
            catch(NumberFormatException e){
                log("[FICHERO] Orden " + numeroOrden + " ignorada: duración no numérica");
                continue;
            }
            if(idWS.isEmpty() || duracion <= 0){
                log("[FICHERO] Orden " + numeroOrden + " ignorada: estación o duración no válida");
                continue;
            }
            log("[FICHERO] Solicitando riego en " + idWS + " por " + duracion + "s");
            // Esperar al RESUMEN o DENEGADA antes de continuar
            kafkaManager.solicitarRiego(idWS, duracion);
            return;
        }
        // No quedan más órdenes: finalizar el modo fichero
        log("[FICHERO] Finalizada la ejecución del archivo");
        lineasFichero = null;
        indiceFichero = 0;
    }

    // Renderizador de filas según el estado de cada estación
private class RenderizadorEstadoWS extends DefaultTableCellRenderer {
    @Override
    public Component getTableCellRendererComponent(
            JTable table, Object value, boolean isSelected,
            boolean hasFocus, int row, int column) {
        Component c = super.getTableCellRendererComponent(
                table, value, isSelected, hasFocus, row, column);
        if(!isSelected){
            String estado = String.valueOf(table.getValueAt(row, 2));
            switch(estado){
                case "DISPONIBLE" ->
                    c.setBackground(new Color(144, 238, 144));
                case "REGANDO" ->
                    c.setBackground(new Color(50, 205, 50));
                case "FUGA" ->
                    c.setBackground(new Color(255, 99, 71));
                case "FUERA_SERVICIO" ->
                    c.setBackground(Color.ORANGE);
                case "DESCONECTADA" ->
                    c.setBackground(Color.LIGHT_GRAY);
                default ->
                    c.setBackground(Color.WHITE);
            }
            c.setForeground(Color.BLACK);
        }
        return c;
    }
}

    private void log(String mensaje){
        txtLog.append("[" + LocalTime.now().withNano(0) + "]" + mensaje + "\n");
        txtLog.setCaretPosition(txtLog.getDocument().getLength());
    }
    private static void checkArgs(String[] args){
        if(args.length != 2 || !args[0].contains(":")){
            System.err.println("Uso: WM_FO <Broker_IP:Puerto> <ID_Operacion");
            System.err.println("Ejemplo: WM_FO localhost:9092 FO-01");
            System.exit(1);
        }
    }
    public static void main(String[] args){
        checkArgs(args);
        String broker = args[0];
        String idFO = args[1];

        SwingUtilities.invokeLater(() -> {
            WM_FO frame = new WM_FO(broker, idFO);
            frame.setVisible(true);
        });
    }
}

