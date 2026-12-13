# Prompts usados con IA — Luis Manuel Redondo Marín

Asistente: **Claude Code** (Anthropic).

Release 1: prompts agrupados por tema. Release 2: prompts agrupados por los 11 bloques del plan de la R2
(`docs/PLAN_R2.md` y `docs/TODO_LUIS.md`). Se ha corregido la ortografía sin cambiar el contenido; cuando se adjuntó un
documento, una captura o la salida de la terminal, se indica entre corchetes.

---

# Release 1

## 1. Estructura del proyecto y Maven


2. ¿Qué diferencia hay entre un jar y un shade? No sé lo que son.
3. Entonces, ¿ahora mismo está toda la estructura bien? Hago un add, commit y push, y luego merge con develop.
4. Ya tengo Maven instalado; he ejecutado lo que me has pedido y la terminal ha devuelto esto:
   *[Adjunto la salida: compilación correcta de los cuatro módulos y la lista de jars generados.]*
   Varias cosas: ¿qué significa que tenga Maven instalado? A la hora de exponer la práctica, con Maven me garantizo
   que las dependencias estarán bien gestionadas, ¿no? Es decir, en los ordenadores de la universidad, con Docker y
   contenedores. ¿Me das luz verde para subirlo a Git?
5. Todo subido a GitHub: la refactorización del esqueleto, los POM y los paquetes cambiados. Tengo una duda: siempre
   que toco algo me sale esta notificación de VS Code, ¿qué significa? *[Adjunto una captura.]*
6. Tengo un problema con los imports: me dice que los `org.apache` no se pueden resolver. ¿Eso quiere decir que en mi
   entorno no está instalado? ¿No se supone que Maven controla las dependencias y las librerías de Kafka?
7. Me ha fallado al compilar con Maven.
8. Quiero probar a ejecutar la Central. No lo hagas tú, solo dime cómo debo hacerlo con Maven y Java; supongo que no
   será solo `javac WM_Central` más los argumentos.

## 2. Kafka: topics y conexión de la Central

1. Estoy creando los topics. ¿Puedes ayudarme a comentarlos? Primero indica la clave, luego la dirección y luego el
   contenido, por encima. *[Adjunto el documento del protocolo de comunicación.]*
3. En `crearTopicsSiNoExisten`, ¿son necesarios los cuatro argumentos? ¿Qué son las particiones y las réplicas? Si
   siempre van a ser uno, puedo eliminarlas y poner un 1 al crear el topic, ¿no?
4. ¿Por qué, si el atributo no es `static`, no me deja asignarlo? Con `broker` me da error.
5. ¿Cómo ves mi forma de conectar la Central con Kafka? No sabía que `Thread.sleep` lanza una excepción: ¿debería
   preocuparme o solo lo pongo en un try-catch?
6. Tenemos un problema: he ejecutado la Central sin levantar Kafka a propósito. Pensaba que solo saldrían por la
   terminal los intentos, pero sale un montón de texto que no me interesa. Además, no se imprime ningún intento, solo
   al final uno que dice "intento 11/10", que no tiene sentido.
7. Listo: al levantar Kafka ha funcionado y se han creado los topics, pero sigue poniendo "41/10". No sé por qué no
   suma; lo trata como si fuera texto.
8. ¡Genial, ya está! Y cuando la vuelvo a iniciar, los topics ya están creados en Kafka. Ahora, para garantizar la
   resiliencia del programa: ¿qué sucede si Kafka se cae en mitad de la ejecución? ¿Qué lo puede causar? Si lo hago
   a mano, ¿cómo podría hacer que la Central se enterase?

## 3. Planificación y seguimiento del proyecto

1. ¿Qué contexto tienes sobre la práctica? Es para crear el contexto.
2. Te paso todo. ¿Qué me recomiendas hacer ahora que ya tenemos Kafka con los topics: SQLite, sockets o Railway?
   *[Adjunto el enunciado y el documento del protocolo.]*
3. Mira lo que ha subido Jaime y actualiza qué falta para acabar el proyecto con una checklist.
4. Todo en marcha, veo la Central. Antes de hacer nada más: ¿qué queda por hacer de la checklist de antes?

## 4. Sockets entre la Central y el Monitor

1. Te adjunto también cómo nos van a evaluar. Vamos a construir los sockets en la Central para poder unirlo con la
   parte de Jaime. Dime todo lo que tengo que saber. Utiliza pseudocódigo
   para que pueda entenderlo.
   *[Adjunto la guía de corrección.]*


2. Tengo un problema: la clase `SocketClient` debe implementar `receiveMessage`, pero lo hemos movido a
   `ConexionesTramas`.

3. He levantado el contenedor de Kafka, pero no me arranca la Central.

4. Haz el .txt. Una pregunta: ¿qué hace ahora mismo el Monitor? Cuando lo ejecuto simplemente se autentica, pero no
   se puede enviar nada. ¿Necesita una interfaz gráfica?
5. Entonces, ¿todo lo relacionado con los sockets entre la Central y el Monitor está terminado? ¿Cuál sería el
    siguiente paso?

## 5. Eliminación de `sleep`

1. Jaime ha hecho el Engine. Algo muy importante que puedes añadir al contexto: el profesor ha prohibido usar
   `sleep` en toda la práctica. Localiza todos los `sleep` del proyecto y dime qué alternativas tenemos para
   reemplazarlos. Supongo que el objetivo del profesor es que nada se quede colgado esperando, porque en la vida
   real eso no sucede, así que habrá que pensar en otra estrategia.

## 6. Base de datos SQLite

1. Vamos allá. Dime todo lo que tengo que saber sobre SQLite: cómo conectarla, dónde tiene que estar y alguna recomendación.
2. Las decisiones: 1) sí; 2) primero el script y luego el menú; 3) lo más coherente es que, si cambia la ubicación,
   se respete y se reemplace la vieja por la nueva en la BD; no sé qué opinas tú, pero yo pienso eso. Ya he añadido
   `.db` al `.gitignore`. Ahora vamos a crear la BD: ¿dónde tengo que crearla, en la carpeta de `WM_Central`?


## 7. Despliegue: Docker, Railway y AWS


1. *[Railway no permite crear cuentas: adjunto el tutorial de AWS que nos ha pasado el profesor para hacerlo allí.]*
2. Necesito tu ayuda porque estoy perdidísimo. En el paso 1 pone "lanzar instancia" y ponerle de nombre Kafka, pero
   no entiendo nada: ¿dónde pongo el nombre en la terminal? *[Adjunto una captura.]*
3. Listo, ya tengo `Broker-Kafka` en ejecución.
4. Una duda: ¿le doy a "permitir que se reasocie"? *[Adjunto una captura.]*
5. Contenedor creado, pero en estado "Restarting".
6. *[Adjunto los logs del contenedor de Kafka y la memoria disponible de la máquina.]*
7. Me sale "username and password required". En el nombre del secret puse mi usuario y en el valor, el token de
   acceso que me generó Docker Hub. *[Adjunto una captura.]*
8. Estaba creando la máquina de la Central y creo que la he liado: le he dado a "Allocate Elastic IP address" y creo
    que ha cambiado la de antes. *[Adjunto una captura.]*


## 8. Interfaz de la Central (panel web)

1. Pasemos a la interfaz de la Central. Primero, ¿puedes recordarme por qué la de Jaime no se ajustaba a la práctica?
2. Ya lo he visto. Está bien, pero hay cosas que no funcionan: por ejemplo, activo una estación, le doy a regar y me
   sale denegado. *[Adjunto una captura.]*

## 9. Git y control de versiones

1. Se me ha liado: al ir a subirlo todo, había algo en `develop` de lo que no había hecho pull; he hecho merge con mi
   rama y me ha saltado un error en el merge.
2. Se me ha liado otra vez: he intentado hacer merge de mi rama en `develop`, que se suponía que estaba igual que en
   GitHub, pero al hacer el push me ha fallado.
3. *[Adjunto el error de `git pull`: "Diverging branches can't be fast-forwarded".]*

## 10. Preparación de la entrega

1. Actualiza el README.
2. Coge todos mis prompts y mételos en la carpeta, pero no hace falta que crees un .txt por cada uno, que sería mucho.

---

# Release 2 (API REST y seguridad)

## Planificación, teoría y diseño (antes del bloque 1)

1. En primer lugar necesito que hagas un plan: primero entendemos toda la teoría, luego tomamos las
   decisiones de diseño correspondientes y por último pasamos a la implementación del código.
   Te adjunto también la práctica 1 y su guía de corrección para que contrastes con lo que hay hecho y sepas dónde
   están los límites. La idea es no romper nada de lo que se hizo en la 1, ni la resiliencia ni nada de eso.
   *[Adjunto el enunciado y la guía de corrección de la R2, el tutorial de servicios web (API REST y HTTPS), el
   enunciado final de la R1 y una imagen con el reparto del trabajo.]*
2. Sí, guárdalo en `PLAN_R2`.
3. Perfecto. Explícame la teoría; comenzamos con el apartado de REST y HTTPS. Además, añade qué es una API.
4. Espera, tengo varias dudas rápidas sobre API y API web. Lo que he entendido yo es que una API es un protocolo de
   comunicación que permite intercambiar información de un programa a otro. Y la API web es básicamente una API donde
   el intercambio de información se produce por la red con el protocolo HTTP, entendible por todos los navegadores.
   Pero aquí no entiendo si la propia API web es el protocolo HTTP, o si el protocolo es lo que se usa para
   intercambiar la información entre el programa que pide una información y el que se la entrega, ¿entiendes? Luego
   tengo una pregunta: hace un año hice un proyecto donde unos compañeros mencionaban la API de Gemini para conseguir
   muchos datos sobre un proyecto. ¿Eso qué relación tiene con lo que estamos viendo?
5. No entiendo bien lo de la API REST; sobre todo no entiendo lo que es REST. Si antes hemos dicho que una API es la
   forma de pedir información, ¿REST es el estilo de diseño? No me cuadra. ¿A qué te refieres con estilo de diseño?
   ¿A las funcionalidades?
6. Pero lo de los verbos de HTTP y los códigos de estado, ¿es cuando se implementa REST en una API? Es decir, si
   respeto ese protocolo estoy implementando una API REST, pero si me lo invento sería una API web a secas, ¿no?
7. Vale, seguimos con T2, criptografía.
8. Vamos a ver el T3.
9. Lo del token lo he entendido perfectamente, pero las dos columnas de credencial del Registry y clave AES no las he
    terminado de entender. ¿Puedes volver a explicármelas para entender la tabla? *[Adjunto una captura de la tabla.]*
10. Respóndeme rápido y corto: entonces, ¿la credencial del Registry solo comprueba si el id y la ubicación coinciden
    con lo que le han dicho que deben ser?
11. Pero, ¿cómo comprueba que es correcta?
12. Espera, una pregunta sobre el cifrado con AES: ¿no me habías dicho que la mejor estrategia era un cifrado
    simétrico, compartiendo la clave K a través de un cifrado asimétrico? ¿Esto es compatible con AES?
13. Una cosilla en relación con el flujo: la WS se conecta a la API del Registry gracias a las credenciales, luego el
    Registry le da el token, y luego, para darse de alta en la Central, le entrega el token para verificar que es
    ella. La pregunta es: ¿cómo sabe la Central si ese token es bueno o no? ¿O simplemente lo lee y lo guarda?
14. O sea, que el hash del token se crea en la BD del Registry cuando entra WS-03 con las credenciales, y luego la
    Central lo comprueba con el hash que hace de lo que le entrega WS-03. Pero después de verificar el token no lo
    vuelve a guardar en otra BD ni nada, ¿no? O sea, la Central no lo guarda, sino que ya estaba guardado.
15. Vale, seguimos con el T4.
16. ¿Puedes explicarme el camino crítico? O sea, si se cae la Central, por ejemplo, y ya se había iniciado un riego,
    este sigue funcionando, ¿no? Entonces, ¿por qué es crítico si no interviene en el riego?
17. Antes de pasar al diseño tengo dudas con el T2: ¿qué es el IV y por qué GCM detecta una clave equivocada?
    Explícame esto si es necesario para la práctica. Y vuelve a explicarme lo de HTTP: he entendido los verbos, los
    códigos de error y tal, pero no entiendo lo de los sustantivos en la URL.
18. Todo claro, vamos ya al apartado de diseño.
19. Está bien, pero tengo una duda: he puesto en el diseño que los nuevos módulos los haremos en Node y Express. Mi
    compañero Jaime dice que es más fácil pasar los datos de WM_W a la Central si ambos están en Java, y que así puede
    usar también el ScheduledExecutorService. Me ha dicho que OpenWeather y WM_W están en Java y el Registry en .js.
    Me pongo en `develop` para que lo puedas ver; SON VERSIONES PROVISIONALES Y NO DEFINITIVAS.
    *[Con `docs/DISENO_R2.md` abierto en el editor.]*


## Bloque 1. Cifrado AES-256-GCM (`Cifrado.java`)

1. Pregunta rápida: el cifrado AES-256-GCM, ¿también abarca el socket entre la Central y el Monitor, o solo Kafka
   entre la Central y el Engine?
2. Otra duda: ¿cómo cifra `Cipher`? O sea, ¿coge el texto y lo multiplica por los bits de la clave?


## Bloque 2. Socket TLS entre Monitor y Central

1. Bloque 2. Explica lo del TLS y qué problemas resuelve; si no me equivoco, era lo del cifrado asimétrico para pasar
   las claves K del cifrado AES. Explica también qué es lo del truststore, el `keytool` y los cambios en el Dockerfile
   para las variables. NO hagas un .txt explicando el bloque 2: explícalo en el chat y yo tomo mis propios apuntes.

## Bloque 4. Auditoría

1. *[Cito un fragmento de tu explicación: el hilo escritor reintenta hasta 3 veces el INSERT si otro proceso tiene la
   BD ocupada más de 3 s ("database is locked").]*
   Esto que has dicho no coincide con lo que me dijiste en el bloque 3: que los procesos escriben en un archivo aparte
   que luego se suma al original y se inscribe en la BD, evitando los conflictos de accesos simultáneos a la BD.

## Bloque 5. AUTH/REAUTH con token

1. Una cosa rápida para no confundirme: con AUTH, ¿te refieres a la autenticación, cuando una WS se conecta a la
   Central?

## Bloque 8. Foto de estado (`FotoEstado` y `VigilanteKafka`)

1. Me estoy rayando con lo de las fotos. Lo que hace una foto es coger el estado de la WS y compararlo cada segundo con
   la foto anterior que hay en la BD, y actualiza en la BD los datos cuyas firmas no coinciden. Pero, ¿no se supone
   que los datos reales están en memoria? Explícame el flujo para verlo más claro.

## Bloque 9. API_Central

1. No entiendo lo del `ServidorApi`: ¿era necesario? ¿A qué te refieres con que es como el panel de la Central? ¿Qué
   función desempeña para que sea necesario?

## Bloque 11. Despliegue en AWS

1. Explícame muy bien este bloque, porque estoy bastante
   perdido con el tema del despliegue y AWS.
2. Ya he hecho el commit a `master` y las 7 acciones de GitHub Actions dan el OK. Vamos a pasar a configurar AWS.
   Apóyate en la guía y explícamelo paso a paso.
3. La IP estática de la Central está bien, es 184.194.154.93. La salida:
   *[Adjunto la salida de la terminal de la EC2: versión de Ubuntu, memoria y disco, contenedores, volúmenes, y que no
   está instalado Docker Compose.]*
4. *[Adjunto la salida de la instalación de Docker Compose, la limpieza de apt, `docker system df`, la swap activa y
  la parada del contenedor antiguo de la Central.]*
5. *[Adjunto la salida del despliegue: el `.env` y los certificados extraídos con permisos 600, el `pull` y el `up` de
   `compose-cloud.yml`, los cuatro contenedores arriba, los logs de la migración de la BD y la limpieza de imágenes.]*

6. En el mismo fichero `prompts_claude_luis.md`, añade la R2 y coloca todos los prompts como ya están en la R1,
    enumerados y por bloque de los 11.
