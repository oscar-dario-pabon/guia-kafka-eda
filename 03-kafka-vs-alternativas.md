# 03 — Kafka frente a otras tecnologías de mensajería asíncrona

[← 02 Qué es Kafka](02-que-es-kafka.md) · [Índice](README.md) · [Siguiente: Conceptos fundamentales →](04-conceptos-fundamentales.md)

---

## 3.1 La distinción que ordena todo: broker inteligente vs consumidor inteligente

Antes de comparar productos, hay una división conceptual que separa dos familias enteras.

**Broker inteligente / consumidor tonto** (RabbitMQ, ActiveMQ, SQS, JMS en general):

El broker hace el trabajo. Rutea según reglas, mantiene el estado de cada mensaje
(pendiente / en vuelo / confirmado), reintenta, aplica prioridades, programa entregas
diferidas y borra el mensaje cuando se confirma. El consumidor solo recibe y responde
"ok" o "error".

**Log / consumidor inteligente** (Kafka, Pulsar, Kinesis, Redpanda):

El broker es casi un fichero. Guarda bytes ordenados y los sirve. Es el consumidor quien
lleva su posición, decide cuándo avanzarla, cuándo rebobinar y cómo manejar los errores.

Ninguna es superior. Son compromisos distintos:

| | Broker inteligente | Log |
|---|---|---|
| Estado por mensaje | sí (coste por mensaje) | no (coste por partición) |
| Throughput máximo | decenas de miles/s | cientos de miles a millones/s |
| Enrutamiento | rico (topic, headers, fanout) | solo nombre de topic |
| Prioridades / delay | nativos | no existen |
| Reproceso histórico | imposible (el mensaje se borró) | trivial |
| N consumidores del mismo flujo | una cola por consumidor | un `group.id` por consumidor |
| Un mensaje "atascado" | se aísla en una DLQ y el resto avanza | bloquea su partición (hay que gestionarlo) |
| Complejidad operativa | menor | mayor |

**Ese último punto es el compromiso más importante en la práctica.** En RabbitMQ, un
mensaje envenenado se va a la DLQ y los demás siguen. En Kafka, si el registro en offset
1000 falla siempre, los offsets 1001+ de esa partición **no se procesan** hasta que
resuelvas. Es la contrapartida directa del orden garantizado, y es la razón de que el
módulo 10 exista.

---

## 3.2 Kafka vs RabbitMQ

El duelo más frecuente. Son herramientas para problemas distintos que se solapan en el
medio.

| Dimensión | Apache Kafka | RabbitMQ |
|---|---|---|
| Modelo | log distribuido persistente | broker de colas (AMQP 0-9-1) |
| Enrutamiento | topic → partición por clave | exchanges: direct, topic, fanout, headers |
| Retención tras consumo | configurable (días, infinito, compactado) | el mensaje se borra al hacer ack |
| Replay | nativo (`seek` a cualquier offset) | no |
| Orden | estricto por partición | por cola con un solo consumidor |
| Throughput típico | 100K–1M+ msg/s | 20K–50K msg/s (más con quorum queues y tuning) |
| Latencia típica | 2–20 ms | 1–5 ms |
| Prioridades | no | sí |
| Entrega diferida / TTL por mensaje | no (se emula con topics de retry) | sí, nativo |
| DLQ | manual, con topic y publisher | nativa (`x-dead-letter-exchange`) |
| Multi-consumidor del mismo flujo | trivial (grupos independientes) | requiere una cola por consumidor |
| Consumidores por unidad de paralelismo | 1 por partición (tope duro) | N por cola, sin tope |
| Streams / procesamiento con estado | Kafka Streams, ksqlDB, Flink | no |
| Curva de aprendizaje | pronunciada | suave |
| Operación | exigente | manejable |
| Protocolo | binario propio | AMQP, MQTT, STOMP |

**Elige RabbitMQ si:** necesitas colas de trabajo con prioridades o retrasos; el
enrutamiento por contenido es central; tienes que aislar mensajes envenenados sin frenar
al resto; el volumen es moderado; quieres empezar hoy sin curva de aprendizaje; o
necesitas AMQP/MQTT por interoperabilidad.

**Elige Kafka si:** varios equipos consumen el mismo flujo; necesitas replay o histórico;
el volumen es alto; necesitas orden por entidad con paralelismo; vas a hacer
procesamiento en tiempo real; o quieres una plataforma de datos, no solo transporte.

> **Muchas empresas usan los dos.** Kafka como backbone de eventos de dominio entre
> equipos, RabbitMQ o similar para colas de trabajo internas con prioridad y reintentos
> finos. No es una decisión excluyente y presentarla como tal es un error frecuente.

---

## 3.3 Kafka vs ActiveMQ Artemis / JMS

Si vienes del mundo Java EE, esta es tu referencia mental.

| Dimensión | Kafka | ActiveMQ Artemis (JMS) |
|---|---|---|
| Estándar | protocolo propio | JMS 2.0, AMQP, MQTT, STOMP |
| Modelo | log | colas + topics JMS |
| Transacciones XA | no (tiene las suyas propias, no XA) | sí, XA con dos fases |
| Suscripción durable | por diseño (offsets) | `durable subscriber` |
| Selectores de mensaje | no | sí (sintaxis SQL-like) |
| Throughput | mucho mayor | moderado |
| Integración con EJB/JTA | no | nativa |

**El punto que más duele al migrar:** en JMS, un topic con dos suscriptores durables
entrega a ambos y el broker lleva la cuenta. En Kafka esa noción no existe: creas dos
`group.id`. Suena parecido, pero la semántica de errores, reintentos y "mensaje pendiente"
es completamente distinta. No traduzcas conceptos uno a uno; reaprende el modelo.

**Elige Artemis/JMS si:** necesitas XA de verdad (por ejemplo, transacción única entre
base de datos y cola), estás en un stack Jakarta EE tradicional, o necesitas selectores
del lado del broker.

**El caso realista:** en migraciones, JMS y Kafka conviven durante años. Un puente
JMS↔Kafka (Camel, Connect) es un patrón común y perfectamente sano.

---

## 3.4 Kafka vs AWS SQS / SNS / Kinesis

Si estás en AWS, esta es la comparación práctica.

### SQS (colas)

| | Kafka | SQS |
|---|---|---|
| Orden | por partición | solo en colas FIFO |
| Throughput FIFO | sin límite práctico | 300 msg/s (3.000 con batching) por grupo |
| Retención | configurable, hasta infinita | máx. 14 días, y **el mensaje se borra al procesarlo** |
| Replay | sí | no |
| Multi-consumidor | grupos | necesitas SNS delante con fanout a N colas |
| Visibility timeout | no aplica | sí, y hay que dimensionarlo bien |
| Delay / DLQ | manual | nativos |
| Operación | tuya (o gestionada) | cero |
| Coste | infraestructura | por petición (barato a poco volumen, caro a mucho) |

**SQS gana claramente** cuando: quieres cero operación, el volumen es bajo o irregular, y
necesitas una cola de trabajo simple con DLQ. Es la opción por defecto correcta para
tareas asíncronas dentro de una aplicación en AWS.

**Kafka gana** cuando: necesitas orden con throughput, replay, o varios equipos leyendo el
mismo flujo.

### Kinesis Data Streams

Kinesis es *conceptualmente casi idéntico a Kafka*: log particionado (shards en lugar de
particiones), offsets (sequence numbers), consumidores independientes.

Diferencias que importan:

- **Retención:** hasta 365 días (con coste extra), frente a la infinita de Kafka.
- **Sin compactación de log.** Si tu caso es un changelog por clave, Kinesis no lo hace.
- **Ecosistema:** Kinesis tiene lo de AWS. Kafka tiene Connect, Streams, ksqlDB, Debezium
  y una comunidad enorme. La diferencia es grande.
- **Límites duros por shard:** 1 MB/s o 1.000 registros/s de entrada, 2 MB/s de salida.
  Resplitear shards es más incómodo que añadir particiones.
- **Operación:** cero. Es la ventaja real.

**Kinesis gana si** estás 100% en AWS, no quieres operar nada y tus necesidades caben en
sus límites. **MSK** (Kafka gestionado de AWS) es el punto medio: API de Kafka con
operación reducida.

### SNS

SNS es fanout puro sin persistencia. Se combina con SQS (SNS → N colas SQS). Comparado con
Kafka, no hay replay ni orden ni retención. Es una pieza de plomería, no una plataforma de
eventos.

---

## 3.5 Kafka vs Apache Pulsar

El competidor técnicamente más interesante.

| Dimensión | Kafka | Pulsar |
|---|---|---|
| Arquitectura | brokers con almacenamiento local | cómputo (brokers) y almacenamiento (BookKeeper) separados |
| Escalado | rebalanceo de particiones (mueve datos) | añadir brokers es instantáneo, no mueve datos |
| Multi-tenancy | por convención (ACLs, prefijos) | nativa (tenants, namespaces, cuotas) |
| Modelos de suscripción | grupos de consumidores | exclusive, failover, **shared**, key_shared |
| Colas de trabajo | mal encaje | `shared` da colas de trabajo reales |
| Geo-replicación | MirrorMaker 2 (add-on) | nativa |
| Almacenamiento por niveles a S3 | Kafka 4.x lo tiene (tiered storage) | maduro desde hace más tiempo |
| Colas con delay/TTL | no | sí |
| Componentes a operar | brokers + controllers KRaft | brokers + BookKeeper + ZooKeeper/etcd |
| Ecosistema y comunidad | mucho mayor | menor |
| Talento disponible | abundante | escaso |

Pulsar resuelve varias limitaciones reales de Kafka: la suscripción `shared` te da colas de
trabajo con paralelismo desacoplado del número de particiones (en Kafka nunca puedes tener
más consumidores útiles que particiones), y separar cómputo de almacenamiento hace el
escalado mucho menos doloroso.

Y aun así, la mayoría de las empresas eligen Kafka. La razón no es técnica: es ecosistema,
talento disponible y madurez de las herramientas. La complejidad operativa de Pulsar
(tres sistemas en lugar de uno) tampoco ayuda.

**Elige Pulsar si:** multi-tenancy fuerte es un requisito duro, necesitas colas de trabajo
*y* streaming en la misma plataforma, o el patrón de escalado de Kafka te ha dado
problemas reales.

---

## 3.6 Kafka vs NATS / NATS JetStream

NATS core es mensajería pub/sub extremadamente rápida y sin persistencia — *fire and
forget*, latencias de microsegundos, un binario de ~15 MB. JetStream le añade persistencia
y semántica de streams.

| | Kafka | NATS JetStream |
|---|---|---|
| Latencia | ms | µs–ms |
| Huella operativa | JVM, discos, tuning | un binario, configuración mínima |
| Persistencia | núcleo del diseño | añadida (JetStream) |
| Request/reply | no | nativo |
| Edge / IoT | pesado | excelente (clústeres leaf) |
| Ecosistema de datos | enorme | pequeño |

**NATS gana** en latencia, simplicidad operativa, edge/IoT y cuando quieres pub/sub +
request/reply en la misma herramienta. **Kafka gana** en retención masiva, procesamiento
de streams y en integración con el mundo de los datos.

---

## 3.7 Kafka vs Redis Streams

Redis Streams es una estructura de datos de Redis con `XADD`/`XREADGROUP` que imita el
modelo de Kafka: log, grupos de consumidores, acks.

Es una opción excelente si **ya tienes Redis** y necesitas un stream ligero. Latencia
sub-milisegundo, cero infraestructura nueva.

Deja de serlo cuando: los datos no caben en memoria (Redis es en memoria, Kafka en disco),
necesitas retención de días, necesitas durabilidad fuerte (la persistencia de Redis es de
mejores esfuerzos), o necesitas replay y procesamiento de streams.

**Regla:** Redis Streams para volúmenes de trabajo con horizonte corto. Kafka para el
backbone de eventos.

---

## 3.8 Redpanda: la nota al pie que importa

Redpanda implementa el **protocolo de Kafka** en C++, sin JVM y sin ZooKeeper. Tus
aplicaciones Spring Kafka funcionan sin cambiar una línea, solo apuntando a otro host.
Ofrece menor latencia de cola (p99), menor huella y operación más simple. La licencia es
BSL (source-available, no Apache 2.0) para algunas partes.

Si tu problema con Kafka es operativo y no de modelo, merece una prueba. Todo lo que
aprendas en esta guía se aplica.

---

## 3.9 Tabla de decisión rápida

| Tu necesidad | Elección natural |
|---|---|
| Cola de trabajo con prioridades o delay | RabbitMQ, SQS |
| Varios equipos leyendo el mismo flujo | **Kafka** |
| Replay / reprocesar histórico | **Kafka**, Pulsar |
| Orden por entidad con alto throughput | **Kafka**, Pulsar, Kinesis |
| Enrutamiento complejo por contenido | RabbitMQ |
| Cero operación, todo en AWS | SQS, Kinesis, MSK |
| Latencia mínima, huella mínima | NATS |
| Ya tengo Redis, necesito poco | Redis Streams |
| Multi-tenancy fuerte | Pulsar |
| CDC desde bases de datos | **Kafka** + Debezium |
| Procesamiento con estado en tiempo real | **Kafka** Streams, Flink |
| Transacciones XA con la base de datos | ActiveMQ Artemis / JMS |
| Aislar mensajes envenenados sin bloquear | RabbitMQ, SQS (o Kafka + módulo 10) |
| Un monolito con 200 mensajes al día | tabla en la BD + polling |

---

## 3.10 Las ventajas de Kafka, resumidas sin marketing

Si tienes que defender la elección en un comité, estos son los argumentos que resisten:

1. **Multi-consumidor sin coste marginal.** Un flujo, N equipos, cero coordinación entre
   ellos. Ninguna cola tradicional hace esto sin multiplicar infraestructura.
2. **El tiempo es una dimensión consultable.** Retención + replay convierten los errores
   de consumidor en incidentes recuperables en lugar de pérdida de datos.
3. **Throughput y orden a la vez.** El particionado por clave es el compromiso correcto
   para dominios de negocio reales.
4. **Durabilidad configurable y demostrable.** `acks=all` + `min.insync.replicas` es una
   garantía que puedes auditar.
5. **Ecosistema de datos, no solo de mensajería.** Connect + Streams + Schema Registry lo
   convierten en plataforma. Ninguna alternativa tiene un ecosistema comparable.
6. **Portabilidad.** Autogestionado, MSK, Confluent Cloud, Aiven, Redpanda: el mismo
   protocolo. Poco riesgo de vendor lock-in.

Y las desventajas que debes reconocer en el mismo comité:

1. Curva de aprendizaje real, tanto en desarrollo como en operación.
2. Sin prioridades, sin delay nativo, sin enrutamiento por contenido.
3. Paralelismo limitado por el número de particiones.
4. Un mensaje envenenado bloquea su partición si no lo gestionas explícitamente.
5. Exige observabilidad desde el día uno.

---

## Puntos clave del módulo

1. La división real no es "Kafka vs los demás", es **broker inteligente vs log**. Determina
   todo lo demás.
2. RabbitMQ y Kafka resuelven problemas distintos y conviven bien. Presentarlos como
   excluyentes es un error.
3. La ventaja decisiva de Kafka es el **multi-consumidor independiente con retención**, no
   la velocidad.
4. Su debilidad decisiva es la **falta de aislamiento por mensaje**: una partición se
   bloquea con un mensaje envenenado.
5. Si estás en AWS con poco volumen y quieres cero operación, SQS/Kinesis probablemente sea
   la respuesta correcta. Está bien.

---

[← 02 Qué es Kafka](02-que-es-kafka.md) · [Índice](README.md) · [Siguiente: Conceptos fundamentales →](04-conceptos-fundamentales.md)
