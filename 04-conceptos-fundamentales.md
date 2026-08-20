# 04 — Conceptos fundamentales de Kafka

[← 03 Comparativa](03-kafka-vs-alternativas.md) · [Índice](README.md) · [Siguiente: Entorno Docker →](05-entorno-docker-compose.md)

---

Este módulo es la referencia que vas a releer. Todo lo que hagamos a partir del 05 asume
estos conceptos.

## 4.1 Record (registro)

La unidad de datos en Kafka. No lo llames "mensaje" si quieres precisión: es un registro
de un log.

```
┌─────────────────────────────────────────────────────┐
│ Key       │ byte[] | null   → decide la partición   │
│ Value     │ byte[] | null   → el payload            │
│ Timestamp │ long            → CreateTime o LogAppendTime │
│ Headers   │ List<Header>    → metadatos clave/valor │
│ ─────────── asignados por el broker ─────────────── │
│ Topic     │ String                                   │
│ Partition │ int                                      │
│ Offset    │ long                                     │
└─────────────────────────────────────────────────────┘
```

Para el broker, `key` y `value` son **arrays de bytes opacos**. Kafka jamás mira dentro.
Toda la interpretación (JSON, Avro, Protobuf) ocurre en los clientes. Esta es la razón de
que Kafka sea agnóstico al formato y de que el gobierno de esquemas (módulo 13) sea
responsabilidad tuya.

**Headers** son el sitio correcto para metadatos técnicos: `traceparent` para tracing,
`__TypeId__` para deserialización polimórfica, `eventType`, `schemaVersion`. Spring Kafka
los usa intensivamente para reintentos y DLT (módulo 10).

**Timestamp** tiene dos modos, configurables por topic con `message.timestamp.type`:
- `CreateTime` (por defecto): lo pone el productor. Es el tiempo del evento.
- `LogAppendTime`: lo pone el broker al escribir. Es el tiempo de ingesta.

La diferencia importa muchísimo en Kafka Streams con ventanas temporales (módulo 12).

---

## 4.2 Topic

Un nombre. Una categoría lógica de eventos. `shop.orders.created.v1`.

Los topics no tienen esquema para Kafka. Sí deberían tenerlo para tu organización.

**Convención de nombres que funciona:**

```
<dominio>.<entidad>.<evento>.v<versión>

shop.orders.created.v1
shop.orders.confirmed.v1
shop.payments.authorized.v1
shop.orders.created.v1.DLT       ← dead letter topic
shop.orders.created.v1-retry-0   ← retry topic no bloqueante
```

Decide una convención el primer día y hazla cumplir. Cambiar nombres de topics con
consumidores en producción es doloroso.

> **⚠️ Producción.** Desactiva `auto.create.topics.enable`. La creación automática produce
> topics con configuración por defecto (a menudo 1 partición, replicación 1) creados por
> un typo. Los topics se crean con IaC (Terraform, Strimzi, `AdminClient`) y se revisan.

---

## 4.3 Partición

**El concepto más importante de Kafka.** Un topic se divide en N particiones; cada
partición es un log independiente, ordenado e inmutable.

```
Topic: shop.orders.created.v1  (3 particiones)

P0: [0][1][2][3][4][5]
P1: [0][1][2]
P2: [0][1][2][3][4][5][6][7]
```

Fíjate: **los offsets son por partición**. El offset 3 existe tres veces y son registros
distintos. Un offset solo tiene sentido junto a `(topic, partición)`.

Las particiones te dan a la vez:

- **Paralelismo:** se reparten entre brokers (throughput) y entre consumidores del mismo
  grupo (procesamiento).
- **Orden:** estricto dentro de cada una.

Y ese es el compromiso central de Kafka: **más paralelismo = menos orden global**.

### Cómo se decide la partición

El productor decide, en este orden:

1. Si especificas partición explícitamente → esa.
2. Si hay `key` → `partition = murmur2(key) % numPartitions`.
3. Si `key` es `null` → *sticky partitioner*: llena un batch en una partición y luego rota.
   Reparte bien la carga sin fragmentar los batches.

**Consecuencia práctica de la regla 2:** todos los eventos con la misma clave van siempre
a la misma partición, y por tanto se procesan **en orden**. Elegir la clave *es* elegir la
unidad de ordenamiento de tu sistema.

```java
// Todos los eventos del pedido ORD-10045 en orden, garantizado.
kafkaTemplate.send("shop.orders.created.v1", "ORD-10045", event);
```

### Elegir la clave: la decisión de diseño

| Clave | Unidad de orden | Riesgo |
|---|---|---|
| `orderId` | por pedido | ninguno si hay muchos pedidos |
| `customerId` | por cliente | un cliente enorme = partición caliente |
| `null` | ninguno | máximo throughput, cero orden |
| `region` | por región | pocas claves distintas → particiones desiertas |

**Regla:** elige la clave con la cardinalidad más baja que aún garantice el orden que el
negocio necesita, y verifica que ninguna clave concentre un porcentaje desproporcionado
del tráfico.

> **🔬 Experimento.** Produce 1000 mensajes con clave `"A"` a un topic de 6 particiones y
> observa en la UI: 5 particiones vacías, una con 1000 registros. Eso es una *hot
> partition*, y es la causa número uno de lag inexplicable en producción.

### Cuántas particiones

**Añadir particiones a un topic existente rompe el mapeo clave→partición.** Los eventos
futuros de `ORD-10045` pueden ir a otra partición, y pierdes el orden respecto a los
antiguos. Esta operación es *casi irreversible* en la práctica.

Dimensiona pensando en 12–24 meses:

```
particiones ≈ max( throughput_objetivo / throughput_por_partición ,
                   paralelismo_de_consumo_deseado )
```

Puntos de partida razonables: 6 o 12 para un topic de dominio de volumen medio; 1 solo si
necesitas orden global absoluto y aceptas el techo de throughput. **Nunca** cientos "por si
acaso": cada partición cuesta ficheros abiertos, memoria en clientes, tiempo de rebalanceo
y latencia de fin a fin.

---

## 4.4 Offset

Un `long` monotónicamente creciente por partición. Identifica la posición de un registro.

Offsets especiales que verás:

- **Log Start Offset** — el primero que aún existe (los anteriores fueron borrados por
  retención).
- **High Watermark (HW)** — el último offset replicado a todas las réplicas sincronizadas.
  **Los consumidores no pueden leer más allá del HW.** Es lo que garantiza que nunca lees
  un dato que podría perderse.
- **Log End Offset (LEO)** — el siguiente offset que se escribirá.

```
        LSO(start)                    HW              LEO
            │                          │               │
            ▼                          ▼               ▼
  ...   [ 1042 ][ 1043 ] ... [ 1098 ][ 1099 ][ 1100 ]
        └──── visible para consumidores ────┘└─ aún no replicado ─┘
```

**El offset comprometido (committed offset)** de un grupo es *el siguiente que se leerá*,
no el último procesado. Si procesaste hasta el 1050, commiteas 1051. Es una fuente
clásica de errores por uno cuando manipulas offsets a mano.

Los offsets de los grupos se guardan en el topic interno `__consumer_offsets`.

---

## 4.5 Réplicas, ISR, leader

`replication.factor = 3` significa: cada partición existe en 3 brokers.

- **Leader** — una réplica atiende *todas* las lecturas y escrituras de esa partición.
- **Followers** — replican del leader continuamente.
- **ISR (In-Sync Replicas)** — el conjunto de réplicas al día con el leader (dentro de
  `replica.lag.time.max.ms`, 30 s por defecto).

Si el leader cae, el controlador elige un nuevo leader **de entre las ISR**. Como las ISR
tienen todos los datos confirmados, no se pierde nada.

### La tríada de la durabilidad

Tres parámetros, y hay que entenderlos juntos:

| Parámetro | Dónde | Efecto |
|---|---|---|
| `acks` | productor | cuántas confirmaciones espera |
| `replication.factor` | topic | cuántas copias existen |
| `min.insync.replicas` | topic/broker | cuántas ISR mínimas para aceptar `acks=all` |

```
acks=0     → dispara y olvida. Puede perder todo. Telemetría no crítica.
acks=1     → el leader confirmó. Si el leader cae antes de replicar: PÉRDIDA.
acks=all   → todas las ISR confirmaron. Sin pérdida (con min.insync.replicas ≥ 2).
```

**La configuración correcta para datos de negocio:**

```
replication.factor = 3
min.insync.replicas = 2
acks = all
```

Por qué exactamente esos números: con RF=3 y minISR=2 puedes perder **un** broker y seguir
aceptando escrituras. Si pierdes dos, el productor recibe
`NotEnoughReplicasException` — el clúster prefiere rechazar escrituras antes que aceptar
datos que podrían perderse. Eso es lo que quieres.

**Anti-patrón frecuente:** `replication.factor=3` con `min.insync.replicas=3`. Parece más
seguro y en realidad es peor: cualquier broker en mantenimiento detiene todas las
escrituras del topic.

> **⚠️ Producción.** `unclean.leader.election.enable=false` (el default desde hace tiempo).
> Ponerlo a `true` permite que una réplica desincronizada sea leader: disponibilidad a
> cambio de pérdida silenciosa de datos. Casi nunca es lo que quieres.

---

## 4.6 Productor: el camino de un registro

```mermaid
flowchart LR
    A["send()"] --> B["Serializer"]
    B --> C["Partitioner"]
    C --> D["RecordAccumulator<br/>un batch por partición, en memoria"]
    D -. "hilo Sender · asíncrono" .-> E["Broker leader<br/>de la partición"]
    E -. "ack según acks" .-> F(["El CompletableFuture se completa"])
```

`KafkaProducer.send()` **no envía nada**: pone el registro en un buffer en memoria y
devuelve un `Future`. Un hilo aparte agrupa registros por partición y los envía en lotes.

Parámetros que gobiernan el comportamiento:

| Parámetro | Default | Qué hace |
|---|---|---|
| `batch.size` | 16384 | tamaño máx. del lote por partición (bytes) |
| `linger.ms` | 0 | cuánto espera para llenar el lote |
| `buffer.memory` | 32 MB | buffer total; al llenarse, `send()` **bloquea** |
| `max.block.ms` | 60000 | cuánto puede bloquear `send()` antes de fallar |
| `compression.type` | none | `lz4`, `zstd`, `snappy`, `gzip` |
| `enable.idempotence` | **true** | evita duplicados por reintento |
| `max.in.flight.requests.per.connection` | 5 | peticiones sin confirmar por conexión |
| `delivery.timeout.ms` | 120000 | tiempo total máximo para entregar |

**`linger.ms=0` no significa "sin batching".** Significa "envía en cuanto el hilo sender
esté libre". Bajo carga el batching ocurre igual. Subirlo a 5–20 ms aumenta mucho el
throughput a cambio de poca latencia; es de los ajustes más rentables.

**`enable.idempotence=true`** es el default desde Kafka 3.0 y merece explicación: sin él,
un reintento por timeout de red puede producir un duplicado (el broker escribió, la
confirmación se perdió, el productor reenvía). Con idempotencia, cada productor tiene un
`producerId` y un número de secuencia por partición; el broker descarta duplicados. Es
gratis y elimina toda una clase de errores. Implica `acks=all`,
`max.in.flight ≤ 5` y `retries > 0`.

> **⚠️ Producción.** `compression.type=lz4` o `zstd` casi siempre gana: menos red, menos
> disco, más throughput. La compresión ocurre por lote, así que `linger.ms > 0` la mejora
> mucho. Los brokers sirven los lotes comprimidos tal cual, sin recomprimir.

---

## 4.7 Consumidor y consumer group

Un **consumer group** es un conjunto de consumidores identificados por el mismo `group.id`
que se reparten las particiones de los topics suscritos.

**La regla que hay que memorizar:**

> Cada partición se asigna **a exactamente un consumidor** dentro de un grupo.
> Un consumidor puede tener varias particiones. Una partición nunca tiene dos consumidores
> del mismo grupo.

```
Topic con 4 particiones

1 consumidor:        C1 → P0 P1 P2 P3
2 consumidores:      C1 → P0 P1     C2 → P2 P3
4 consumidores:      C1→P0  C2→P1  C3→P2  C4→P3    ← paralelismo máximo
6 consumidores:      C1→P0  C2→P1  C3→P2  C4→P3  C5→(nada)  C6→(nada)
```

**El número de particiones es el techo duro del paralelismo de un grupo.** Consumidores de
más quedan ociosos. Esto no es un bug: es lo que preserva el orden por partición.

Grupos distintos son totalmente independientes y reciben todos los registros:

```mermaid
flowchart LR
    T[["shop.orders.v1"]] --> G1["grupo billing<br/>offset 4501"]
    T --> G2["grupo analytics<br/>offset 9820"]
    T --> G3["grupo email<br/>offset 9819"]
```

### Rebalance

Cuando un consumidor entra, sale o muere, el grupo redistribuye particiones. Esto es el
**rebalance**, y es la fuente principal de rarezas operativas.

**Eager (`RangeAssignor`, `RoundRobinAssignor`)** — todos sueltan todas sus particiones,
se recalcula y se reasigna. Durante ese tiempo **nadie consume** (*stop-the-world*).

**Cooperative (`CooperativeStickyAssignor`)** — solo se revocan las particiones que
cambian de dueño. El resto sigue consumiendo. Es el default en clientes modernos y lo que
debes usar.

Parámetros que controlan la detección de fallos:

| Parámetro | Default | Qué significa |
|---|---|---|
| `session.timeout.ms` | 45000 | sin heartbeat en este tiempo → muerto |
| `heartbeat.interval.ms` | 3000 | frecuencia de heartbeat (≈ 1/3 del session timeout) |
| `max.poll.interval.ms` | 300000 | tiempo máximo **entre `poll()`** |
| `max.poll.records` | 500 | registros por `poll()` |

**El error clásico de producción:** procesar 500 registros que tardan 1 segundo cada uno.
Pasan 500 s > `max.poll.interval.ms` (300 s) → el broker asume que el consumidor está
muerto → rebalance → los registros ya procesados no se commitean → se reprocesan → bucle
infinito de rebalanceos.

La solución no es subir el timeout a lo bruto, sino **bajar `max.poll.records`** a algo que
puedas procesar cómodamente dentro del intervalo.

> **Nota sobre KIP-848 (nuevo protocolo de consumer group).** Kafka 4.x incorpora un
> protocolo de rebalanceo rediseñado, dirigido por el broker, que elimina el
> stop-the-world y reduce drásticamente el tiempo de rebalanceo. El asignador vive en el
> coordinador en lugar de en el líder del grupo. Si tu clúster y tus clientes lo soportan,
> merece la pena habilitarlo; conceptualmente todo lo anterior sigue aplicando.

### `auto.offset.reset`

Qué hacer cuando un grupo no tiene offset comprometido (grupo nuevo) o el offset guardado
ya no existe (fue borrado por retención):

- `latest` (default) — empieza por lo nuevo. **Un grupo nuevo no verá nada del histórico.**
- `earliest` — desde el principio del log.
- `none` — lanza excepción.

Sorpresa habitual: despliegas un consumidor nuevo, no llega nada, y es porque `latest` está
esperando eventos futuros. En desarrollo casi siempre quieres `earliest`.

---

## 4.8 Retención y compactación

Kafka borra datos por política, no por consumo.

### `cleanup.policy=delete` (por defecto)

Borra segmentos enteros cuando se cumple una condición:

- `retention.ms` — edad (default 7 días).
- `retention.bytes` — tamaño por partición (default −1, sin límite).

La unidad de borrado es el **segmento** (`segment.bytes`, 1 GB por defecto), no el
registro. Un segmento activo nunca se borra: por eso un topic de bajo volumen puede
retener más de lo configurado.

### `cleanup.policy=compact`

Kafka conserva **el último valor de cada clave**, para siempre. Los valores anteriores de
una clave se eliminan en compactaciones de fondo.

```
Antes:  (k1,v1) (k2,v1) (k1,v2) (k3,v1) (k1,v3) (k2,v2)
Después: (k3,v1) (k1,v3) (k2,v2)
```

Esto convierte un topic en una **tabla**: el estado actual de cada entidad. Es la base de:

- Los changelogs de los state stores de Kafka Streams.
- `__consumer_offsets`.
- El patrón de "materializar una entidad" en un consumidor nuevo leyendo desde `earliest`.

Un registro con `value = null` es un **tombstone**: marca la clave como borrada y, tras
`delete.retention.ms`, desaparece del todo.

Requisito no negociable: **en un topic compactado, la clave nunca puede ser null.**

También existe `cleanup.policy=compact,delete`: compacta y además borra por edad. Útil para
changelogs con ventana temporal.

---

## 4.9 KRaft: la arquitectura actual

Hasta Kafka 3.x, los metadatos vivían en ZooKeeper. Desde **Kafka 4.0, ZooKeeper ha sido
eliminado por completo**.

En KRaft, un subconjunto de nodos actúa como **controllers**, formando un quórum Raft. El
estado del clúster (topics, particiones, ISR, ACLs, configuraciones) es un log replicado en
el topic interno `__cluster_metadata`.

Lo que ganas: un sistema menos que operar, arranque y failover de controlador en
milisegundos en lugar de segundos o minutos, propagación de metadatos por delta en lugar
de por snapshot completo, y soporte para millones de particiones.

**Modos de despliegue:**

- `process.roles=broker,controller` — *combined mode*. Un solo proceso hace ambos papeles.
  Perfecto para desarrollo. Desaconsejado en producción.
- `process.roles=broker` / `process.roles=controller` — separados. Lo correcto en
  producción: 3 controllers dedicados (pequeños) + N brokers.

---

## 4.10 Glosario rápido

| Término | Definición en una línea |
|---|---|
| **Record** | unidad de datos: key, value, timestamp, headers |
| **Topic** | categoría lógica con nombre |
| **Partition** | log ordenado e inmutable; unidad de paralelismo y de orden |
| **Offset** | posición de un registro dentro de una partición |
| **Broker** | nodo del clúster que almacena particiones |
| **Controller** | nodo KRaft que gestiona metadatos |
| **Leader** | réplica que atiende lecturas y escrituras de una partición |
| **Follower** | réplica que copia del leader |
| **ISR** | réplicas sincronizadas con el leader |
| **High Watermark** | último offset replicado; límite de lectura del consumidor |
| **Consumer group** | consumidores que se reparten particiones |
| **Rebalance** | redistribución de particiones dentro de un grupo |
| **Lag** | LEO − offset comprometido: cuánto va por detrás un grupo |
| **Tombstone** | registro con valor null en un topic compactado |
| **DLT / DLQ** | topic destino de registros que no se pudieron procesar |
| **Log compaction** | política que retiene el último valor por clave |
| **KRaft** | modo de consenso propio de Kafka; reemplazó a ZooKeeper |

---

## Puntos clave del módulo

1. **La partición es el concepto central.** Da paralelismo y orden, y elegir la clave es
   elegir la unidad de ordenamiento del sistema.
2. El número de particiones es el **techo duro** del paralelismo de un grupo, y es
   dolorosísimo de cambiar después.
3. Durabilidad = `acks=all` + `RF=3` + `min.insync.replicas=2`. Los tres, juntos.
4. `max.poll.interval.ms` con `max.poll.records` demasiado alto es la causa clásica de
   bucles de rebalanceo.
5. Compactación convierte un topic en una tabla. Es la base de Streams y de materializar
   estado.
6. Los grupos de consumidores son independientes: N equipos leen el mismo flujo sin
   coordinarse.

---

[← 03 Comparativa](03-kafka-vs-alternativas.md) · [Índice](README.md) · [Siguiente: Entorno Docker →](05-entorno-docker-compose.md)
