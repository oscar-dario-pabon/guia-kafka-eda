# 02 — Qué es Apache Kafka y por qué es tan poderoso

[← 01 EDA](01-arquitectura-orientada-a-eventos.md) · [Índice](README.md) · [Siguiente: Kafka vs alternativas →](03-kafka-vs-alternativas.md)

---

## 2.1 La definición corta, y por qué engaña

> Apache Kafka es una plataforma distribuida de streaming de eventos.

Esa frase está en la home del proyecto y no le sirve a nadie. La definición útil es otra:

> **Kafka es un log distribuido, replicado, particionado y persistente, al que muchos
> productores anexan registros y del que muchos consumidores leen de forma independiente,
> cada uno a su propio ritmo y con su propia posición.**

Todo lo demás — el ecosistema, Connect, Streams, las 30.000 opciones de configuración —
son consecuencias de esa idea. Si entiendes el log, entiendes Kafka.

## 2.2 El log: la abstracción central

Un log es la estructura de datos más simple que existe: una secuencia de registros,
ordenada por tiempo, solo-anexar (*append-only*), inmutable.

```
partición 0:
  offset:   0     1     2     3     4     5     6     7     8
          ┌─────┬─────┬─────┬─────┬─────┬─────┬─────┬─────┬─────┐
          │ e0  │ e1  │ e2  │ e3  │ e4  │ e5  │ e6  │ e7  │ e8  │ ← nuevos van aquí
          └─────┴─────┴─────┴─────┴─────┴─────┴─────┴─────┴─────┘
                        ▲                 ▲           ▲
                 grupo-analytics   grupo-billing  grupo-email
                    (offset 2)       (offset 5)     (offset 7)
```

Tres cosas que cambian tu forma de pensar sobre mensajería:

**1. Leer no consume.** En RabbitMQ o SQS, cuando un consumidor procesa un mensaje, ese
mensaje desaparece de la cola. En Kafka el registro sigue ahí. Lo que se mueve es un
**puntero** (el offset) que cada grupo de consumidores mantiene por separado. Tres grupos
leen el mismo dato tres veces sin copiarlo tres veces.

**2. El estado del consumo vive en el consumidor, no en el broker.** El broker no sabe ni
le importa si alguien ha leído. Solo guarda datos y sirve rangos de bytes. Por eso Kafka
escala a cientos de miles de mensajes por segundo con hardware modesto: el broker hace muy
poco trabajo por mensaje.

**3. El pasado sigue disponible.** Un consumidor nuevo desplegado hoy puede leer eventos de
hace siete días. Un consumidor con un bug puede rebobinar y reprocesar. Esto es
sencillamente imposible en una cola tradicional, y es la propiedad que más cambia lo que
puedes construir.

### Por qué el log es rápido

La escritura es siempre al final del fichero: **escritura secuencial en disco**. Un disco
mecánico hace ~100 MB/s en escritura secuencial y ~1 MB/s en aleatoria; en SSD la
diferencia es menor pero sigue siendo de un orden de magnitud. Kafka nunca hace escritura
aleatoria en el camino crítico.

La lectura usa **`sendfile()`** (zero-copy): los bytes van del page cache del sistema
operativo al socket de red sin pasar por el espacio de usuario de la JVM. No hay
serialización, no hay copias, no hay presión sobre el GC. Los datos calientes ni siquiera
tocan el disco: viven en el page cache del SO, que Kafka delega deliberadamente en lugar
de gestionar su propia caché.

Además, el **formato del registro es idéntico** en el productor, en el disco del broker y
en la red hacia el consumidor. Kafka nunca deserializa el payload: para él es un array de
bytes opaco. Los batches comprimidos se escriben y se sirven comprimidos, sin
recompresión.

Estas tres decisiones — append secuencial, zero-copy, formato pasante — son el 90% de por
qué Kafka es tan rápido. No hay magia; hay ausencia de trabajo.

---

## 2.3 Anatomía de un clúster

```
┌───────────────────────────────────────────────────────────────────┐
│  Clúster Kafka (KRaft — sin ZooKeeper desde 4.0)                  │
│                                                                   │
│   ┌──────────────┐   ┌──────────────┐   ┌──────────────┐          │
│   │  Broker 1    │   │  Broker 2    │   │  Broker 3    │          │
│   │              │   │              │   │              │          │
│   │ orders-p0 L  │   │ orders-p0 F  │   │ orders-p0 F  │          │
│   │ orders-p1 F  │   │ orders-p1 L  │   │ orders-p1 F  │          │
│   │ orders-p2 F  │   │ orders-p2 F  │   │ orders-p2 L  │          │
│   └──────────────┘   └──────────────┘   └──────────────┘          │
│      L = leader (lee y escribe)   F = follower (replica)          │
│                                                                   │
│   Controllers KRaft (quórum Raft): metadatos del clúster          │
└───────────────────────────────────────────────────────────────────┘
        ▲                                          │
        │ produce                                  │ consume
   ┌────┴─────┐                            ┌───────▼────────┐
   │ Producer │                            │ Consumer Group │
   └──────────┘                            └────────────────┘
```

Un topic se divide en **particiones**. Cada partición tiene un **leader** (atiende todas
las lecturas y escrituras) y N-1 **followers** que replican. Si el leader cae, un follower
sincronizado toma el relevo automáticamente. Las particiones de un topic se reparten entre
brokers: así el throughput escala horizontalmente.

El ciclo de vida de **una sola partición**, que es donde está toda la mecánica:

```mermaid
flowchart LR
    P["Producer"] -- "escribe · acks=all" --> L["orders-p0 · LEADER<br/>Broker 1"]
    L -- replica --> F1["orders-p0 · follower<br/>Broker 2"]
    L -- replica --> F2["orders-p0 · follower<br/>Broker 3"]
    L -- "sirve todas las lecturas" --> CG["Consumer Group"]
    F1 -. "failover: si el leader cae,<br/>una ISR toma el relevo" .-> L
```


**KRaft** (Kafka Raft) sustituyó a ZooKeeper. Desde Kafka 4.0 ZooKeeper ya no existe. Los
metadatos del clúster viven en un topic interno replicado por Raft, gestionado por nodos
*controller*. Ventajas prácticas: un sistema menos que operar, arranque y failover
mucho más rápidos, y soporte para clústeres con millones de particiones.

---

## 2.4 Por qué es tan usado: las siete razones reales

### 1. Es el único que hace bien "muchos consumidores independientes del mismo flujo"

Este es el diferenciador principal y el más subestimado. En Kafka, añadir un consumidor
nuevo a un flujo existente **no cuesta nada**: ni configuración en el productor, ni
almacenamiento extra, ni impacto en los consumidores existentes. Solo un `group.id` nuevo.

En una arquitectura de colas, cada consumidor necesita su propia cola, y alguien tiene que
configurar el binding, y el almacenamiento se multiplica.

Esto convierte a Kafka en el **sistema nervioso central** de la empresa: un sitio donde
todo el mundo publica y del que todo el mundo lee. Es exactamente el papel que ocupa en
LinkedIn, Netflix, Uber o cualquier banco moderno.

### 2. Retención y replay

Configuras `retention.ms=604800000` (7 días) y tienes una semana de historia consultable.
O `retention.ms=-1` y retienes para siempre. O activas **compactación** y Kafka mantiene
indefinidamente el último valor por clave — un *changelog* que es efectivamente una tabla.

Consecuencias prácticas:

- **Bug en un consumidor:** lo arreglas, rebobinas el offset, reprocesas. En una cola, los
  datos ya no existen.
- **Servicio nuevo:** arranca leyendo desde `earliest` y se construye su estado con toda la
  historia. Sin migraciones, sin backfill manual, sin pedirle nada al equipo emisor.
- **Recuperación ante desastre:** el log *es* el backup.

### 3. Throughput por un orden de magnitud

Un clúster modesto de 3 brokers mueve cómodamente cientos de miles de mensajes por segundo
con latencias de un dígito en milisegundos. Los clústeres grandes en producción manejan
billones de mensajes al día. La razón es la de la sección 2.2: por mensaje, el broker hace
casi nada.

### 4. Durabilidad y garantías configurables

`acks=all` + `min.insync.replicas=2` + `replication.factor=3` te da: ninguna pérdida de
datos ante la caída de un broker, confirmada antes de responder al productor. Y si
prefieres velocidad sobre durabilidad para telemetría, `acks=0` y a volar. La decisión es
tuya, por topic y por productor.

### 5. Orden garantizado donde importa

Kafka garantiza orden estricto **dentro de una partición**. Si eliges `orderId` como clave,
todos los eventos de un pedido caen en la misma partición y se procesan en orden. Entre
pedidos distintos no hay orden — y no lo necesitas.

Este compromiso es el hallazgo de diseño de Kafka: el orden global no escala (obliga a un
único hilo), y casi ningún dominio lo necesita. El orden *por entidad* sí escala, y es lo
que el negocio realmente pide.

### 6. Un ecosistema que ya no tiene rival

- **Kafka Connect** — cientos de conectores listos: PostgreSQL (CDC con Debezium),
  MongoDB, S3, Elasticsearch, Snowflake, BigQuery. Integrar una base de datos legacy sin
  escribir código.
- **Kafka Streams** — procesamiento con estado dentro de tu aplicación Java, sin clúster
  de procesamiento aparte (módulo 12).
- **ksqlDB / Flink SQL** — streaming con SQL.
- **Schema Registry** — gobierno de contratos (módulo 13).
- Integración de primera clase en Spring, Quarkus, Micronaut, .NET, Go, Python, Rust.

### 7. Es la apuesta segura

Efecto de red puro: hay más gente que sabe Kafka, más documentación, más respuestas en
Stack Overflow, más consultoras, más conectores y más ofertas gestionadas (Confluent
Cloud, AWS MSK, Aiven, Redpanda como alternativa compatible con su protocolo). Elegir
Kafka rara vez es la decisión que te van a cuestionar.

---

## 2.5 Casos de uso donde brilla

| Caso | Por qué Kafka | Alternativa peor |
|---|---|---|
| Backbone de eventos entre microservicios | multi-consumidor, retención, replay | colas punto a punto que se multiplican |
| Change Data Capture (CDC) | Debezium + compactación = réplica de tablas | ETL nocturno |
| Ingesta de logs y métricas | throughput brutal, batching | escribir directo a Elasticsearch |
| Clickstream / telemetría | volumen alto, tolera duplicados | inserts directos a la BD |
| Alimentar data lake / warehouse | Connect a S3/BigQuery, mismos datos que operación | pipelines batch duplicados |
| Procesamiento en tiempo real | Kafka Streams, agregaciones en ventana | jobs Spark cada hora |
| Event sourcing / auditoría | inmutabilidad y retención infinita | tabla de auditoría que nadie mantiene |
| Sincronización entre sistemas legacy y nuevos | strangler fig pattern | integración punto a punto |

## 2.6 Casos donde Kafka es mala elección

Sé honesto contigo mismo antes de adoptarlo:

**Colas de trabajo con prioridades.** Kafka no tiene prioridades ni scheduling. Si
necesitas "procesa los urgentes primero" o "ejecuta esto dentro de 4 horas", RabbitMQ o
una cola con soporte de delay lo hacen nativamente y en Kafka lo tendrás que emular mal.

**Enrutamiento complejo por contenido.** RabbitMQ tiene exchanges topic/headers con
patrones. En Kafka el enrutamiento es "nombre de topic", punto. Todo lo demás lo filtras
en el consumidor o lo resuelves con Streams.

**Baja escala.** Si mueves 200 mensajes al día entre dos servicios, un clúster Kafka es
una carga operativa desproporcionada. Una tabla con polling o una cola gestionada te
sirve.

**Latencia de sub-milisegundo consistente.** Kafka es rápido pero está diseñado para
throughput, con batching. Para trading de latencia ultrabaja hay herramientas
especializadas (Aeron, Chronicle Queue).

**Mensajes muy grandes.** El límite por defecto es 1 MB, subible pero con coste. Ficheros
grandes: guarda en S3 y publica la referencia (patrón *claim check*).

**Equipos sin capacidad operativa.** Kafka autogestionado exige saber de particiones,
rebalanceo, retención, dimensionado de disco, JVM y monitorización. Si tu equipo no tiene
ese músculo, usa una oferta gestionada o no lo uses.

---

## 2.7 Mitos que conviene desmontar

**"Kafka garantiza exactly-once."** Lo garantiza dentro de Kafka (Kafka→Kafka con
transacciones). En cuanto tu consumidor escribe en PostgreSQL, envía un email o llama a
una API externa, la garantía se acaba. Necesitas idempotencia en el consumidor. Módulo 11.

**"Kafka ordena los mensajes."** Dentro de una partición. Entre particiones no hay ningún
orden. Si no eliges bien la clave, no tienes orden.

**"Kafka no pierde mensajes."** Con la configuración por defecto de algunos clientes, sí
puede. `acks=1` + caída del leader antes de replicar = mensaje perdido. `acks=all` +
`min.insync.replicas=2` es lo que necesitas.

**"Kafka es una base de datos."** Es un log. No tiene consultas, ni índices secundarios, ni
lecturas aleatorias por clave (salvo state stores de Streams, que es otra cosa). Es
excelente almacenando y sirviendo secuencias; malísimo respondiendo "dame el pedido 10045".

**"Más particiones = más rápido."** Hasta un punto. Después: más ficheros abiertos, más
memoria en el productor, rebalanceos más lentos, más metadatos, peor latencia de fin a fin.
Dimensiona con criterio (módulo 14).

**"Kafka reemplaza a mi base de datos / a mi API REST."** No. Kafka es el flujo. Las bases
de datos siguen siendo el estado consultable y las APIs siguen siendo el punto de entrada
síncrono. Los sistemas sanos usan los tres.

---

## Puntos clave del módulo

1. Kafka es un **log distribuido, particionado y persistente**. Todo lo demás se deriva.
2. Leer no consume; el offset lo mantiene el consumidor. Por eso N consumidores
   independientes son gratis y el replay es posible.
3. Su velocidad viene de no hacer trabajo: append secuencial, zero-copy, formato pasante.
4. Su valor real es ser el **sistema nervioso** de la empresa, no ser "una cola rápida".
5. Es mala elección para prioridades, enrutamiento complejo, escala mínima y latencia
   ultrabaja.
6. Exactly-once, orden y durabilidad son **configurables**, no automáticos.

---

[← 01 EDA](01-arquitectura-orientada-a-eventos.md) · [Índice](README.md) · [Siguiente: Kafka vs alternativas →](03-kafka-vs-alternativas.md)
