# 09 — Particiones, grupos de consumidores y offsets a fondo

[← 08 Serialización](08-serializacion-y-contratos.md) · [Índice](README.md) · [Siguiente: Reintentos y DLT →](10-resiliencia-reintentos-dlt.md)

---

Este módulo es el que separa a quien "usa Kafka" de quien lo entiende. Casi todos los
incidentes de producción se explican con lo que hay aquí.

---

## 9.1 Elegir la clave: la decisión que no puedes deshacer

La clave determina la partición, la partición determina el orden y el orden determina la
corrección de tu sistema.

```java
partition = Utils.toPositive(Utils.murmur2(keyBytes)) % numPartitions;
```

Dos consecuencias que hay que tener siempre presentes:

1. **Misma clave ⇒ misma partición ⇒ orden garantizado.**
2. **El resultado depende de `numPartitions`.** Si añades particiones, el mapeo cambia
   para los mensajes futuros. Los eventos de `ORD-001` pueden pasar a otra partición y
   procesarse fuera de orden respecto a los anteriores.

### Cómo elegirla

| Necesidad de negocio | Clave |
|---|---|
| Los eventos de un pedido en orden | `orderId` |
| Todos los eventos de un cliente en orden (incluidos varios pedidos) | `customerId` |
| Orden global absoluto | constante (⇒ 1 partición efectiva) |
| Sin orden, máximo throughput | `null` |
| Orden por cuenta bancaria | `accountId` |
| Orden por conversación | `conversationId` |

Las claves compuestas funcionan y a veces son la respuesta correcta:

```java
String key = tenantId + ":" + orderId;   // orden por pedido, aislamiento por tenant
```

### El problema de la partición caliente

```
customerId como clave, y un cliente B2B genera el 60% del tráfico:

P0: ████████████████████████████████  ← ese cliente. lag creciendo.
P1: ███
P2: ██
```

El throughput agregado del topic es irrelevante: **ese cliente marca el ritmo de toda su
partición**, y ningún escalado horizontal lo arregla, porque una partición la consume un
solo hilo.

Detección:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group order-processing-group
```

Si el `LAG` está concentrado en una o dos particiones, tienes una clave mal elegida.

Mitigaciones:

- **Clave más granular** (`orderId` en lugar de `customerId`), si el orden lo permite.
- **Salting** de las claves calientes: `customerId + ":" + (hash % 4)` → reparte en 4
  particiones. Pierdes el orden estricto de ese cliente. Solo si puedes permitírtelo.
- **Topic dedicado** para los tenants grandes, con su propio consumidor y su propio
  escalado.

### Particionador personalizado

Cuando la lógica no cabe en la clave:

```java
package com.acme.shop.producer.messaging;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.utils.Utils;

import java.util.Map;

/**
 * Reserva la partición 0 para clientes VIP: garantiza que su lag nunca se ve
 * afectado por el volumen del resto.
 */
public class VipAwarePartitioner implements Partitioner {

    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes, Cluster cluster) {

        int numPartitions = cluster.partitionCountForTopic(topic);

        if (key instanceof String k && k.startsWith("VIP-")) {
            return 0;
        }
        if (keyBytes == null) {
            return Utils.toPositive(Utils.murmur2(
                    String.valueOf(System.nanoTime()).getBytes())) % (numPartitions - 1) + 1;
        }
        // El resto se reparte entre las particiones 1..n-1
        return Utils.toPositive(Utils.murmur2(keyBytes)) % (numPartitions - 1) + 1;
    }

    @Override public void close() { }
    @Override public void configure(Map<String, ?> configs) { }
}
```

```yaml
spring.kafka.producer.properties.partitioner.class: com.acme.shop.producer.messaging.VipAwarePartitioner
```

> **⚠️ Producción.** Un particionador propio es código crítico y difícil de cambiar: en
> cuanto lo despliegas, el mapeo clave→partición pasa a ser parte de tu contrato. Agota
> antes las opciones de diseño de clave.

---

## 9.2 Rebalanceo: cuándo, cómo y por qué duele

Se dispara cuando:

- Un consumidor se une al grupo (despliegue, escalado).
- Un consumidor sale limpiamente (`close()`).
- Un consumidor deja de enviar heartbeats (`session.timeout.ms`).
- Un consumidor no llama a `poll()` a tiempo (`max.poll.interval.ms`).
- Cambia el número de particiones del topic.
- Se crea un topic que encaja con un patrón suscrito.

### Eager vs cooperative

**Eager** (`RangeAssignor`, `RoundRobinAssignor`):

```
1. Todos los consumidores revocan TODAS sus particiones
2. Nadie consume  ← stop-the-world
3. El líder del grupo calcula la asignación
4. Todos reciben su asignación nueva
5. Se reanuda el consumo
```

Con 50 consumidores y muchas particiones, el paso 2 puede durar decenas de segundos. Y un
despliegue rolling de 10 pods provoca **10 rebalanceos consecutivos**.

**Cooperative** (`CooperativeStickyAssignor`):

```
1. Se calcula la asignación nueva
2. Solo se revocan las particiones que cambian de dueño
3. El resto sigue consumiendo sin interrupción
4. Segunda ronda para asignar las revocadas
```

Úsalo siempre:

```yaml
spring.kafka.consumer.properties.partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
```

> **Migrar de eager a cooperative** requiere dos despliegues: primero
> `RoundRobinAssignor,CooperativeStickyAssignor` (lista), y después solo
> `CooperativeStickyAssignor`. Cambiar de golpe puede dejar el grupo sin asignador común.

### Static membership: evitar rebalanceos en despliegues

Si le das a cada consumidor un `group.instance.id` estable, el broker **no dispara
rebalanceo** cuando desaparece, siempre que vuelva dentro de `session.timeout.ms`.

```yaml
spring:
  kafka:
    consumer:
      properties:
        group.instance.id: ${HOSTNAME:order-consumer-1}
        session.timeout.ms: 120000     # margen para que el pod reinicie
```

En Kubernetes con un `StatefulSet`, `HOSTNAME` es estable (`order-consumer-0`,
`order-consumer-1`…). Un reinicio de pod deja de causar rebalanceo: el consumidor recupera
exactamente sus particiones.

**Coste:** si un pod muere de verdad, sus particiones quedan sin consumir hasta que expire
el `session.timeout.ms`. Es un compromiso entre estabilidad y tiempo de recuperación.

> **KIP-848.** El protocolo de consumer group rediseñado de Kafka 4.x mueve el cálculo de
> la asignación al coordinador del broker y elimina la barrera de sincronización global.
> Reduce drásticamente el impacto de los rebalanceos. Si tu clúster y tus clientes lo
> soportan, es la mejora más rentable disponible en este terreno.

### Escuchar eventos de rebalanceo

```java
package com.acme.shop.consumer.config;

import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;

import java.util.Collection;

public class LoggingRebalanceListener implements ConsumerAwareRebalanceListener {

    private static final Logger log = LoggerFactory.getLogger(LoggingRebalanceListener.class);

    @Override
    public void onPartitionsRevokedBeforeCommit(
            org.apache.kafka.clients.consumer.Consumer<?, ?> consumer,
            Collection<TopicPartition> partitions) {
        log.warn("Revocando particiones (antes del commit): {}", partitions);
        // Aquí: hacer flush de buffers, cerrar transacciones abiertas
    }

    @Override
    public void onPartitionsAssigned(
            org.apache.kafka.clients.consumer.Consumer<?, ?> consumer,
            Collection<TopicPartition> partitions) {
        log.info("Particiones asignadas: {}", partitions);
        partitions.forEach(tp ->
                log.info("  {} → posición {}", tp, consumer.position(tp)));
    }

    @Override
    public void onPartitionsLost(
            org.apache.kafka.clients.consumer.Consumer<?, ?> consumer,
            Collection<TopicPartition> partitions) {
        // Se perdieron sin revocación limpia: el trabajo en vuelo puede duplicarse
        log.error("Particiones PERDIDAS: {}", partitions);
    }
}
```

Registro en la factory:

```java
factory.getContainerProperties().setConsumerRebalanceListener(new LoggingRebalanceListener());
```

---

## 9.3 Offsets: control manual

### Dónde se guardan

En el topic interno `__consumer_offsets`, con 50 particiones por defecto y compactado. La
clave es `(group, topic, partition)` y el valor el offset comprometido. Como está
compactado, retiene el último valor por clave indefinidamente.

Puedes verlo (raramente necesario, pero educativo):

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic __consumer_offsets --from-beginning \
  --formatter "org.apache.kafka.tools.consumer.OffsetsMessageFormatter" \
  --max-messages 10
```

### `seek`: mover la posición desde código

```java
package com.acme.shop.consumer.listener;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.AbstractConsumerSeekAware;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.stream.Collectors;

@Component
public class SeekableListener extends AbstractConsumerSeekAware {

    private static final Logger log = LoggerFactory.getLogger(SeekableListener.class);

    @KafkaListener(id = "seekable-listener",
                   topics = "${app.topics.orders-created}",
                   groupId = "order-replay-group",
                   autoStartup = "false")
    public void onMessage(String payload) {
        log.info("[replay] {}", payload);
    }

    /** Rebobina TODAS las particiones asignadas a una marca temporal. */
    public void rewindTo(Instant timestamp) {
        Map<TopicPartition, Long> targets = getSeekCallbacks().keySet().stream()
                .collect(Collectors.toMap(tp -> tp, tp -> timestamp.toEpochMilli()));
        targets.forEach((tp, ts) -> getSeekCallbackFor(tp).seekToTimestamp(tp.topic(), tp.partition(), ts));
        log.warn("Rebobinado a {}", timestamp);
    }

    public void rewindToBeginning() {
        getSeekCallbacks().forEach((tp, cb) -> cb.seekToBeginning(tp.topic(), tp.partition()));
    }

    /** Retrocede N registros en cada partición asignada. */
    public void rewindRelative(long records) {
        getSeekCallbacks().forEach((tp, cb) -> cb.seekRelative(tp.topic(), tp.partition(), -records, true));
    }

    @Override
    public void onPartitionsAssigned(Map<org.apache.kafka.common.TopicPartition, Long> assignments,
                                     ConsumerSeekCallback callback) {
        super.onPartitionsAssigned(assignments, callback);
        log.info("Listener de replay: asignadas {}", assignments.keySet());
    }
}
```

Expuesto por REST, esto es una herramienta operativa de primer nivel: reprocesar la última
hora tras arreglar un bug, sin tocar la CLI ni parar el servicio principal.

### Asignación manual de particiones (sin grupo)

Cuando quieres leer particiones concretas sin participar en un grupo — herramientas de
diagnóstico, reprocesamiento dirigido:

```java
@KafkaListener(
    id = "partition-0-only",
    topicPartitions = @TopicPartition(
        topic = "shop.orders.created.v1",
        partitionOffsets = @PartitionOffset(partition = "0", initialOffset = "0")
    ),
    autoStartup = "false")
public void readPartitionZero(ConsumerRecord<String, Object> record) {
    log.info("p0@{} → {}", record.offset(), record.value());
}
```

Sin grupo no hay rebalanceo, no hay commits automáticos y no interfieres con los grupos en
producción.

---

## 9.4 Lag: la métrica que lo dice todo

```
lag(partición) = log_end_offset − committed_offset
lag(grupo)     = Σ lag(particiones)
```

El lag responde a la única pregunta que importa en operación: **¿mi consumidor va al día?**

Lo que su forma te dice:

| Patrón | Diagnóstico |
|---|---|
| Lag ≈ 0, estable | sano |
| Lag crece linealmente | el consumo es más lento que la producción — escala o optimiza |
| Lag en dientes de sierra | procesamiento por ráfagas — normal en lotes |
| Lag concentrado en 1 partición | **clave mal elegida** (partición caliente) |
| Lag alto tras un despliegue que baja solo | normal: se está poniendo al día |
| Lag constante y no baja | consumidor atascado o en bucle de rebalanceo |
| Lag que sube y baja en escalón | reintentos bloqueantes (módulo 10) |

Consultarlo desde código:

```java
package com.acme.shop.consumer.service;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;

@Service
public class ConsumerLagService {

    private final KafkaAdmin kafkaAdmin;

    public ConsumerLagService(KafkaAdmin kafkaAdmin) {
        this.kafkaAdmin = kafkaAdmin;
    }

    public Map<String, Long> lagByPartition(String groupId) throws Exception {
        try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {

            Map<TopicPartition, OffsetAndMetadata> committed =
                    admin.listConsumerGroupOffsets(groupId)
                         .partitionsToOffsetAndMetadata().get();

            Map<TopicPartition, OffsetSpec> latestSpecs = new HashMap<>();
            committed.keySet().forEach(tp -> latestSpecs.put(tp, OffsetSpec.latest()));

            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latest =
                    admin.listOffsets(latestSpecs).all().get();

            Map<String, Long> result = new HashMap<>();
            committed.forEach((tp, meta) -> {
                long end = latest.get(tp).offset();
                result.put(tp.topic() + "-" + tp.partition(), end - meta.offset());
            });
            return result;
        }
    }
}
```

> **⚠️ Producción.** No calcules el lag desde cada instancia consultando el `AdminClient`
> continuamente: es caro. Usa un exportador dedicado (Kafka Lag Exporter, Burrow, o el
> exportador nativo de tu proveedor gestionado) y alerta sobre él en Prometheus. Ver
> módulo 14.

---

## 9.5 Estrategias de escalado

### Escalar consumidores

```
Situación: 6 particiones, 2 instancias, cada una concurrency=1 → 2 hilos, 3 particiones cada uno
Objetivo:  procesar el doble
Acción:    subir a 4 instancias → 4 hilos
Techo:     6 instancias. La séptima no hace nada.
```

### Cuando ya estás en el techo de particiones

1. **Optimizar el procesamiento** — lo primero siempre. Batching hacia la base de datos,
   caché, eliminar llamadas HTTP síncronas del camino crítico.
2. **Añadir particiones** — funciona, pero rompe el mapeo clave→partición. Si tu
   procesamiento no depende del orden, es aceptable.
3. **Topic nuevo con más particiones + migración** — la opción limpia cuando el orden
   importa: publicar en ambos, migrar consumidores, retirar el viejo.
4. **Repartir por dominio** — dividir un topic sobrecargado en varios más específicos suele
   ser mejor diseño que engordar el original.

### Dimensionar particiones desde el principio

```
throughput_objetivo   = 10.000 msg/s
capacidad_por_hilo    =    500 msg/s   (mídelo, no lo estimes)
particiones_mínimas   = 10.000 / 500 = 20
+ margen de crecimiento (×1.5)        = 30
```

Y comprueba las cotas superiores: cada partición cuesta memoria en el productor
(`batch.size` por partición), ficheros abiertos en el broker, tiempo de rebalanceo y
latencia de fin a fin. Miles de particiones en un topic es casi siempre un error de
diseño.

---

## 9.6 Casos límite que conviene conocer

### Menos consumidores que particiones

Perfectamente normal. Un consumidor procesa varias particiones, en el mismo hilo, en orden
por partición pero intercalando entre ellas.

### Un consumidor muere a mitad de un registro

El offset no se commiteó. Tras el rebalanceo, otro consumidor lo reprocesa. **At-least-once
en acción.** Si el procesamiento no es idempotente, tienes un efecto duplicado (módulo 11).

### `CommitFailedException`

```
CommitFailedException: Commit cannot be completed since the group has already
rebalanced and assigned the partitions to another member.
```

Significa: tardaste demasiado y te expulsaron del grupo; otro ya tiene esas particiones y
tu commit se rechaza. Causa casi siempre: `max.poll.records` demasiado alto para lo que
tarda tu procesamiento. Solución: bajar `max.poll.records`, no subir el timeout.

### Zombie consumer

Un consumidor expulsado que sigue procesando registros del último `poll()` mientras otro ya
los está procesando también. Se solapan. Es otra razón por la que la idempotencia no es
opcional.

### Añadir particiones con consumidores activos

Los consumidores detectan el cambio de metadatos y rebalancean. Los mensajes futuros de una
clave dada pueden ir a una partición distinta de la de sus mensajes pasados: durante un
tiempo, **eventos de la misma entidad se procesan en paralelo en dos particiones**, sin
orden entre ellos.

---

## 9.7 Laboratorio guiado

Con el clúster de 3 brokers (`docker-compose.cluster.yml`):

```bash
kt --create --topic lab.scaling --partitions 6 --replication-factor 3 --config min.insync.replicas=2
```

**Ejercicio 1 — Ver la asignación cambiar.**
Arranca 1, 2, 3, 6 y 7 instancias del consumidor apuntando a `lab.scaling` y observa en los
logs `partitions assigned`. Confirma con la CLI que con 7 hay un consumidor sin particiones.

**Ejercicio 2 — Fabricar una partición caliente.**
Produce 10.000 mensajes con clave `"HOT"` y 100 con claves aleatorias. Mira el lag por
partición: una concentra todo. Ahora reparte con `"HOT-" + (i % 6)` y compara.

**Ejercicio 3 — Rebalanceo eager vs cooperative.**
Con 4 instancias en marcha, mata una. Mide cuánto tarda el grupo en volver a consumir con
`RangeAssignor` y con `CooperativeStickyAssignor`. La diferencia se ve a simple vista en
los logs.

**Ejercicio 4 — Static membership.**
Configura `group.instance.id` y reinicia una instancia. Comprueba en los logs de las otras
que **no hay rebalanceo**.

**Ejercicio 5 — Replay dirigido.**
Para el grupo, retrocede una hora y reprocesa:

```bash
kcg --group order-processing-group --topic shop.orders.created.v1 \
    --reset-offsets --by-duration PT1H --execute
```

---

## Puntos clave del módulo

1. La clave del registro es la decisión de diseño más importante y la más difícil de
   revertir.
2. La partición caliente no se arregla escalando. Se arregla cambiando la clave.
3. `CooperativeStickyAssignor` siempre; `group.instance.id` si despliegas a menudo.
4. El lag es *la* métrica. Su **forma** te dice qué está mal, no solo su valor.
5. `CommitFailedException` = `max.poll.records` demasiado alto. Bájalo.
6. Añadir particiones rompe el orden por clave. Dimensiona bien desde el principio.
7. `seek` convierte el reprocesamiento en una operación rutinaria en lugar de un drama.

---

[← 08 Serialización](08-serializacion-y-contratos.md) · [Índice](README.md) · [Siguiente: Reintentos y DLT →](10-resiliencia-reintentos-dlt.md)
