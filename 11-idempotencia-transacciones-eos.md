# 11 — Idempotencia, transacciones y exactly-once

[← 10 Reintentos y DLT](10-resiliencia-reintentos-dlt.md) · [Índice](README.md) · [Siguiente: Kafka Streams →](12-kafka-streams.md)

---

## 11.1 Las tres semánticas de entrega

| Semántica | Garantía | Coste | Cuándo |
|---|---|---|---|
| **At-most-once** | 0 o 1 vez. Puede perder. | mínimo | telemetría, métricas no críticas |
| **At-least-once** | 1 o más veces. Puede duplicar. | bajo | **el default y lo correcto casi siempre** |
| **Exactly-once** | exactamente 1 vez | alto | agregaciones financieras, contadores |

Cómo se obtiene cada una:

```
at-most-once:   commitear offset ANTES de procesar
at-least-once:  commitear offset DESPUÉS de procesar   ← lo que hace Spring Kafka
exactly-once:   transacciones (Kafka→Kafka) o idempotencia (todo lo demás)
```

**La conclusión práctica de todo este módulo, dicha ya:** en la inmensa mayoría de los
sistemas la respuesta correcta es **at-least-once + consumidor idempotente**. Es más
simple, más rápido y más robusto que las transacciones, y funciona también cuando escribes
en sistemas que no son Kafka.

---

## 11.2 El productor idempotente

```yaml
spring.kafka.producer.properties.enable.idempotence: true   # default desde Kafka 3.0
```

### Qué problema resuelve exactamente

```mermaid
sequenceDiagram
    autonumber
    participant P as Productor
    participant B as Broker

    P->>B: send(record) con seq=42
    B->>B: escribe el registro
    B--xP: el ack se pierde en la red
    Note over P: timeout · el productor reintenta
    P->>B: send(record) con seq=42 otra vez

    alt enable.idempotence = false
        B->>B: escribe OTRA VEZ — DUPLICADO
    else enable.idempotence = true
        B->>B: seq 42 ya vista para este producerId — descarta
        B-->>P: ack, sin duplicado
    end
```

### Cómo lo resuelve

Cada productor recibe del broker un **`producerId` (PID)** único y mantiene un **número de
secuencia por partición**. El broker guarda el último número de secuencia visto por
`(PID, partición)`:

- Secuencia = esperada → escribe.
- Secuencia ya vista → **descarta silenciosamente** y responde OK.
- Secuencia con hueco → `OutOfOrderSequenceException`.

Coste: prácticamente cero. Implica automáticamente `acks=all`,
`max.in.flight.requests.per.connection ≤ 5` y `retries > 0`.

### Sus límites (importantes)

- **Solo dentro de la sesión del productor.** Si la aplicación se reinicia, el PID cambia y
  se pierde la deduplicación.
- **Solo por partición.**
- **No cubre reenvíos a nivel de aplicación.** Si tu código llama a `send()` dos veces con
  el mismo evento lógico, son dos registros distintos.

Es decir: elimina los duplicados **causados por la capa de red y los reintentos internos**,
no los de tu lógica.

---

## 11.3 Transacciones en Kafka

Permiten escribir en **varias particiones y varios topics de forma atómica**, y además
commitear los offsets del consumidor dentro de la misma transacción.

```
beginTransaction()
   ├── send(topic-A, ...)
   ├── send(topic-B, ...)
   ├── sendOffsetsToTransaction(offsets, groupMetadata)
commitTransaction()      ← todo visible a la vez
   o abortTransaction()  ← nada visible
```

Ese `sendOffsetsToTransaction` es la clave del patrón **consume-transform-produce**: el
avance del offset y la publicación del resultado son *la misma* operación atómica. Es
exactly-once real… **dentro de Kafka**.

### Configuración

```yaml
spring:
  kafka:
    producer:
      # Activa las transacciones. Spring genera <prefix><n> por productor.
      transaction-id-prefix: order-tx-
      properties:
        enable.idempotence: true
        acks: all
    consumer:
      # OBLIGATORIO en el lector: sin esto verías registros de transacciones abortadas
      properties:
        isolation.level: read_committed
      enable-auto-commit: false
```

Con `transaction-id-prefix` presente, Spring Boot registra automáticamente un
`KafkaTransactionManager`.

### Uso declarativo

```java
package com.acme.shop.consumer.service;

import com.acme.shop.consumer.event.OrderCreatedEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class TransactionalOrderProcessor {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public TransactionalOrderProcessor(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Todo o nada: los dos envíos y el commit del offset del registro que
     * disparó este método forman una sola transacción de Kafka.
     */
    @Transactional("kafkaTransactionManager")
    public void handle(OrderCreatedEvent event) {

        kafkaTemplate.send("shop.payments.requested.v1", event.orderId(),
                new PaymentRequested(event.orderId(), event.totalAmount()));

        kafkaTemplate.send("shop.inventory.reserve.v1", event.orderId(),
                new InventoryReserveRequested(event.orderId(), event.items()));

        // Si esto lanza, NINGUNO de los dos envíos se hace visible
        // y el offset no avanza.
        validateBusinessRules(event);
    }

    private void validateBusinessRules(OrderCreatedEvent event) { /* ... */ }

    record PaymentRequested(String orderId, java.math.BigDecimal amount) {}
    record InventoryReserveRequested(String orderId, Object items) {}
}
```

### Uso programático

```java
kafkaTemplate.executeInTransaction(operations -> {
    operations.send("topic-a", key, valueA);
    operations.send("topic-b", key, valueB);
    return null;      // una excepción aquí aborta la transacción
});
```

### El precio de las transacciones

- **Latencia**: cada commit escribe marcadores en `__transaction_state` y en las
  particiones implicadas.
- **Throughput**: transacciones muy pequeñas son costosas; conviene agruparlas.
- **`read_committed` añade latencia**: los consumidores esperan al *last stable offset*.
- **Complejidad operativa**: `transactional.id` estables por instancia,
  `transaction.timeout.ms` bien dimensionado, y `transaction.state.log.min.isr` correcto.
- **Zombie fencing**: si una instancia se cuelga y otra toma su `transactional.id`, la
  primera queda "vallada" (`ProducerFencedException`). Correcto, pero hay que entenderlo
  al leer los logs.

Con Spring Kafka y `transaction-id-prefix`, los `transactional.id` se derivan del
`group.id`, el topic y la partición durante el consumo transaccional, lo que da fencing
correcto tras un rebalanceo. En productores no ligados a consumo, asegúrate de que el
prefijo sea **estable y distinto por instancia** (por ejemplo, con `HOSTNAME`).

---

## 11.4 Por qué exactly-once no es lo que crees

**Exactly-once en Kafka significa: exactly-once *dentro de Kafka*.**

Funciona para: leer de un topic, transformar, escribir en otro topic, commitear el offset.
Eso es todo.

**Deja de funcionar en el instante en que sales de Kafka:**

```java
@Transactional("kafkaTransactionManager")
public void handle(OrderCreatedEvent event) {
    jdbcTemplate.update("INSERT INTO orders ...");   // ⛔ NO participa en la transacción Kafka
    emailService.send(...);                          // ⛔ tampoco
    externalApi.call(...);                           // ⛔ tampoco
    kafkaTemplate.send("output", ...);               // ✅ solo esto
}
```

Si la transacción de Kafka aborta después del `INSERT`, la fila queda en la base de datos y
el evento no se publica. Si el email ya salió, no se puede "des-enviar".

> **`ChainedKafkaTransactionManager` fue deprecado en Spring Kafka 2.7 y eliminado en la
> 3.0.** No fue un capricho: creaba la ilusión de atomicidad entre dos sistemas cuando lo
> único que hacía era anidar dos commits. Entre el commit de la base de datos y el de Kafka
> siempre hay una ventana en la que el proceso puede morir. **No existe transacción
> distribuida real entre Kafka y tu base de datos sin XA, y Kafka no soporta XA.**

Las dos respuestas correctas al problema son las de las secciones siguientes:
**consumidor idempotente** y **patrón Outbox**.

---

## 11.5 El consumidor idempotente

> **Procesar el mismo evento dos veces produce el mismo resultado que procesarlo una.**

Esta es la propiedad que hace que at-least-once sea suficiente. Y a diferencia de las
transacciones, funciona con cualquier sistema de destino.

### Estrategia 1 — Tabla de deduplicación por `eventId`

La más general.

```sql
CREATE TABLE processed_events (
    event_id      VARCHAR(64)  PRIMARY KEY,
    consumer_group VARCHAR(128) NOT NULL,
    event_type    VARCHAR(128) NOT NULL,
    processed_at  TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX idx_processed_events_at ON processed_events (processed_at);
```

```java
package com.acme.shop.consumer.service;

import com.acme.shop.consumer.event.OrderCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class IdempotentOrderProcessor {

    private static final Logger log = LoggerFactory.getLogger(IdempotentOrderProcessor.class);
    private static final String GROUP = "order-processing-group";

    private final JdbcTemplate jdbc;
    private final OrderProcessingService delegate;

    public IdempotentOrderProcessor(JdbcTemplate jdbc, OrderProcessingService delegate) {
        this.jdbc = jdbc;
        this.delegate = delegate;
    }

    /**
     * La clave del patrón: el INSERT de deduplicación y el trabajo de negocio
     * ocurren en la MISMA transacción de base de datos. O se hacen los dos,
     * o ninguno. No hay ventana.
     */
    @Transactional
    public void process(OrderCreatedEvent event, int partition, long offset) {

        try {
            jdbc.update("""
                    INSERT INTO processed_events (event_id, consumer_group, event_type)
                    VALUES (?, ?, ?)
                    """, event.eventId(), GROUP, event.eventType());
        } catch (DuplicateKeyException e) {
            log.info("Evento {} ya procesado por {}; se ignora", event.eventId(), GROUP);
            return;      // idempotencia: salir sin error, el offset avanza
        }

        delegate.process(event, partition, offset);
    }
}
```

Ventajas: general, funciona con cualquier tipo de efecto, y la atomicidad la da la base de
datos (que sí tiene transacciones de verdad).

Limpieza: un job que borra filas más antiguas que la retención del topic. Si el topic
retiene 7 días, guardar 14 días de deduplicación es suficiente y seguro.

Alternativa con Redis (más rápida, menos garantías):

```java
Boolean first = redisTemplate.opsForValue()
        .setIfAbsent("evt:" + GROUP + ":" + event.eventId(), "1", Duration.ofDays(7));
if (Boolean.FALSE.equals(first)) return;
```

⚠️ Con Redis, el `SET` y el trabajo de negocio **no** son atómicos. Si el proceso muere
entre ambos, el evento se pierde. Úsalo solo cuando perder alguno sea aceptable.

### Estrategia 2 — Operaciones naturalmente idempotentes

La mejor de todas: no necesita infraestructura.

```java
// ⛔ NO idempotente
jdbc.update("UPDATE accounts SET balance = balance - ? WHERE id = ?", amount, id);

// ✅ Idempotente: el resultado es el mismo se ejecute 1 o 5 veces
jdbc.update("UPDATE accounts SET balance = ? WHERE id = ?", newBalance, id);

// ✅ UPSERT
jdbc.update("""
        INSERT INTO order_projection (order_id, customer_id, total, updated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT (order_id) DO UPDATE
          SET customer_id = EXCLUDED.customer_id,
              total       = EXCLUDED.total,
              updated_at  = EXCLUDED.updated_at
        """, event.orderId(), event.customerId(), event.totalAmount(), Instant.now());
```

Siempre que puedas modelar el efecto como "establecer el estado" en lugar de "aplicar un
delta", hazlo. Es idempotencia gratis.

### Estrategia 3 — Bloqueo optimista con número de versión

Protege además contra el **reordenamiento** (un evento viejo que llega después de uno
nuevo):

```sql
UPDATE orders
   SET status = ?, version = ?, updated_at = ?
 WHERE order_id = ? AND version < ?
```

Si `version` no es mayor que la almacenada, el `UPDATE` afecta a 0 filas y el evento se
ignora. Correcto y barato.

### Estrategia 4 — Clave de negocio única

```sql
CREATE UNIQUE INDEX uq_payment_order ON payments (order_id);
```

El segundo intento de cobro falla con violación de unicidad, que capturas y tratas como
"ya hecho". La base de datos hace de guardián.

### Efectos externos no idempotentes

Emails, SMS, llamadas a APIs de terceros: no puedes deshacerlos.

- Muchas APIs modernas aceptan una **idempotency key** (Stripe, por ejemplo). Envía el
  `eventId` como tal y el proveedor deduplica por ti.
- Si no la aceptan, registra el envío en tu base de datos **en la misma transacción** que
  el trabajo, y consulta antes de enviar. Sigue habiendo una ventana mínima; para emails es
  aceptable.
- Y aplica el criterio de negocio: enviar dos veces un email de confirmación es molesto;
  cobrar dos veces es un incidente. Invierte el esfuerzo en proporción.

---

## 11.6 El patrón Outbox

El problema del **dual write** que dejamos pendiente en el módulo 06:

```java
@Transactional
public Order create(...) {
    repository.save(order);          // ✅ commit en la BD
    // ← el proceso muere aquí
    kafka.send(event);               // ✗ nunca ocurre → evento perdido para siempre
}
```

No hay orden de las dos operaciones que lo arregle: invirtiéndolas, publicas un evento de
un pedido que no existe.

**La solución:** escribir el evento en una tabla de la **misma base de datos**, dentro de
la **misma transacción**. Un proceso aparte lo publica en Kafka.

```mermaid
flowchart TD
    APP["OrderService"] --> TX

    subgraph TX["Una sola transacción ACID en la base de datos"]
        direction LR
        T1["INSERT INTO orders ..."]
        T2["INSERT INTO outbox<br/>event_id, aggregate_id, type, payload"]
    end

    TX -- "commit: existen las dos filas<br/>rollback: no existe ninguna" --> PUB["Publicador<br/>CDC con Debezium, o polling"]
    PUB --> K[["Kafka"]]
    K --> C["Consumidores IDEMPOTENTES<br/>Outbox es at-least-once"]
```

Si la transacción hace commit, ambas filas existen. Si no, ninguna. **Atomicidad real,
garantizada por la base de datos.**

### Esquema

```sql
CREATE TABLE outbox (
    id             BIGSERIAL PRIMARY KEY,
    event_id       VARCHAR(64)  NOT NULL UNIQUE,
    aggregate_type VARCHAR(64)  NOT NULL,
    aggregate_id   VARCHAR(64)  NOT NULL,   -- será la CLAVE Kafka
    event_type     VARCHAR(128) NOT NULL,
    payload        JSONB        NOT NULL,
    headers        JSONB,
    created_at     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    published_at   TIMESTAMP
);

CREATE INDEX idx_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
```

### Escritura transaccional

```java
package com.acme.shop.producer.outbox;

import com.acme.shop.producer.domain.Order;
import com.acme.shop.producer.event.OrderCreatedEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OutboxOrderService {

    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;

    public OutboxOrderService(JdbcTemplate jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    /** Una sola transacción de base de datos. Sin dual write. */
    @Transactional
    public Order createOrder(Order order, String correlationId) throws Exception {

        jdbc.update("""
                INSERT INTO orders (order_id, customer_id, total_amount, currency, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """, order.orderId(), order.customerId(), order.totalAmount(),
                order.currency(), order.status().name(), java.sql.Timestamp.from(order.createdAt()));

        OrderCreatedEvent event = OrderCreatedEvent.from(order, correlationId, "order-producer@1.0.0");

        jdbc.update("""
                INSERT INTO outbox (event_id, aggregate_type, aggregate_id, event_type, payload)
                VALUES (?, ?, ?, ?, ?::jsonb)
                """, event.eventId(), "Order", order.orderId(),
                event.eventType(), mapper.writeValueAsString(event));

        return order;
    }
}
```

### Publicador por polling

Suficiente para la mayoría de sistemas y sin infraestructura adicional.

```java
package com.acme.shop.producer.outbox;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public OutboxPublisher(JdbcTemplate jdbc, KafkaTemplate<String, Object> kafkaTemplate) {
        this.jdbc = jdbc;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedDelay = 500)
    @Transactional
    public void publishPending() {

        // SKIP LOCKED permite varias instancias del publicador sin pisarse
        List<Map<String, Object>> rows = jdbc.queryForList("""
                SELECT id, event_id, aggregate_id, event_type, payload
                  FROM outbox
                 WHERE published_at IS NULL
                 ORDER BY id
                 LIMIT 100
                   FOR UPDATE SKIP LOCKED
                """);

        if (rows.isEmpty()) return;

        for (Map<String, Object> row : rows) {
            String aggregateId = (String) row.get("aggregate_id");
            String eventType   = (String) row.get("event_type");
            String payload     = String.valueOf(row.get("payload"));

            ProducerRecord<String, Object> record =
                    new ProducerRecord<>(topicFor(eventType), aggregateId, payload);
            record.headers().add("X-Event-Id",
                    String.valueOf(row.get("event_id")).getBytes(StandardCharsets.UTF_8));
            record.headers().add("X-Event-Type", eventType.getBytes(StandardCharsets.UTF_8));

            kafkaTemplate.send(record);
        }

        kafkaTemplate.flush();   // esperar confirmación antes de marcar como publicados

        List<Object[]> ids = rows.stream()
                .map(r -> new Object[]{ r.get("id") }).toList();
        jdbc.batchUpdate("UPDATE outbox SET published_at = CURRENT_TIMESTAMP WHERE id = ?", ids);

        log.debug("Outbox: {} eventos publicados", rows.size());
    }

    private String topicFor(String eventType) {
        return switch (eventType) {
            case "shop.orders.created"   -> "shop.orders.created.v1";
            case "shop.orders.cancelled" -> "shop.orders.cancelled.v1";
            default -> throw new IllegalArgumentException("Tipo sin topic: " + eventType);
        };
    }
}
```

> **Outbox es at-least-once, no exactly-once.** Si el proceso muere entre el `flush()` y el
> `UPDATE`, esos eventos se republican en el siguiente ciclo. **Eso está bien** — para eso
> el consumidor es idempotente. Outbox garantiza que el evento *no se pierde*, la
> idempotencia se encarga de los duplicados. Las dos piezas juntas son la arquitectura
> correcta.

### Publicador por CDC (Debezium)

La versión de producción: Debezium lee el **write-ahead log** de PostgreSQL y publica los
`INSERT` de la tabla `outbox` en Kafka. Sin polling, latencia de milisegundos, cero carga
adicional sobre la base de datos.

```json
{
  "name": "outbox-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "debezium",
    "database.dbname": "shop",
    "topic.prefix": "shop-cdc",
    "table.include.list": "public.outbox",
    "plugin.name": "pgoutput",
    "transforms": "outbox",
    "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
    "transforms.outbox.table.field.event.id": "event_id",
    "transforms.outbox.table.field.event.key": "aggregate_id",
    "transforms.outbox.table.field.event.payload": "payload",
    "transforms.outbox.route.by.field": "event_type",
    "transforms.outbox.route.topic.replacement": "shop.${routedByValue}.v1"
  }
}
```

Con CDC, la tabla `outbox` puede vaciarse periódicamente sin necesidad de `published_at`.

### Comparativa

| | Polling | CDC (Debezium) |
|---|---|---|
| Latencia | intervalo de polling | milisegundos |
| Carga en la BD | consultas periódicas | lectura del WAL, mínima |
| Infraestructura | ninguna | Kafka Connect + Debezium |
| Orden | por `id` | orden del WAL |
| Complejidad | baja | media |
| Recomendado para | equipos pequeños, volumen medio | producción a escala |

---

## 11.7 Exactly-once en Kafka Streams

Aquí sí es de verdad, y con una sola línea:

```yaml
spring:
  kafka:
    streams:
      properties:
        processing.guarantee: exactly_once_v2
```

Kafka Streams envuelve en una transacción: lectura del input, actualización de los state
stores (que son topics changelog), escritura del output y commit de offsets. Todo dentro de
Kafka, todo atómico.

Ajustes que lo acompañan:

```yaml
spring:
  kafka:
    streams:
      properties:
        processing.guarantee: exactly_once_v2
        commit.interval.ms: 100        # con EOS baja a 100ms por defecto
        replication.factor: 3          # los topics internos necesitan RF real
        num.standby.replicas: 1        # recuperación rápida ante fallo de instancia
```

> `exactly_once_v2` (antes `exactly_once_beta`) usa un solo productor por instancia en
> lugar de uno por partición. Es mucho más eficiente y escalable. `exactly_once` (v1) está
> obsoleto y no debe usarse.

Detalle importante: **EOS en Streams también termina en el borde de Kafka**. Si tu
topología hace una llamada HTTP en un `Processor`, esa llamada no está en la transacción.

---

## 11.8 Cómo decidir

```mermaid
flowchart TD
    Q1{"¿Los efectos están<br/>SOLO en Kafka?"}
    Q1 -- sí --> Q2{"¿Es una topología<br/>de Kafka Streams?"}
    Q2 -- sí --> A1["processing.guarantee = exactly_once_v2<br/>una línea, y funciona"]
    Q2 -- no --> A2["Transacciones de Kafka<br/>+ sendOffsetsToTransaction"]
    Q1 -- "no · BD, API externa, email, fichero" --> Q3{"¿Puedes hacer la operación<br/>naturalmente idempotente?<br/>UPSERT, set absoluto"}
    Q3 -- sí --> A3["Hazlo. La mejor opción<br/>y no cuesta nada"]
    Q3 -- no --> Q4{"¿Puedes deduplicar por eventId<br/>en la misma transacción de BD?"}
    Q4 -- sí --> A4["Tabla processed_events<br/>la opción general"]
    Q4 -- no --> Q5{"¿Publicas eventos derivados<br/>de un cambio en tu BD?"}
    Q5 -- sí --> A5["Patrón Outbox<br/>+ consumidores idempotentes"]
```

**Y sobre todo:** empieza por at-least-once + idempotencia. Solo introduce transacciones
cuando tengas un requisito concreto que lo justifique y hayas medido el coste. La mayoría
de los sistemas que usan transacciones de Kafka no las necesitaban.

---

## 11.9 Sagas: consistencia entre servicios

Cuando ni idempotencia ni transacciones bastan porque el flujo cruza varios servicios,
vuelves al patrón saga del módulo 01. Un esqueleto de orquestador:

```java
package com.acme.shop.consumer.saga;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderSagaOrchestrator {

    // El estado de la saga se persiste: qué pasos se completaron, cuáles fallaron.
    // Sin estado persistente no hay saga, solo eventos sueltos.

    @KafkaListener(topics = "shop.orders.created.v1", groupId = "order-saga")
    public void onOrderCreated(Object event) {
        // paso 1: solicitar autorización de pago
    }

    @KafkaListener(topics = "shop.payments.authorized.v1", groupId = "order-saga")
    public void onPaymentAuthorized(Object event) {
        // paso 2: reservar inventario
    }

    @KafkaListener(topics = "shop.inventory.reservation-failed.v1", groupId = "order-saga")
    public void onReservationFailed(Object event) {
        // COMPENSACIÓN: revertir el pago, cancelar el pedido
    }
}
```

Tres cosas que hay que resolver sí o sí, y que la gente descubre tarde:

1. **Estado persistente de la saga.** Sin una tabla que registre en qué paso va cada saga,
   no puedes recuperarte de un reinicio.
2. **Timeouts por paso.** Un evento que nunca llega deja la saga colgada para siempre.
   Necesitas un scheduler que detecte sagas estancadas y las compense.
3. **Compensaciones idempotentes.** La compensación puede ejecutarse dos veces.

Para sagas complejas, considera un motor de workflow (Temporal, Camunda) en lugar de
construirlo a mano. La lógica de compensación y timeouts es sorprendentemente difícil de
hacer bien.

---

## Puntos clave del módulo

1. **At-least-once + consumidor idempotente** es la respuesta correcta casi siempre.
2. `enable.idempotence=true` es gratis y elimina los duplicados de red. Déjalo activo.
3. Exactly-once de Kafka es **solo dentro de Kafka**. En cuanto tocas una BD o una API, se
   acaba.
4. `ChainedKafkaTransactionManager` fue eliminado porque prometía algo imposible. No busques
   sustituto: usa Outbox.
5. Idempotencia por orden de preferencia: operación naturalmente idempotente > clave única
   de negocio > tabla de deduplicación por `eventId`.
6. **Outbox** resuelve el dual write con una transacción de base de datos real. Es
   at-least-once, y por eso se combina con consumidores idempotentes.
7. En Kafka Streams, `exactly_once_v2` es una línea de configuración y funciona de verdad.
8. Las sagas necesitan estado persistente, timeouts y compensaciones idempotentes. Las tres.

---

[← 10 Reintentos y DLT](10-resiliencia-reintentos-dlt.md) · [Índice](README.md) · [Siguiente: Kafka Streams →](12-kafka-streams.md)
