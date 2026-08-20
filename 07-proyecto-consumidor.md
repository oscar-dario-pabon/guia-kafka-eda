# 07 — Proyecto 2: `order-consumer` (Spring Boot 3 + Java 21)

[← 06 Productor](06-proyecto-productor.md) · [Índice](README.md) · [Siguiente: Serialización →](08-serializacion-y-contratos.md)

---

Construimos el servicio que consume `shop.orders.created.v1`, lo procesa y mantiene una
proyección consultable. En este módulo el foco es **el modelo de consumo**: contenedores,
concurrencia, commit de offsets y ack modes. Los reintentos y el DLT llegan en el
[módulo 10](10-resiliencia-reintentos-dlt.md).

**Puerto:** 8082 · **Grupo:** `order-processing-group`

---

## 7.1 Árbol de archivos completo

```
order-consumer/
├── pom.xml
└── src
    ├── main
    │   ├── java/com/acme/shop/consumer
    │   │   ├── OrderConsumerApplication.java
    │   │   ├── config
    │   │   │   └── KafkaConsumerConfig.java
    │   │   ├── event
    │   │   │   ├── EventHeaders.java
    │   │   │   ├── OrderCreatedEvent.java
    │   │   │   └── OrderItemPayload.java
    │   │   ├── listener
    │   │   │   ├── OrderCreatedListener.java
    │   │   │   └── ManualAckListener.java
    │   │   ├── projection
    │   │   │   ├── OrderProjection.java
    │   │   │   └── OrderProjectionStore.java
    │   │   ├── service
    │   │   │   ├── OrderProcessingService.java
    │   │   │   └── exception
    │   │   │       ├── InvalidOrderException.java
    │   │   │       └── TransientProcessingException.java
    │   │   └── web
    │   │       └── ProjectionController.java
    │   └── resources
    │       ├── application.yml
    │       └── logback-spring.xml
    └── test
        └── java/com/acme/shop/consumer
            └── OrderCreatedListenerTest.java        (módulo 15)
```

```bash
cd kafka-lab
mkdir -p order-consumer/src/main/java/com/acme/shop/consumer/{config,event,listener,projection,service/exception,web}
mkdir -p order-consumer/src/main/resources
mkdir -p order-consumer/src/test/java/com/acme/shop/consumer
```

---

## 7.2 `pom.xml`

**`order-consumer/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.5.16</version>
        <relativePath/>
    </parent>

    <groupId>com.acme.shop</groupId>
    <artifactId>order-consumer</artifactId>
    <version>1.0.0</version>
    <name>order-consumer</name>
    <description>Consumidor resiliente de eventos de pedidos</description>

    <properties>
        <java.version>21</java.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>

        <!-- Resilience4j: circuit breaker hacia sistemas externos (módulo 10) -->
        <dependency>
            <groupId>io.github.resilience4j</groupId>
            <artifactId>resilience4j-spring-boot3</artifactId>
            <version>2.2.0</version>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-aop</artifactId>
        </dependency>

        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-actuator</artifactId>
        </dependency>
        <dependency>
            <groupId>io.micrometer</groupId>
            <artifactId>micrometer-registry-prometheus</artifactId>
            <scope>runtime</scope>
        </dependency>
        <dependency>
            <groupId>io.micrometer</groupId>
            <artifactId>micrometer-tracing-bridge-brave</artifactId>
        </dependency>

        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>kafka</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.awaitility</groupId>
            <artifactId>awaitility</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-compiler-plugin</artifactId>
                <configuration>
                    <parameters>true</parameters>
                </configuration>
            </plugin>
        </plugins>
    </build>
</project>
```

---

## 7.3 `application.yml` — el fichero que más importa

**`order-consumer/src/main/resources/application.yml`**

```yaml
server:
  port: 8082

spring:
  application:
    name: order-consumer

  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}

    consumer:
      group-id: order-processing-group
      client-id: order-consumer

      # Grupo nuevo o sin offset válido → leer desde el principio.
      # En producción esto merece una decisión consciente (ver 7.4).
      auto-offset-reset: earliest

      # Nunca autocommit. El contenedor de Spring commitea cuando el listener
      # termina sin excepción; el autocommit por tiempo puede confirmar
      # registros que aún no procesaste.
      enable-auto-commit: false

      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      # ErrorHandlingDeserializer envuelve al real: un JSON corrupto NO tumba
      # al consumidor ni bloquea la partición para siempre. Ver 7.5.
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer

      # Cuántos registros trae cada poll(). Su relación con max.poll.interval.ms
      # es la causa clásica de bucles de rebalanceo (módulo 04).
      max-poll-records: 50

      properties:
        spring.deserializer.key.delegate.class: org.apache.kafka.common.serialization.StringDeserializer
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JsonDeserializer

        # El productor NO envía cabeceras de tipo Java (buena práctica): le decimos
        # al deserializador qué tipo esperar. Así el consumidor no depende del
        # nombre de las clases del productor.
        spring.json.use.type.headers: false
        spring.json.value.default.type: com.acme.shop.consumer.event.OrderCreatedEvent
        spring.json.trusted.packages: "com.acme.shop.*"

        # Detección de fallos
        session.timeout.ms: 45000
        heartbeat.interval.ms: 3000
        max.poll.interval.ms: 300000

        # Rebalanceo cooperativo: no detiene a todo el grupo
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor

        # Solo lee registros de transacciones confirmadas (módulo 11)
        isolation.level: read_committed

        # Throughput de fetch
        fetch.min.bytes: 1
        fetch.max.wait.ms: 500

    listener:
      # Un hilo por partición asignada, hasta 3. Ver 7.6.
      concurrency: 3
      # RECORD: commit tras cada registro procesado.
      # BATCH (default): commit tras procesar todo el lote del poll.
      ack-mode: RECORD
      type: SINGLE
      observation-enabled: true
      # Si el listener lanza excepción al arrancar el contenedor, no matar la app
      missing-topics-fatal: false

management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus
  endpoint:
    health:
      show-details: always
  health:
    kafka:
      enabled: true
  tracing:
    sampling:
      probability: 1.0

app:
  topics:
    orders-created: shop.orders.created.v1
    orders-created-dlt: shop.orders.created.v1.DLT

logging:
  level:
    com.acme.shop: DEBUG
    org.apache.kafka.clients.consumer.ConsumerConfig: WARN
    org.springframework.kafka: INFO
```

---

## 7.4 Decisiones que esconde ese fichero

### `auto-offset-reset`

| Valor | Cuándo aplica | Consecuencia |
|---|---|---|
| `earliest` | grupo nuevo, u offset expirado por retención | procesas todo el histórico |
| `latest` | ídem | solo eventos futuros |

Solo actúa cuando **no hay offset comprometido válido**. Una vez el grupo tiene offsets,
esta propiedad es irrelevante.

El peligro real es el segundo caso: si tu consumidor está parado más tiempo que la
retención del topic, el offset guardado ya no existe. Con `earliest`, al volver reprocesa
**todo el topic** — que puede ser millones de registros y una avalancha hacia tus sistemas
aguas abajo. Con `latest`, se salta silenciosamente todo lo que perdió.

> **⚠️ Producción.** Ninguna de las dos es buena en ese escenario. Monitoriza el lag y
> alerta antes de acercarte a la retención. Y ten claro cuál de los dos males prefieres
> *antes* de que ocurra, no durante el incidente.

### `enable-auto-commit: false`

Con autocommit, el cliente confirma offsets cada `auto.commit.interval.ms` (5 s), **hayas
procesado o no**. Un fallo justo después de un autocommit pierde registros. Spring Kafka lo
desactiva por defecto y commitea según el `ack-mode`. Déjalo así.

### `isolation.level: read_committed`

Solo entrega registros de transacciones confirmadas. Sin esto verías registros de
transacciones abortadas. Cuesta algo de latencia (espera al *last stable offset*), y es lo
correcto en cuanto haya productores transaccionales en el sistema (módulo 11).

---

## 7.5 `ErrorHandlingDeserializer`: el detalle que salva partidas

Sin él, un mensaje con JSON corrupto produce esto:

1. El deserializador lanza `SerializationException` **dentro de `poll()`**.
2. La excepción ocurre antes de que tu código vea nada, así que ningún error handler la
   captura.
3. El offset no avanza.
4. El siguiente `poll()` trae el mismo registro y vuelve a fallar.
5. **La partición queda bloqueada indefinidamente.**

Es el *poison pill* clásico, y hunde consumidores en producción con una regularidad
deprimente.

`ErrorHandlingDeserializer` envuelve al deserializador real. Si falla, en lugar de lanzar
devuelve `null` como valor y coloca la excepción en una cabecera especial. El registro
llega a tu error handler, que puede enviarlo al DLT y **seguir avanzando**.

```
consumer.value-deserializer = ErrorHandlingDeserializer
  └── spring.deserializer.value.delegate.class = JsonDeserializer
```

Esto no es opcional. Póntelo siempre.

---

## 7.6 Concurrencia y contenedores

Spring Kafka envuelve al `KafkaConsumer` en un **listener container**.
`ConcurrentMessageListenerContainer` crea N contenedores hijos, cada uno con **su propio
`KafkaConsumer` y su propio hilo**.

```mermaid
flowchart LR
    subgraph APP["order-consumer · concurrency: 3"]
        direction TB
        H1["Hilo 1<br/>KafkaConsumer 1"]
        H2["Hilo 2<br/>KafkaConsumer 2"]
        H3["Hilo 3<br/>KafkaConsumer 3"]
    end
    H1 --> P0[["Partición 0"]]
    H2 --> P1[["Partición 1"]]
    H3 --> P2[["Partición 2"]]
```

Reglas que hay que interiorizar:

- **`concurrency` > número de particiones ⇒ hilos ociosos.** Con 3 particiones y
  `concurrency: 10`, siete hilos no hacen nada. No hay ningún beneficio.
- **Una partición la procesa siempre un solo hilo.** Por eso el orden por clave se
  mantiene aunque tengas concurrencia.
- **Escalar horizontalmente reparte particiones entre instancias.** Con 3 particiones,
  `concurrency: 1` y 3 réplicas del pod obtienes el mismo paralelismo que 1 réplica con
  `concurrency: 3`, pero con mejor aislamiento de fallos. En Kubernetes suele preferirse
  lo primero.

**Punto crítico:** el listener se ejecuta en el hilo del contenedor. Si bloqueas ahí
(llamada HTTP lenta, consulta pesada), bloqueas el consumo de esa partición. No lances
trabajo a un `ExecutorService` propio para "acelerar": romperías el orden y el modelo de
commit de offsets, y perderías registros al reiniciar. Si necesitas más paralelismo, añade
particiones.

---

## 7.7 El evento (lado consumidor)

**`.../consumer/event/OrderItemPayload.java`**

```java
package com.acme.shop.consumer.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.math.BigDecimal;

@JsonIgnoreProperties(ignoreUnknown = true)
public record OrderItemPayload(
        String sku,
        String name,
        int quantity,
        BigDecimal unitPrice
) {}
```

**`.../consumer/event/OrderCreatedEvent.java`**

```java
package com.acme.shop.consumer.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * Copia del contrato definido por order-producer.
 *
 * @JsonIgnoreProperties(ignoreUnknown = true) es OBLIGATORIO: permite que el
 * productor añada campos nuevos sin romper a este consumidor. Es la mitad del
 * contrato de compatibilidad hacia atrás (módulo 08).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record OrderCreatedEvent(
        String eventId,
        String eventType,
        int eventVersion,
        Instant occurredAt,
        String producer,
        String correlationId,

        String orderId,
        String customerId,
        List<OrderItemPayload> items,
        BigDecimal totalAmount,
        String currency
) {}
```

**`.../consumer/event/EventHeaders.java`**

```java
package com.acme.shop.consumer.event;

public final class EventHeaders {

    public static final String EVENT_ID       = "X-Event-Id";
    public static final String EVENT_TYPE     = "X-Event-Type";
    public static final String EVENT_VERSION  = "X-Event-Version";
    public static final String CORRELATION_ID = "X-Correlation-Id";
    public static final String PRODUCER       = "X-Producer";
    public static final String OCCURRED_AT    = "X-Occurred-At";

    private EventHeaders() {}
}
```

> **Sobre duplicar la clase del evento.** Aquí está copiada a propósito, y es la opción
> por defecto correcta: cada servicio posee su vista del contrato y puede evolucionar
> independientemente. La alternativa — un módulo `shop-events` compartido — reintroduce
> acoplamiento de despliegue: una versión nueva del JAR obliga a coordinar releases entre
> equipos. El módulo 08 compara ambas opciones y el 13 presenta la tercera (esquemas Avro
> gobernados por Schema Registry), que es la buena a partir de cierto tamaño.

---

## 7.8 Excepciones tipadas (la base de la resiliencia)

Distinguir errores transitorios de permanentes es lo que hace posible una política de
reintentos que no sea ni inútil ni destructiva.

**`.../consumer/service/exception/TransientProcessingException.java`**

```java
package com.acme.shop.consumer.service.exception;

/** Fallo temporal: reintentar tiene sentido (red, timeout, servicio caído). */
public class TransientProcessingException extends RuntimeException {
    public TransientProcessingException(String message) { super(message); }
    public TransientProcessingException(String message, Throwable cause) { super(message, cause); }
}
```

**`.../consumer/service/exception/InvalidOrderException.java`**

```java
package com.acme.shop.consumer.service.exception;

/** Fallo permanente: el evento es inválido. Reintentar NUNCA lo va a arreglar. */
public class InvalidOrderException extends RuntimeException {
    public InvalidOrderException(String message) { super(message); }
}
```

---

## 7.9 Proyección

**`.../consumer/projection/OrderProjection.java`**

```java
package com.acme.shop.consumer.projection;

import java.math.BigDecimal;
import java.time.Instant;

public record OrderProjection(
        String orderId,
        String customerId,
        BigDecimal totalAmount,
        String currency,
        int itemCount,
        Instant occurredAt,
        Instant processedAt,
        int partition,
        long offset
) {}
```

**`.../consumer/projection/OrderProjectionStore.java`**

```java
package com.acme.shop.consumer.projection;

import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class OrderProjectionStore {

    private final Map<String, OrderProjection> store = new ConcurrentHashMap<>();

    public void upsert(OrderProjection projection) {
        store.put(projection.orderId(), projection);
    }

    public Optional<OrderProjection> find(String orderId) {
        return Optional.ofNullable(store.get(orderId));
    }

    public Collection<OrderProjection> findAll() {
        return store.values();
    }

    public int size() {
        return store.size();
    }
}
```

---

## 7.10 Servicio de procesamiento

**`.../consumer/service/OrderProcessingService.java`**

```java
package com.acme.shop.consumer.service;

import com.acme.shop.consumer.event.OrderCreatedEvent;
import com.acme.shop.consumer.projection.OrderProjection;
import com.acme.shop.consumer.projection.OrderProjectionStore;
import com.acme.shop.consumer.service.exception.InvalidOrderException;
import com.acme.shop.consumer.service.exception.TransientProcessingException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;

@Service
public class OrderProcessingService {

    private static final Logger log = LoggerFactory.getLogger(OrderProcessingService.class);

    private final OrderProjectionStore store;

    public OrderProcessingService(OrderProjectionStore store) {
        this.store = store;
    }

    public void process(OrderCreatedEvent event, int partition, long offset) {

        validate(event);
        simulateFailuresForLearning(event);

        store.upsert(new OrderProjection(
                event.orderId(),
                event.customerId(),
                event.totalAmount(),
                event.currency(),
                event.items() == null ? 0 : event.items().size(),
                event.occurredAt(),
                Instant.now(),
                partition,
                offset
        ));

        log.info("Procesado {} (cliente {}, total {} {}) [p{}@{}]",
                event.orderId(), event.customerId(), event.totalAmount(),
                event.currency(), partition, offset);
    }

    /** Errores permanentes: no tiene sentido reintentar. */
    private void validate(OrderCreatedEvent event) {
        if (event.orderId() == null || event.orderId().isBlank()) {
            throw new InvalidOrderException("orderId ausente");
        }
        if (event.totalAmount() == null || event.totalAmount().compareTo(BigDecimal.ZERO) < 0) {
            throw new InvalidOrderException("totalAmount inválido en " + event.orderId());
        }
        if (event.customerId() == null || event.customerId().isBlank()) {
            throw new InvalidOrderException("customerId ausente en " + event.orderId());
        }
    }

    /**
     * Ganchos didácticos para provocar fallos a voluntad (módulo 10):
     *   customerId "CUST-FAIL"     → error transitorio (se reintenta y acaba en DLT)
     *   customerId "CUST-POISON"   → error permanente (va directo al DLT)
     *   customerId "CUST-SLOW"     → tarda 5 s (afecta a max.poll.interval.ms)
     */
    private void simulateFailuresForLearning(OrderCreatedEvent event) {
        String customer = event.customerId();
        if ("CUST-FAIL".equals(customer)) {
            throw new TransientProcessingException(
                    "Servicio de inventario no disponible para " + event.orderId());
        }
        if ("CUST-POISON".equals(customer)) {
            throw new InvalidOrderException("Cliente bloqueado: " + customer);
        }
        if ("CUST-SLOW".equals(customer)) {
            try {
                Thread.sleep(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
```

---

## 7.11 El listener

**`.../consumer/listener/OrderCreatedListener.java`**

```java
package com.acme.shop.consumer.listener;

import com.acme.shop.consumer.event.EventHeaders;
import com.acme.shop.consumer.event.OrderCreatedEvent;
import com.acme.shop.consumer.service.OrderProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
public class OrderCreatedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedListener.class);

    private final OrderProcessingService processingService;

    public OrderCreatedListener(OrderProcessingService processingService) {
        this.processingService = processingService;
    }

    @KafkaListener(
            id = "orders-created-listener",
            topics = "${app.topics.orders-created}",
            groupId = "${spring.kafka.consumer.group-id}",
            concurrency = "${spring.kafka.listener.concurrency}"
    )
    public void onOrderCreated(
            @Payload OrderCreatedEvent event,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(name = EventHeaders.CORRELATION_ID, required = false) String correlationId,
            ConsumerRecord<String, OrderCreatedEvent> record) {

        MDC.put("correlationId", correlationId != null ? correlationId : "-");
        MDC.put("orderId", event.orderId());
        try {
            log.debug("Recibido key={} p{}@{} ts={}", key, partition, offset, record.timestamp());

            // Si esto lanza una excepción, el contenedor NO commitea el offset
            // y el error handler decide qué hacer (módulo 10).
            processingService.process(event, partition, offset);

        } finally {
            MDC.clear();
        }
    }
}
```

### Lo que ocurre bajo el capó

```mermaid
flowchart TD
    A["poll() devuelve N registros"] --> B{"¿quedan registros<br/>en el lote?"}
    B -- no --> A
    B -- sí --> C["MessagingMessageListenerAdapter<br/>ConsumerRecord → parámetros del método"]
    C --> D["Invoca tu @KafkaListener"]
    D --> E{"¿lanzó excepción?"}
    E -- no --> F["ack según ack-mode<br/>el offset AVANZA"]
    E -- sí --> G["CommonErrorHandler<br/>reintentos y DLT · módulo 10"]
    F --> B
    G --> B
```

**El contrato es simple y hay que respetarlo:** si tu método **retorna**, Kafka considera el
registro procesado y avanza el offset. Si **lanza**, no avanza (por defecto) y entra el
error handler.

Corolario incómodo: `try { ... } catch (Exception e) { log.error(...); }` dentro del
listener **commitea el offset igualmente**. Has descartado el evento en silencio. Es uno de
los bugs más difíciles de detectar en producción, porque los logs muestran el error pero el
lag es cero y todo parece sano.

---

## 7.12 Ack modes

`spring.kafka.listener.ack-mode` determina cuándo se commitean offsets:

| Modo | Cuándo commitea | Uso |
|---|---|---|
| `BATCH` (default) | tras procesar todos los registros del `poll()` | mejor throughput |
| `RECORD` | tras cada registro | menos reprocesamiento al reiniciar |
| `TIME` | cada `ack-time` ms | throughput con cota temporal |
| `COUNT` | cada `ack-count` registros | throughput con cota de volumen |
| `COUNT_TIME` | lo que ocurra antes | equilibrio |
| `MANUAL` | cuando llamas a `ack.acknowledge()`, en cola | control fino |
| `MANUAL_IMMEDIATE` | `ack.acknowledge()` commitea ya | control máximo |

**Ningún modo te da exactly-once.** Todos son at-least-once: siempre existe la ventana
entre "procesé" y "commiteé". Si el proceso muere ahí, se reprocesa. La respuesta no es
buscar el ack mode perfecto: es **hacer el consumidor idempotente** (módulo 11).

### Ejemplo con ack manual

Útil cuando el commit debe depender de una condición propia — por ejemplo, confirmar solo
tras escribir en la base de datos.

**`.../consumer/listener/ManualAckListener.java`**

```java
package com.acme.shop.consumer.listener;

import com.acme.shop.consumer.event.OrderCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Desactivado por defecto. Actívalo con:
 *   app.listeners.manual-ack.enabled=true
 * y pon spring.kafka.listener.ack-mode=MANUAL_IMMEDIATE.
 */
@Component
public class ManualAckListener {

    private static final Logger log = LoggerFactory.getLogger(ManualAckListener.class);

    @KafkaListener(
            id = "manual-ack-listener",
            topics = "${app.topics.orders-created}",
            groupId = "order-audit-group",
            autoStartup = "${app.listeners.manual-ack.enabled:false}"
    )
    public void onMessage(OrderCreatedEvent event, Acknowledgment ack) {
        try {
            log.info("[auditoría] {}", event.orderId());
            // ... escribir en la base de datos de auditoría ...
            ack.acknowledge();          // commitea SOLO si todo fue bien
        } catch (Exception e) {
            log.error("Auditoría falló para {}; no se commitea", event.orderId(), e);
            ack.nack(java.time.Duration.ofSeconds(5));   // pausa y reintenta desde este offset
        }
    }
}
```

> **Fíjate en el `groupId` distinto.** `order-audit-group` recibe **todos** los eventos, en
> paralelo e independientemente de `order-processing-group`. Cada grupo tiene sus propios
> offsets y su propio lag. Esta es, en una sola línea de código, la ventaja de Kafka que
> discutimos en el módulo 03.

---

## 7.13 Configuración programática

El `application.yml` cubre el 90% de los casos. Cuando necesitas más control —
deserializadores distintos por listener, interceptores, `RecordFilterStrategy` — se hace con
beans.

**`.../consumer/config/KafkaConsumerConfig.java`**

```java
package com.acme.shop.consumer.config;

import com.acme.shop.consumer.event.OrderCreatedEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    /**
     * Factory dedicada para procesamiento POR LOTES.
     * Útil cuando escribes en base de datos: un INSERT masivo de 500 filas
     * es un orden de magnitud más rápido que 500 inserts sueltos.
     *
     * Se referencia con:
     *   @KafkaListener(..., containerFactory = "batchListenerContainerFactory")
     */
    @Bean
    ConcurrentKafkaListenerContainerFactory<String, OrderCreatedEvent> batchListenerContainerFactory() {

        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-batch-group");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 50_000);
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 1_000);
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                CooperativeStickyAssignor.class.getName());

        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, OrderCreatedEvent.class.getName());
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.acme.shop.*");

        ConsumerFactory<String, OrderCreatedEvent> cf = new DefaultKafkaConsumerFactory<>(props);

        var factory = new ConcurrentKafkaListenerContainerFactory<String, OrderCreatedEvent>();
        factory.setConsumerFactory(cf);
        factory.setBatchListener(true);          // el método recibe List<OrderCreatedEvent>
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        return factory;
    }
}
```

Un listener por lotes se declara así:

```java
@KafkaListener(
        id = "orders-batch-listener",
        topics = "${app.topics.orders-created}",
        containerFactory = "batchListenerContainerFactory",
        autoStartup = "false")
public void onBatch(List<ConsumerRecord<String, OrderCreatedEvent>> records) {
    log.info("Lote de {} registros", records.size());
    // repository.saveAll(...) — una sola operación
}
```

> **Cuidado con el error handling en lotes.** Si el registro 250 de 500 falla, por defecto
> se reprocesa el lote entero. `DefaultErrorHandler` sabe recuperarse registro a registro
> si lanzas `BatchListenerFailedException` indicando el índice fallido. Sin eso, el
> reprocesamiento del lote completo puede producir duplicados masivos.

---

## 7.14 Controlador de consulta

**`.../consumer/web/ProjectionController.java`**

```java
package com.acme.shop.consumer.web;

import com.acme.shop.consumer.projection.OrderProjection;
import com.acme.shop.consumer.projection.OrderProjectionStore;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.web.bind.annotation.*;

import java.util.Collection;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class ProjectionController {

    private final OrderProjectionStore store;
    private final KafkaListenerEndpointRegistry registry;

    public ProjectionController(OrderProjectionStore store,
                                KafkaListenerEndpointRegistry registry) {
        this.store = store;
        this.registry = registry;
    }

    @GetMapping("/projections")
    public Collection<OrderProjection> all() {
        return store.findAll();
    }

    @GetMapping("/projections/{orderId}")
    public ResponseEntity<OrderProjection> one(@PathVariable String orderId) {
        return store.find(orderId).map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    // ---- Control del ciclo de vida de los listeners ----
    // Muy útil en producción: pausar el consumo durante un mantenimiento
    // aguas abajo sin reiniciar ni desplegar nada.

    @GetMapping("/listeners")
    public List<Map<String, Object>> listeners() {
        return registry.getListenerContainers().stream()
                .map(c -> Map.<String, Object>of(
                        "id", String.valueOf(c.getListenerId()),
                        "running", c.isRunning(),
                        "paused", c.isPauseRequested(),
                        "assignedPartitions", String.valueOf(c.getAssignedPartitions())))
                .toList();
    }

    @PostMapping("/listeners/{id}/pause")
    public ResponseEntity<Void> pause(@PathVariable String id) {
        var container = registry.getListenerContainer(id);
        if (container == null) return ResponseEntity.notFound().build();
        container.pause();
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/listeners/{id}/resume")
    public ResponseEntity<Void> resume(@PathVariable String id) {
        var container = registry.getListenerContainer(id);
        if (container == null) return ResponseEntity.notFound().build();
        container.resume();
        return ResponseEntity.accepted().build();
    }
}
```

> **`pause()` no abandona el grupo.** El contenedor sigue haciendo `poll()` (para mantener
> los heartbeats) pero descarta los registros y no avanza offsets. Por eso no dispara un
> rebalanceo. Es la forma correcta de aplicar contrapresión cuando un sistema aguas abajo
> está saturado.

**`order-consumer/src/main/resources/logback-spring.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
    <include resource="org/springframework/boot/logging/logback/defaults.xml"/>

    <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
        <encoder>
            <pattern>%d{HH:mm:ss.SSS} %highlight(%-5level) [%thread] [%X{traceId:-},%X{spanId:-}] [%X{orderId:-}] %cyan(%logger{36}) - %msg%n</pattern>
        </encoder>
    </appender>

    <root level="INFO">
        <appender-ref ref="CONSOLE"/>
    </root>
</configuration>
```

**`.../consumer/OrderConsumerApplication.java`**

```java
package com.acme.shop.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class OrderConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderConsumerApplication.class, args);
    }
}
```

---

## 7.15 Ejecutar el flujo completo

Tres terminales:

```bash
# 1. Infraestructura
cd kafka-lab/docker && docker compose up -d

# 2. Productor
cd kafka-lab/order-producer && mvn spring-boot:run

# 3. Consumidor
cd kafka-lab/order-consumer && mvn spring-boot:run
```

En los logs del consumidor verás la asignación de particiones:

```
order-processing-group: partitions assigned: [shop.orders.created.v1-0, shop.orders.created.v1-1, shop.orders.created.v1-2]
```

Genera pedidos:

```bash
for i in $(seq 1 10); do
  curl -s -X POST http://localhost:8081/api/orders \
    -H 'Content-Type: application/json' \
    -d "{\"customerId\":\"CUST-$i\",\"items\":[{\"sku\":\"SKU-1\",\"name\":\"Producto\",\"quantity\":$i,\"unitPrice\":19.99}]}" | jq -r .orderId
done
```

Consulta la proyección:

```bash
curl -s http://localhost:8082/api/projections | jq
curl -s http://localhost:8082/api/listeners | jq
```

---

## 7.16 Experimentos

**🔬 1 — El techo del paralelismo.** Pon `concurrency: 6` con 3 particiones. En los logs
verás que solo 3 contenedores reciben asignación. Los otros tres arrancan y esperan.

**🔬 2 — Rebalanceo cooperativo en vivo.** Arranca una segunda instancia:

```bash
SERVER_PORT=8083 mvn spring-boot:run
```

Con `concurrency: 3` en ambas, las 3 particiones se redistribuyen. Mira los logs de ambas:
con `CooperativeStickyAssignor` solo se revocan las particiones que cambian de dueño.
Cambia a `RangeAssignor` y repite: verás que todos revocan todo.

**🔬 3 — Provocar el bucle de rebalanceos.** En `application.yml`:

```yaml
spring.kafka.consumer.properties.max.poll.interval.ms: 10000   # 10 s
spring.kafka.consumer.max-poll-records: 10
```

Envía 10 pedidos con `"customerId": "CUST-SLOW"` (5 s cada uno = 50 s > 10 s).

Resultado: el consumidor es expulsado del grupo, rebalance, los offsets no se commitean
(`CommitFailedException`), se reprocesa, se vuelve a expulsar. **Bucle infinito, lag
creciente, cero progreso.**

Este es *el* incidente clásico de Kafka en producción. Verlo una vez en tu portátil vale
más que leerlo diez. La solución no es subir el timeout: es bajar `max-poll-records`.

**🔬 4 — Consumidor lento y contrapresión.**

```bash
curl -X POST http://localhost:8082/api/listeners/orders-created-listener/pause
# genera 100 pedidos
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group order-processing-group      # observa cómo crece el LAG
curl -X POST http://localhost:8082/api/listeners/orders-created-listener/resume
```

---

## Puntos clave del módulo

1. `ErrorHandlingDeserializer` **siempre**. Sin él, un JSON corrupto bloquea la partición
   para siempre.
2. Si el listener retorna, el offset avanza. Un `catch` silencioso descarta eventos sin
   dejar rastro en el lag.
3. `concurrency` no puede superar el número de particiones. El paralelismo lo dan las
   particiones, no los hilos.
4. Nunca delegues el procesamiento a un pool propio: rompes el orden y el modelo de
   offsets.
5. Ningún ack mode da exactly-once. La respuesta es la idempotencia (módulo 11).
6. Otro `group.id` = otro consumidor independiente del mismo flujo, gratis.
7. `pause()`/`resume()` es la herramienta de contrapresión, y no provoca rebalanceo.

---

[← 06 Productor](06-proyecto-productor.md) · [Índice](README.md) · [Siguiente: Serialización →](08-serializacion-y-contratos.md)
