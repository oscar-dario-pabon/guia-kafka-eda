# 06 — Proyecto 1: `order-producer` (Spring Boot 3 + Java 21)

[← 05 Entorno](05-entorno-docker-compose.md) · [Índice](README.md) · [Siguiente: Proyecto Consumidor →](07-proyecto-consumidor.md)

---

Construimos el servicio que publica eventos de pedidos. Expone una API REST, persiste en
memoria y emite `OrderCreated` a Kafka.

**Puerto:** 8081 · **Topic:** `shop.orders.created.v1`

---

## 6.1 Árbol de archivos completo

```
order-producer/
├── pom.xml
└── src
    ├── main
    │   ├── java/com/acme/shop/producer
    │   │   ├── OrderProducerApplication.java
    │   │   ├── config
    │   │   │   └── KafkaTopicConfig.java
    │   │   ├── domain
    │   │   │   ├── Order.java
    │   │   │   ├── OrderItem.java
    │   │   │   └── OrderStatus.java
    │   │   ├── event
    │   │   │   ├── EventHeaders.java
    │   │   │   ├── OrderCreatedEvent.java
    │   │   │   └── OrderItemPayload.java
    │   │   ├── messaging
    │   │   │   └── OrderEventPublisher.java
    │   │   ├── repository
    │   │   │   └── InMemoryOrderRepository.java
    │   │   ├── service
    │   │   │   └── OrderService.java
    │   │   └── web
    │   │       ├── OrderController.java
    │   │       ├── dto
    │   │       │   ├── CreateOrderRequest.java
    │   │       │   ├── CreateOrderItemRequest.java
    │   │       │   └── OrderResponse.java
    │   │       └── GlobalExceptionHandler.java
    │   └── resources
    │       ├── application.yml
    │       └── logback-spring.xml
    └── test
        └── java/com/acme/shop/producer
            └── OrderEventPublisherTest.java        (módulo 15)
```

Crea la estructura de golpe:

```bash
cd kafka-lab
mkdir -p order-producer/src/main/java/com/acme/shop/producer/{config,domain,event,messaging,repository,service,web/dto}
mkdir -p order-producer/src/main/resources
mkdir -p order-producer/src/test/java/com/acme/shop/producer
```

---

## 6.2 `pom.xml`

**`order-producer/pom.xml`**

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
    <artifactId>order-producer</artifactId>
    <version>1.0.0</version>
    <name>order-producer</name>
    <description>Productor de eventos de pedidos sobre Apache Kafka</description>

    <properties>
        <java.version>21</java.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>

        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-validation</artifactId>
        </dependency>

        <!-- Trae spring-kafka + kafka-clients desde el BOM de Boot -->
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>

        <!-- Actuator + Prometheus: módulo 14 -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-actuator</artifactId>
        </dependency>
        <dependency>
            <groupId>io.micrometer</groupId>
            <artifactId>micrometer-registry-prometheus</artifactId>
            <scope>runtime</scope>
        </dependency>
        <!-- Tracing distribuido de extremo a extremo (productor → consumidor) -->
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
                    <!-- Preserva los nombres de los parámetros: lo necesita @KafkaListener
                         y la validación de Bean Validation -->
                    <parameters>true</parameters>
                </configuration>
            </plugin>
        </plugins>
    </build>
</project>
```

> **Nota.** No fijamos la versión de `spring-kafka`: el BOM de Spring Boot 3.5.16 la
> resuelve a la 3.3.x compatible. Sobrescribirla a mano es una fuente clásica de
> `NoSuchMethodError`.

---

## 6.3 `application.yml`

**`order-producer/src/main/resources/application.yml`**

```yaml
server:
  port: 8081

spring:
  application:
    name: order-producer

  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}

    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer

      # ---- Durabilidad ----
      acks: all                 # espera confirmación de todas las ISR
      retries: 2147483647       # reintentos "infinitos", acotados por delivery.timeout.ms

      # ---- Rendimiento ----
      batch-size: 32768         # 32 KB por lote y partición
      compression-type: lz4
      buffer-memory: 33554432   # 32 MB

      properties:
        # Sin duplicados por reintento. Es el default desde Kafka 3.0; lo dejamos
        # explícito porque es una garantía que conviene ver en el fichero.
        enable.idempotence: true

        # Con idempotencia activa, hasta 5 peticiones en vuelo mantienen el orden.
        max.in.flight.requests.per.connection: 5

        # Espera hasta 20 ms para llenar el lote. Mucho throughput por poca latencia.
        linger.ms: 20

        # Presupuesto total (incluye reintentos) para entregar un registro.
        delivery.timeout.ms: 120000
        request.timeout.ms: 30000

        # No añadimos cabeceras de tipo Java al JSON: el consumidor no debe depender
        # del nombre de nuestras clases. Ver módulo 08.
        spring.json.add.type.headers: false

    # Habilita métricas y tracing en KafkaTemplate (módulo 14)
    template:
      observation-enabled: true

management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus
  endpoint:
    health:
      show-details: always
  tracing:
    sampling:
      probability: 1.0        # 100% en desarrollo; en producción, 0.01–0.1

app:
  topics:
    orders-created: shop.orders.created.v1

logging:
  level:
    com.acme.shop: DEBUG
    org.apache.kafka.clients.producer.ProducerConfig: WARN   # no imprimir toda la config
    org.apache.kafka: INFO
```

### Comentario sobre `retries` y `delivery.timeout.ms`

Es una combinación que confunde. `retries` alto **no** significa que un envío pueda tardar
para siempre: el límite real es `delivery.timeout.ms`. Pasado ese tiempo, el `Future` falla
con `TimeoutException` sin importar cuántos reintentos queden. Fija el presupuesto de
tiempo, no el número de intentos.

---

## 6.4 Clase principal

**`.../producer/OrderProducerApplication.java`**

```java
package com.acme.shop.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class OrderProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderProducerApplication.class, args);
    }
}
```

---

## 6.5 Modelo de dominio

**`.../producer/domain/OrderStatus.java`**

```java
package com.acme.shop.producer.domain;

public enum OrderStatus {
    CREATED,
    CONFIRMED,
    CANCELLED
}
```

**`.../producer/domain/OrderItem.java`**

```java
package com.acme.shop.producer.domain;

import java.math.BigDecimal;

public record OrderItem(String sku, String name, int quantity, BigDecimal unitPrice) {

    public OrderItem {
        if (quantity <= 0) {
            throw new IllegalArgumentException("quantity debe ser > 0");
        }
    }

    public BigDecimal lineTotal() {
        return unitPrice.multiply(BigDecimal.valueOf(quantity));
    }
}
```

**`.../producer/domain/Order.java`**

```java
package com.acme.shop.producer.domain;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

public record Order(
        String orderId,
        String customerId,
        List<OrderItem> items,
        BigDecimal totalAmount,
        String currency,
        OrderStatus status,
        Instant createdAt
) {

    public static Order create(String orderId, String customerId,
                               List<OrderItem> items, String currency) {
        BigDecimal total = items.stream()
                .map(OrderItem::lineTotal)
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        return new Order(orderId, customerId, List.copyOf(items),
                total, currency, OrderStatus.CREATED, Instant.now());
    }
}
```

> **Java 21.** Los `record` son ideales para eventos y modelos de dominio: inmutables,
> `equals`/`hashCode`/`toString` gratis, y Jackson los serializa y deserializa sin
> anotaciones (siempre que el `pom.xml` tenga `<parameters>true</parameters>`, como arriba).

---

## 6.6 El evento

Aquí empieza lo importante: **el evento no es tu entidad de dominio**. Es un contrato
público que otros equipos van a consumir durante años. Sepáralos siempre.

**`.../producer/event/OrderItemPayload.java`**

```java
package com.acme.shop.producer.event;

import java.math.BigDecimal;

public record OrderItemPayload(
        String sku,
        String name,
        int quantity,
        BigDecimal unitPrice
) {}
```

**`.../producer/event/OrderCreatedEvent.java`**

```java
package com.acme.shop.producer.event;

import com.acme.shop.producer.domain.Order;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Contrato público del evento "pedido creado".
 *
 * Reglas de evolución (ver módulo 08):
 *  - Añadir campos opcionales: permitido.
 *  - Renombrar o eliminar campos: PROHIBIDO. Se crea la v2 del topic.
 *  - Cambiar el tipo de un campo: PROHIBIDO.
 */
public record OrderCreatedEvent(
        // ---- envelope: metadatos técnicos ----
        String eventId,
        String eventType,
        int eventVersion,
        Instant occurredAt,
        String producer,
        String correlationId,

        // ---- payload: datos de negocio ----
        String orderId,
        String customerId,
        List<OrderItemPayload> items,
        BigDecimal totalAmount,
        String currency
) {

    public static final String TYPE = "shop.orders.created";
    public static final int VERSION = 1;

    public static OrderCreatedEvent from(Order order, String correlationId, String producerId) {
        List<OrderItemPayload> payloadItems = order.items().stream()
                .map(i -> new OrderItemPayload(i.sku(), i.name(), i.quantity(), i.unitPrice()))
                .toList();

        return new OrderCreatedEvent(
                UUID.randomUUID().toString(),
                TYPE,
                VERSION,
                order.createdAt(),
                producerId,
                correlationId,
                order.orderId(),
                order.customerId(),
                payloadItems,
                order.totalAmount(),
                order.currency()
        );
    }
}
```

**`.../producer/event/EventHeaders.java`**

```java
package com.acme.shop.producer.event;

/** Nombres canónicos de las cabeceras Kafka usadas en el dominio shop. */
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

> **Por qué duplicar metadatos en headers si ya están en el payload.** Porque los headers
> se leen **sin deserializar el valor**. Un router, un filtro o una herramienta de
> observabilidad puede decidir qué hacer con el registro sin conocer tu esquema. Y en un
> DLT, poder ver `X-Event-Type` desde la UI sin abrir el JSON vale oro a las tres de la
> mañana.

---

## 6.7 Configuración de topics

**`.../producer/config/KafkaTopicConfig.java`**

```java
package com.acme.shop.producer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Creación declarativa de topics vía KafkaAdmin.
 *
 * ⚠️ Producción: esto es cómodo en desarrollo, pero los topics deberían crearse con
 * infraestructura como código (Terraform, Strimzi KafkaTopic, pipeline de plataforma).
 * Por eso está detrás de un flag.
 */
@Configuration
@ConditionalOnProperty(name = "app.kafka.auto-create-topics", havingValue = "true")
public class KafkaTopicConfig {

    @Value("${app.topics.orders-created}")
    private String ordersCreatedTopic;

    @Bean
    NewTopic ordersCreatedTopic() {
        return TopicBuilder.name(ordersCreatedTopic)
                .partitions(3)
                .replicas(1)                       // 3 en producción
                .config("retention.ms", "604800000")   // 7 días
                .config("cleanup.policy", "delete")
                .config("compression.type", "producer")
                // .config("min.insync.replicas", "2")  // solo con RF >= 3
                .build();
    }
}
```

Para usarlo en el laboratorio, añade a `application.yml`:

```yaml
app:
  kafka:
    auto-create-topics: true
```

---

## 6.8 El publisher: el corazón del módulo

**`.../producer/messaging/OrderEventPublisher.java`**

```java
package com.acme.shop.producer.messaging;

import com.acme.shop.producer.event.EventHeaders;
import com.acme.shop.producer.event.OrderCreatedEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

@Component
public class OrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(OrderEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String ordersCreatedTopic;

    public OrderEventPublisher(KafkaTemplate<String, Object> kafkaTemplate,
                               @Value("${app.topics.orders-created}") String ordersCreatedTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.ordersCreatedTopic = ordersCreatedTopic;
    }

    /**
     * Publica de forma asíncrona (recomendado para APIs).
     *
     * La CLAVE es orderId: garantiza que todos los eventos de un mismo pedido
     * caen en la misma partición y por tanto se procesan EN ORDEN.
     */
    public CompletableFuture<SendResult<String, Object>> publishAsync(OrderCreatedEvent event) {

        ProducerRecord<String, Object> record =
                new ProducerRecord<>(ordersCreatedTopic, event.orderId(), event);

        addHeaders(record, event);

        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(record);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                // El registro NO llegó. Aquí es donde decides tu política de fallo:
                // marcar el pedido como PENDING_PUBLISH, escribir en la outbox (módulo 11),
                // o alertar. Lo que NO puedes hacer es tragarte la excepción.
                log.error("Fallo publicando {} para el pedido {}",
                        event.eventType(), event.orderId(), ex);
            } else {
                var md = result.getRecordMetadata();
                log.info("Publicado {} → topic={} partition={} offset={} timestamp={}",
                        event.orderId(), md.topic(), md.partition(), md.offset(), md.timestamp());
            }
        });

        return future;
    }

    /**
     * Publica de forma síncrona: bloquea hasta tener confirmación del broker.
     *
     * Úsalo solo cuando el fallo de publicación deba abortar la operación de negocio
     * (por ejemplo, dentro de una transacción con la base de datos). Cuesta latencia
     * y reduce mucho el throughput porque impide el batching efectivo.
     */
    public SendResult<String, Object> publishSync(OrderCreatedEvent event) {
        ProducerRecord<String, Object> record =
                new ProducerRecord<>(ordersCreatedTopic, event.orderId(), event);
        addHeaders(record, event);
        try {
            return kafkaTemplate.send(record).get();   // propaga la excepción real
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrumpido publicando " + event.orderId(), e);
        } catch (Exception e) {
            throw new EventPublicationException("No se pudo publicar " + event.orderId(), e);
        }
    }

    private void addHeaders(ProducerRecord<String, Object> record, OrderCreatedEvent event) {
        record.headers()
                .add(header(EventHeaders.EVENT_ID, event.eventId()))
                .add(header(EventHeaders.EVENT_TYPE, event.eventType()))
                .add(header(EventHeaders.EVENT_VERSION, String.valueOf(event.eventVersion())))
                .add(header(EventHeaders.CORRELATION_ID, event.correlationId()))
                .add(header(EventHeaders.PRODUCER, event.producer()))
                .add(header(EventHeaders.OCCURRED_AT, event.occurredAt().toString()));
    }

    private RecordHeader header(String key, String value) {
        return new RecordHeader(key, value == null ? null : value.getBytes(StandardCharsets.UTF_8));
    }

    public static class EventPublicationException extends RuntimeException {
        public EventPublicationException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
```

### Lo que hay que entender de este código

**`send()` no envía.** Devuelve inmediatamente un `CompletableFuture`. El registro va a un
buffer y un hilo aparte lo agrupa y lo envía. Por eso puedes hacer miles de `send()` por
segundo desde un solo hilo.

**Nunca ignores el resultado.** Este es el bug más frecuente en producción:

```java
kafkaTemplate.send(topic, key, event);   // ⛔ el fallo se pierde en silencio
```

Si el buffer se llena, si el topic no existe, si no hay ISR suficientes — no te enteras. El
pedido queda en tu base de datos y el evento nunca sale. Como mínimo, un
`whenComplete` que registre el error.

**Async vs sync es una decisión de negocio.** ¿Puede el pedido existir sin que el evento se
publique? Si no, o publicas de forma síncrona dentro de la transacción (con el coste), o
usas el **patrón Outbox** (módulo 11), que es la respuesta correcta.

---

## 6.9 Repositorio y servicio

**`.../producer/repository/InMemoryOrderRepository.java`**

```java
package com.acme.shop.producer.repository;

import com.acme.shop.producer.domain.Order;
import org.springframework.stereotype.Repository;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** Sustitúyelo por JPA cuando quieras; para la guía basta con esto. */
@Repository
public class InMemoryOrderRepository {

    private final Map<String, Order> store = new ConcurrentHashMap<>();

    public Order save(Order order) {
        store.put(order.orderId(), order);
        return order;
    }

    public Optional<Order> findById(String orderId) {
        return Optional.ofNullable(store.get(orderId));
    }

    public Collection<Order> findAll() {
        return store.values();
    }
}
```

**`.../producer/service/OrderService.java`**

```java
package com.acme.shop.producer.service;

import com.acme.shop.producer.domain.Order;
import com.acme.shop.producer.domain.OrderItem;
import com.acme.shop.producer.event.OrderCreatedEvent;
import com.acme.shop.producer.messaging.OrderEventPublisher;
import com.acme.shop.producer.repository.InMemoryOrderRepository;
import com.acme.shop.producer.web.dto.CreateOrderRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final InMemoryOrderRepository repository;
    private final OrderEventPublisher publisher;
    private final String producerId;
    private final AtomicLong sequence = new AtomicLong(1000);

    public OrderService(InMemoryOrderRepository repository,
                        OrderEventPublisher publisher,
                        @Value("${spring.application.name}") String appName,
                        @Value("${app.version:1.0.0}") String appVersion) {
        this.repository = repository;
        this.publisher = publisher;
        this.producerId = appName + "@" + appVersion;
    }

    public Order createOrder(CreateOrderRequest request, String correlationId) {

        String orderId = "ORD-" + sequence.incrementAndGet();

        List<OrderItem> items = request.items().stream()
                .map(i -> new OrderItem(i.sku(), i.name(), i.quantity(), i.unitPrice()))
                .toList();

        Order order = Order.create(orderId, request.customerId(), items,
                request.currency() == null ? "EUR" : request.currency());

        // 1. Persistir
        repository.save(order);
        log.info("Pedido creado: {} ({} líneas, total {})",
                order.orderId(), items.size(), order.totalAmount());

        // 2. Publicar el evento
        String cid = correlationId != null ? correlationId : UUID.randomUUID().toString();
        publisher.publishAsync(OrderCreatedEvent.from(order, cid, producerId));

        return order;
    }
}
```

> **⚠️ Producción — el problema del dual write.** Este método escribe en dos sitios (base de
> datos y Kafka) sin atomicidad. Si el proceso muere entre el `save()` y el `send()`,
> tienes un pedido sin evento. Es un problema real, no teórico, y la solución es el
> **patrón Outbox** del [módulo 11](11-idempotencia-transacciones-eos.md#116-el-patrón-outbox).
> Lo dejamos así ahora para no mezclar conceptos.

---

## 6.10 Capa web

**`.../producer/web/dto/CreateOrderItemRequest.java`**

```java
package com.acme.shop.producer.web.dto;

import jakarta.validation.constraints.*;
import java.math.BigDecimal;

public record CreateOrderItemRequest(
        @NotBlank String sku,
        @NotBlank String name,
        @Min(1) int quantity,
        @NotNull @DecimalMin("0.0") BigDecimal unitPrice
) {}
```

**`.../producer/web/dto/CreateOrderRequest.java`**

```java
package com.acme.shop.producer.web.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Pattern;

import java.util.List;

public record CreateOrderRequest(
        @NotBlank String customerId,
        @NotEmpty @Valid List<CreateOrderItemRequest> items,
        @Pattern(regexp = "^[A-Z]{3}$", message = "currency debe ser ISO-4217, ej. EUR")
        String currency
) {}
```

**`.../producer/web/dto/OrderResponse.java`**

```java
package com.acme.shop.producer.web.dto;

import com.acme.shop.producer.domain.Order;

import java.math.BigDecimal;
import java.time.Instant;

public record OrderResponse(
        String orderId,
        String customerId,
        BigDecimal totalAmount,
        String currency,
        String status,
        Instant createdAt
) {
    public static OrderResponse from(Order o) {
        return new OrderResponse(o.orderId(), o.customerId(), o.totalAmount(),
                o.currency(), o.status().name(), o.createdAt());
    }
}
```

**`.../producer/web/OrderController.java`**

```java
package com.acme.shop.producer.web;

import com.acme.shop.producer.domain.Order;
import com.acme.shop.producer.repository.InMemoryOrderRepository;
import com.acme.shop.producer.service.OrderService;
import com.acme.shop.producer.web.dto.CreateOrderRequest;
import com.acme.shop.producer.web.dto.OrderResponse;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderService orderService;
    private final InMemoryOrderRepository repository;

    public OrderController(OrderService orderService, InMemoryOrderRepository repository) {
        this.orderService = orderService;
        this.repository = repository;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)   // 202: aceptado, se procesará de forma asíncrona
    public OrderResponse create(
            @Valid @RequestBody CreateOrderRequest request,
            @RequestHeader(value = "X-Correlation-Id", required = false) String correlationId) {

        Order order = orderService.createOrder(request, correlationId);
        return OrderResponse.from(order);
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<OrderResponse> get(@PathVariable String orderId) {
        return repository.findById(orderId)
                .map(OrderResponse::from)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping
    public List<OrderResponse> list() {
        return repository.findAll().stream().map(OrderResponse::from).toList();
    }
}
```

> **Sobre el 202 Accepted.** Es el código correcto en EDA: has aceptado la petición y el
> procesamiento continuará de forma asíncrona. Devolver 201 Created sugiere que todo el
> flujo terminó, y no es verdad — el cobro, el inventario y el envío aún no han ocurrido.
> Este detalle educa a los consumidores de tu API sobre la naturaleza del sistema.

**`.../producer/web/GlobalExceptionHandler.java`**

```java
package com.acme.shop.producer.web;

import com.acme.shop.producer.messaging.OrderEventPublisher.EventPublicationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.stream.Collectors;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(MethodArgumentNotValidException.class)
    ProblemDetail onValidation(MethodArgumentNotValidException ex) {
        String detail = ex.getBindingResult().getFieldErrors().stream()
                .map(fe -> fe.getField() + ": " + fe.getDefaultMessage())
                .collect(Collectors.joining("; "));
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, detail);
    }

    @ExceptionHandler(EventPublicationException.class)
    ProblemDetail onPublication(EventPublicationException ex) {
        return ProblemDetail.forStatusAndDetail(
                HttpStatus.SERVICE_UNAVAILABLE,
                "No se pudo publicar el evento: " + ex.getMessage());
    }
}
```

**`order-producer/src/main/resources/logback-spring.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
    <include resource="org/springframework/boot/logging/logback/defaults.xml"/>

    <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
        <encoder>
            <!-- traceId/spanId vienen de Micrometer Tracing y permiten seguir un evento
                 desde el productor hasta el consumidor. Ver módulo 14. -->
            <pattern>%d{HH:mm:ss.SSS} %highlight(%-5level) [%thread] [%X{traceId:-},%X{spanId:-}] %cyan(%logger{36}) - %msg%n</pattern>
        </encoder>
    </appender>

    <root level="INFO">
        <appender-ref ref="CONSOLE"/>
    </root>
</configuration>
```

---

## 6.11 Ejecutar y probar

Con Kafka levantado (módulo 05) y los topics creados:

```bash
cd order-producer
mvn spring-boot:run
```

En otra terminal:

```bash
curl -i -X POST http://localhost:8081/api/orders \
  -H 'Content-Type: application/json' \
  -H 'X-Correlation-Id: req-demo-001' \
  -d '{
        "customerId": "CUST-991",
        "currency": "EUR",
        "items": [
          {"sku":"SKU-77","name":"Teclado mecánico","quantity":1,"unitPrice":124.95},
          {"sku":"SKU-12","name":"Ratón vertical","quantity":2,"unitPrice":39.50}
        ]
      }'
```

Respuesta:

```
HTTP/1.1 202
{"orderId":"ORD-1001","customerId":"CUST-991","totalAmount":203.95,"currency":"EUR","status":"CREATED","createdAt":"..."}
```

Log de la aplicación:

```
Pedido creado: ORD-1001 (2 líneas, total 203.95)
Publicado ORD-1001 → topic=shop.orders.created.v1 partition=2 offset=0 timestamp=...
```

Verifica en Kafka:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic shop.orders.created.v1 --from-beginning \
  --property print.key=true --property print.headers=true
```

Deberías ver la clave `ORD-1001`, las cabeceras `X-Event-Id`, `X-Correlation-Id`,
`traceparent`… y el JSON del evento.

---

## 6.12 Experimentos que enseñan

**🔬 1 — Orden por clave.**

```bash
for i in $(seq 1 20); do
  curl -s -X POST http://localhost:8081/api/orders \
    -H 'Content-Type: application/json' \
    -d '{"customerId":"CUST-'"$i"'","items":[{"sku":"S1","name":"X","quantity":1,"unitPrice":10.00}]}' \
    > /dev/null
done
```

Mira la UI en http://localhost:8080 → Topics → `shop.orders.created.v1` → Messages. Los 20
pedidos se reparten entre las 3 particiones. Ahora fíjate en que cada `orderId` distinto
puede caer en cualquiera, pero un mismo `orderId` siempre en la misma.

**🔬 2 — ¿Qué pasa si Kafka se cae?**

```bash
docker compose stop kafka
curl -X POST http://localhost:8081/api/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"CUST-X","items":[{"sku":"S1","name":"X","quantity":1,"unitPrice":10.00}]}'
```

La API responde **202 al instante**: el registro está en el buffer local. Durante
`delivery.timeout.ms` (120 s) el productor reintenta en segundo plano. Si arrancas Kafka
antes de que expire, el evento sale solo. Si no, verás el `log.error` del `whenComplete`.

Esto ilustra perfectamente el desacoplamiento temporal… y también el riesgo: **el cliente
recibió un 202 por un evento que quizá nunca se publique**. Vuelve a leer la nota sobre el
dual write.

**🔬 3 — Llenar el buffer.**

Baja `buffer-memory` a `65536` (64 KB) y `max.block.ms` a `1000`, para Kafka y envía muchos
pedidos. Verás `TimeoutException: Failed to allocate memory within the configured max
blocking time`. Es lo que ocurre en producción cuando el broker se degrada y el productor
no puede drenar: `send()` deja de ser no bloqueante y tu API se cae. Merece la pena verlo
una vez.

---

## 6.13 Referencia rápida: propiedades del productor

| Propiedad | Laboratorio | Producción | Por qué |
|---|---|---|---|
| `acks` | all | **all** | sin pérdida de datos |
| `enable.idempotence` | true | **true** | sin duplicados por reintento |
| `retries` | MAX | MAX | acotado por `delivery.timeout.ms` |
| `delivery.timeout.ms` | 120000 | 120000 | presupuesto total real |
| `max.in.flight.requests.per.connection` | 5 | ≤5 | con idempotencia, preserva el orden |
| `linger.ms` | 20 | 5–100 | throughput a cambio de latencia |
| `batch.size` | 32768 | 32–128 KB | lotes mayores comprimen mejor |
| `compression.type` | lz4 | lz4 / zstd | menos red y menos disco |
| `buffer.memory` | 32 MB | 32–128 MB | colchón ante degradación del broker |
| `max.block.ms` | 60000 | 5000–10000 | falla rápido en vez de colgar la API |

---

## Puntos clave del módulo

1. **La clave del registro es la decisión de diseño**, no un detalle. Define la unidad de
   orden.
2. `send()` es asíncrono y **nunca** se ignora su resultado.
3. El evento es un contrato público separado de la entidad de dominio.
4. Metadatos en headers *y* en el payload: los headers se leen sin deserializar.
5. `202 Accepted` es el código honesto para una API que publica eventos.
6. Persistir y publicar no es atómico. Ese problema tiene nombre (dual write) y solución
   (Outbox, módulo 11).

---

[← 05 Entorno](05-entorno-docker-compose.md) · [Índice](README.md) · [Siguiente: Proyecto Consumidor →](07-proyecto-consumidor.md)
