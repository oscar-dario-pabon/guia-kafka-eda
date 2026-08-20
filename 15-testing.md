# 15 — Testing de aplicaciones Kafka

[← 14 Observabilidad](14-observabilidad-tuning.md) · [Índice](README.md) · [Siguiente: Checklist de producción →](16-checklist-produccion.md)

---

Probar código asíncrono y distribuido es distinto. Este módulo cubre las cuatro capas, de
la más rápida a la más lenta.

```mermaid
flowchart TD
    L1["1 · Unitarios — sin Kafka<br/>milisegundos · MUCHOS"]
    L2["2 · TopologyTestDriver — topologías sin broker<br/>milisegundos · TODOS los de Streams"]
    L3["3 · @EmbeddedKafka — broker en la JVM del test<br/>segundos · POCOS"]
    L4["4 · Testcontainers — Kafka real en Docker<br/>decenas de segundos · MUY POCOS"]
    L1 --> L2
    L2 --> L3
    L3 --> L4
```

**La pirámide correcta:** muchos del 1, todos los del 2 si usas Streams, unos pocos del 3 o
del 4 para los caminos críticos. Si tus tests de Kafka tardan diez minutos, tienes
demasiados del nivel 4.

---

## 15.1 Nivel 1 — Tests unitarios

La lógica de negocio no necesita Kafka. Sepárala del listener y pruébala sola.

**`order-consumer/src/test/java/com/acme/shop/consumer/service/OrderProcessingServiceTest.java`**

```java
package com.acme.shop.consumer.service;

import com.acme.shop.consumer.event.OrderCreatedEvent;
import com.acme.shop.consumer.event.OrderItemPayload;
import com.acme.shop.consumer.projection.OrderProjectionStore;
import com.acme.shop.consumer.service.exception.InvalidOrderException;
import com.acme.shop.consumer.service.exception.TransientProcessingException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderProcessingServiceTest {

    private OrderProjectionStore store;
    private OrderProcessingService service;

    @BeforeEach
    void setUp() {
        store = new OrderProjectionStore();
        service = new OrderProcessingService(store);
    }

    @Test
    @DisplayName("procesa un pedido válido y crea la proyección")
    void processesValidOrder() {
        OrderCreatedEvent event = anOrder("ORD-1", "CUST-1", new BigDecimal("99.90"));

        service.process(event, 0, 42L);

        assertThat(store.find("ORD-1")).hasValueSatisfying(p -> {
            assertThat(p.customerId()).isEqualTo("CUST-1");
            assertThat(p.totalAmount()).isEqualByComparingTo("99.90");
            assertThat(p.partition()).isZero();
            assertThat(p.offset()).isEqualTo(42L);
        });
    }

    @Test
    @DisplayName("rechaza un pedido sin orderId con error PERMANENTE")
    void rejectsMissingOrderId() {
        OrderCreatedEvent event = anOrder(null, "CUST-1", new BigDecimal("10.00"));

        assertThatThrownBy(() -> service.process(event, 0, 1L))
                .isInstanceOf(InvalidOrderException.class)
                .hasMessageContaining("orderId");
    }

    @Test
    @DisplayName("un importe negativo es un error permanente, no transitorio")
    void rejectsNegativeAmount() {
        OrderCreatedEvent event = anOrder("ORD-2", "CUST-1", new BigDecimal("-5.00"));

        assertThatThrownBy(() -> service.process(event, 0, 1L))
                .isInstanceOf(InvalidOrderException.class);
    }

    @Test
    @DisplayName("CUST-FAIL produce un error TRANSITORIO (reintentable)")
    void transientFailure() {
        OrderCreatedEvent event = anOrder("ORD-3", "CUST-FAIL", new BigDecimal("10.00"));

        assertThatThrownBy(() -> service.process(event, 0, 1L))
                .isInstanceOf(TransientProcessingException.class);
    }

    @Test
    @DisplayName("procesar dos veces el mismo evento deja el mismo estado (idempotencia)")
    void isIdempotent() {
        OrderCreatedEvent event = anOrder("ORD-4", "CUST-1", new BigDecimal("50.00"));

        service.process(event, 0, 1L);
        service.process(event, 0, 1L);

        assertThat(store.size()).isEqualTo(1);
    }

    private OrderCreatedEvent anOrder(String orderId, String customerId, BigDecimal total) {
        return new OrderCreatedEvent(
                UUID.randomUUID().toString(),
                "shop.orders.created", 1, Instant.now(),
                "test", "corr-1",
                orderId, customerId,
                List.of(new OrderItemPayload("SKU-1", "Producto", 1, total)),
                total, "EUR");
    }
}
```

> **Fíjate en el último test.** Verificar la idempotencia debería ser un test *rutinario*,
> igual que verificas el camino feliz. Si el módulo 11 te convenció de algo, que sea de esto.

### Probar el publisher con un mock

```java
package com.acme.shop.producer.messaging;

import com.acme.shop.producer.event.OrderCreatedEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class OrderEventPublisherTest {

    @Test
    void publicaConLaClaveCorrectaYLasCabeceras() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> template = mock(KafkaTemplate.class);

        ProducerRecord<String, Object> dummy = new ProducerRecord<>("t", "k", "v");
        RecordMetadata md = new RecordMetadata(new TopicPartition("t", 1), 0, 0, 0L, 0, 0);
        when(template.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(dummy, md)));

        OrderEventPublisher publisher =
                new OrderEventPublisher(template, "shop.orders.created.v1");

        OrderCreatedEvent event = new OrderCreatedEvent(
                "evt-1", "shop.orders.created", 1, Instant.now(),
                "test", "corr-1", "ORD-9", "CUST-1",
                List.of(), new BigDecimal("10.00"), "EUR");

        publisher.publishAsync(event);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, Object>> captor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(template).send(captor.capture());

        ProducerRecord<String, Object> sent = captor.getValue();

        // La clave DEBE ser el orderId: es lo que garantiza el orden
        assertThat(sent.key()).isEqualTo("ORD-9");
        assertThat(sent.topic()).isEqualTo("shop.orders.created.v1");
        assertThat(header(sent, "X-Event-Id")).isEqualTo("evt-1");
        assertThat(header(sent, "X-Correlation-Id")).isEqualTo("corr-1");
    }

    private String header(ProducerRecord<String, Object> record, String name) {
        var h = record.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }
}
```

---

## 15.2 Nivel 2 — `TopologyTestDriver` para Kafka Streams

La joya del testing en Kafka. Ejecuta una topología completa **sin broker, sin hilos, sin
esperas**, de forma totalmente determinista. Milisegundos por test.

**`order-analytics/src/test/java/com/acme/shop/analytics/OrderEnrichmentTopologyTest.java`**

```java
package com.acme.shop.analytics;

import com.acme.shop.analytics.model.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

class OrderEnrichmentTopologyTest {

    private static final String ORDERS = "shop.orders.created.v1";
    private static final String CUSTOMERS = "shop.customers.snapshot.v1";
    private static final String ENRICHED = "shop.orders.enriched.v1";

    private TopologyTestDriver driver;
    private TestInputTopic<String, OrderCreatedEvent> ordersIn;
    private TestInputTopic<String, CustomerSnapshot> customersIn;
    private TestOutputTopic<String, EnrichedOrder> enrichedOut;

    private Serde<OrderCreatedEvent> orderSerde;
    private Serde<CustomerSnapshot> customerSerde;
    private Serde<EnrichedOrder> enrichedSerde;

    @BeforeEach
    void setUp() {
        ObjectMapper mapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

        orderSerde = serde(OrderCreatedEvent.class, mapper);
        customerSerde = serde(CustomerSnapshot.class, mapper);
        enrichedSerde = serde(EnrichedOrder.class, mapper);

        StreamsBuilder builder = new StreamsBuilder();
        buildTopology(builder);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-enrichment");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");

        driver = new TopologyTestDriver(builder.build(), props);

        ordersIn = driver.createInputTopic(ORDERS,
                Serdes.String().serializer(), orderSerde.serializer());
        customersIn = driver.createInputTopic(CUSTOMERS,
                Serdes.String().serializer(), customerSerde.serializer());
        enrichedOut = driver.createOutputTopic(ENRICHED,
                Serdes.String().deserializer(), enrichedSerde.deserializer());
    }

    @AfterEach
    void tearDown() {
        if (driver != null) driver.close();
    }

    @Test
    @DisplayName("enriquece el pedido con los datos del cliente de la KTable")
    void enrichesWithCustomerData() {
        // Primero la tabla de referencia
        customersIn.pipeInput("CUST-1",
                new CustomerSnapshot("CUST-1", "Ana García", "ana@example.com", "GOLD", "ES"));

        // Luego el pedido
        ordersIn.pipeInput("ORD-1", anOrder("ORD-1", "CUST-1", new BigDecimal("250.00")));

        EnrichedOrder result = enrichedOut.readValue();

        assertThat(result.orderId()).isEqualTo("ORD-1");
        assertThat(result.customerName()).isEqualTo("Ana García");
        assertThat(result.customerTier()).isEqualTo("GOLD");
        assertThat(result.country()).isEqualTo("ES");
        assertThat(result.highValue()).isFalse();      // 250 < 500
    }

    @Test
    @DisplayName("marca como alto valor los pedidos >= 500")
    void marksHighValue() {
        customersIn.pipeInput("CUST-1",
                new CustomerSnapshot("CUST-1", "Ana", "a@e.com", "VIP", "ES"));
        ordersIn.pipeInput("ORD-2", anOrder("ORD-2", "CUST-1", new BigDecimal("750.00")));

        assertThat(enrichedOut.readValue().highValue()).isTrue();
    }

    @Test
    @DisplayName("leftJoin: sin cliente en la tabla, el pedido pasa igualmente")
    void leftJoinWithoutCustomer() {
        ordersIn.pipeInput("ORD-3", anOrder("ORD-3", "CUST-DESCONOCIDO", new BigDecimal("30.00")));

        EnrichedOrder result = enrichedOut.readValue();
        assertThat(result.customerName()).isEqualTo("DESCONOCIDO");
        assertThat(result.customerTier()).isEqualTo("UNKNOWN");
    }

    @Test
    @DisplayName("descarta pedidos con importe cero")
    void filtersZeroAmount() {
        ordersIn.pipeInput("ORD-4", anOrder("ORD-4", "CUST-1", BigDecimal.ZERO));
        assertThat(enrichedOut.isEmpty()).isTrue();
    }

    // ---------- helpers ----------

    private void buildTopology(StreamsBuilder builder) {
        KTable<String, CustomerSnapshot> customers = builder.table(
                CUSTOMERS, Consumed.with(Serdes.String(), customerSerde));

        builder.stream(ORDERS, Consumed.with(Serdes.String(), orderSerde))
                .filter((k, o) -> o != null && o.totalAmount() != null
                        && o.totalAmount().compareTo(BigDecimal.ZERO) > 0)
                .selectKey((k, o) -> o.customerId())
                .leftJoin(customers,
                        (order, customer) -> new EnrichedOrder(
                                order.orderId(), order.customerId(),
                                customer != null ? customer.name() : "DESCONOCIDO",
                                customer != null ? customer.tier() : "UNKNOWN",
                                customer != null ? customer.country() : "??",
                                order.totalAmount(), order.currency(), order.itemCount(),
                                order.totalAmount().compareTo(new BigDecimal("500.00")) >= 0,
                                order.occurredAt(), Instant.now()),
                        Joined.with(Serdes.String(), orderSerde, customerSerde))
                .to(ENRICHED, Produced.with(Serdes.String(), enrichedSerde));
    }

    private <T> Serde<T> serde(Class<T> type, ObjectMapper mapper) {
        JsonSerde<T> s = new JsonSerde<>(type, mapper);
        s.ignoreTypeHeaders();
        return s;
    }

    private OrderCreatedEvent anOrder(String orderId, String customerId, BigDecimal total) {
        return new OrderCreatedEvent(
                "evt-" + orderId, "shop.orders.created", 1, Instant.now(),
                "test", "corr", orderId, customerId,
                List.of(new OrderItemPayload("SKU-1", "P", 1, total)),
                total, "EUR");
    }
}
```

### Probar ventanas temporales

`TopologyTestDriver` te deja **controlar el tiempo**, lo que hace triviales tests que en un
broker real serían una pesadilla de `Thread.sleep`.

```java
@Test
@DisplayName("agrega la facturación por ventana de 1 minuto")
void aggregatesPerMinuteWindow() {
    Instant base = Instant.parse("2026-08-19T10:00:00Z");

    // Tres pedidos dentro de la misma ventana
    ordersIn.pipeInput("ORD-1", anOrder(new BigDecimal("100")), base);
    ordersIn.pipeInput("ORD-2", anOrder(new BigDecimal("200")), base.plusSeconds(20));
    ordersIn.pipeInput("ORD-3", anOrder(new BigDecimal("300")), base.plusSeconds(40));

    // Un evento en la ventana siguiente: cierra la anterior
    ordersIn.pipeInput("ORD-4", anOrder(new BigDecimal("50")), base.plusSeconds(75));

    // Avanzar el reloj para que expire el grace period
    driver.advanceWallClockTime(java.time.Duration.ofMinutes(2));

    var results = revenueOut.readKeyValuesToList();
    assertThat(results).isNotEmpty();
    assertThat(results.get(0).value).contains("600.00");   // 100+200+300
}
```

### Inspeccionar los state stores

```java
@Test
void aggregatesCustomerStats() {
    ordersIn.pipeInput("ORD-1", anOrder("ORD-1", "CUST-1", new BigDecimal("100.00")));
    ordersIn.pipeInput("ORD-2", anOrder("ORD-2", "CUST-1", new BigDecimal("200.00")));

    KeyValueStore<String, CustomerStats> store =
            driver.getKeyValueStore("customer-stats-store");

    CustomerStats stats = store.get("CUST-1");
    assertThat(stats.orderCount()).isEqualTo(2);
    assertThat(stats.totalSpent()).isEqualByComparingTo("300.00");
    assertThat(stats.averageOrderValue()).isEqualByComparingTo("150.00");
    assertThat(stats.maxOrderValue()).isEqualByComparingTo("200.00");
}
```

> **Si usas Kafka Streams, `TopologyTestDriver` debería cubrir la práctica totalidad de tu
> lógica.** Es rápido, determinista y no necesita infraestructura. No hay excusa para tener
> topologías sin tests.

---

## 15.3 Nivel 3 — `@EmbeddedKafka`

Un broker Kafka real dentro de la JVM del test. Más lento que los niveles anteriores, pero
sin necesidad de Docker.

**`order-consumer/src/test/java/com/acme/shop/consumer/OrderCreatedListenerIT.java`**

```java
package com.acme.shop.consumer;

import com.acme.shop.consumer.event.OrderCreatedEvent;
import com.acme.shop.consumer.event.OrderItemPayload;
import com.acme.shop.consumer.projection.OrderProjectionStore;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(properties = {
        "spring.kafka.consumer.auto-offset-reset=earliest",
        "spring.kafka.consumer.group-id=test-group-${random.uuid}",
        "app.listeners.retryable.enabled=false"
})
@EmbeddedKafka(
        partitions = 3,
        topics = { "shop.orders.created.v1", "shop.orders.created.v1.DLT" },
        bootstrapServersProperty = "spring.kafka.bootstrap-servers"
)
@DirtiesContext
class OrderCreatedListenerIT {

    @Autowired KafkaTemplate<String, Object> kafkaTemplate;
    @Autowired OrderProjectionStore store;

    @Test
    @DisplayName("un evento publicado acaba en la proyección")
    void consumesAndProjects() {
        OrderCreatedEvent event = anOrder("ORD-IT-1", "CUST-1", new BigDecimal("42.50"));

        kafkaTemplate.send("shop.orders.created.v1", event.orderId(), event);

        // NUNCA uses Thread.sleep en tests asíncronos: usa Awaitility
        await().atMost(Duration.ofSeconds(15))
               .pollInterval(Duration.ofMillis(200))
               .untilAsserted(() ->
                   assertThat(store.find("ORD-IT-1")).isPresent());

        assertThat(store.find("ORD-IT-1").orElseThrow().totalAmount())
                .isEqualByComparingTo("42.50");
    }

    @Test
    @DisplayName("un evento con error permanente NO llega a la proyección")
    void poisonGoesToDlt() {
        OrderCreatedEvent event = anOrder("ORD-IT-2", "CUST-POISON", new BigDecimal("10.00"));

        kafkaTemplate.send("shop.orders.created.v1", event.orderId(), event);

        // El evento se descarta hacia el DLT: la proyección nunca lo ve
        await().during(Duration.ofSeconds(3))
               .atMost(Duration.ofSeconds(10))
               .untilAsserted(() -> assertThat(store.find("ORD-IT-2")).isEmpty());
    }

    private OrderCreatedEvent anOrder(String orderId, String customerId, BigDecimal total) {
        return new OrderCreatedEvent(
                UUID.randomUUID().toString(), "shop.orders.created", 1, Instant.now(),
                "test", "corr", orderId, customerId,
                List.of(new OrderItemPayload("SKU-1", "P", 1, total)), total, "EUR");
    }
}
```

### Verificar que un registro llega al DLT

```java
@Test
@DisplayName("el evento fallido acaba en el DLT con las cabeceras de diagnóstico")
void verifyDltContent() {
    Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
            "dlt-verifier", "false", embeddedKafka);
    consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
            ByteArrayDeserializer.class);

    try (Consumer<String, byte[]> consumer =
                 new DefaultKafkaConsumerFactory<String, byte[]>(consumerProps).createConsumer()) {

        embeddedKafka.consumeFromAnEmbeddedTopic(consumer, "shop.orders.created.v1.DLT");

        kafkaTemplate.send("shop.orders.created.v1", "ORD-DLT",
                anOrder("ORD-DLT", "CUST-POISON", new BigDecimal("10.00")));

        ConsumerRecord<String, byte[]> dltRecord =
                KafkaTestUtils.getSingleRecord(consumer, "shop.orders.created.v1.DLT",
                        Duration.ofSeconds(20));

        assertThat(dltRecord.key()).isEqualTo("ORD-DLT");
        assertThat(header(dltRecord, KafkaHeaders.DLT_ORIGINAL_TOPIC))
                .isEqualTo("shop.orders.created.v1");
        assertThat(header(dltRecord, KafkaHeaders.DLT_EXCEPTION_FQCN))
                .contains("InvalidOrderException");
    }
}
```

### Contar reintentos

```java
@TestConfiguration
static class RetryCountingConfig {

    static final AtomicInteger attempts = new AtomicInteger();

    @Bean
    @Primary
    OrderProcessingService countingService(OrderProjectionStore store) {
        return new OrderProcessingService(store) {
            @Override
            public void process(OrderCreatedEvent e, int partition, long offset) {
                attempts.incrementAndGet();
                super.process(e, partition, offset);
            }
        };
    }
}

@Test
void retriesConfiguredNumberOfTimes() {
    RetryCountingConfig.attempts.set(0);

    kafkaTemplate.send("shop.orders.created.v1", "ORD-R",
            anOrder("ORD-R", "CUST-FAIL", new BigDecimal("10.00")));

    // 1 intento original + 4 reintentos = 5
    await().atMost(Duration.ofSeconds(45))
           .untilAsserted(() -> assertThat(RetryCountingConfig.attempts.get()).isEqualTo(5));
}
```

---

## 15.4 Nivel 4 — Testcontainers

Kafka real, en Docker, con la versión exacta de producción. Es lo más fiel, y lo más lento.

**`order-consumer/src/test/java/com/acme/shop/consumer/KafkaTestcontainersIT.java`**

```java
package com.acme.shop.consumer;

import com.acme.shop.consumer.event.OrderCreatedEvent;
import com.acme.shop.consumer.event.OrderItemPayload;
import com.acme.shop.consumer.projection.OrderProjectionStore;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@Testcontainers
class KafkaTestcontainersIT {

    /**
     * @ServiceConnection (Spring Boot 3.1+) configura automáticamente
     * spring.kafka.bootstrap-servers. Sin él haría falta @DynamicPropertySource.
     *
     * org.testcontainers.kafka.KafkaContainer usa la imagen oficial apache/kafka
     * en modo KRaft: la misma que en el docker-compose del módulo 05.
     */
    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("apache/kafka:4.2.0"));

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.consumer.auto-offset-reset", () -> "earliest");
        registry.add("spring.kafka.consumer.group-id", () -> "tc-group-" + UUID.randomUUID());
    }

    @Autowired KafkaTemplate<String, Object> kafkaTemplate;
    @Autowired OrderProjectionStore store;

    @Test
    void endToEndConKafkaReal() {
        OrderCreatedEvent event = new OrderCreatedEvent(
                UUID.randomUUID().toString(), "shop.orders.created", 1, Instant.now(),
                "test", "corr", "ORD-TC-1", "CUST-1",
                List.of(new OrderItemPayload("SKU-1", "P", 1, new BigDecimal("99.99"))),
                new BigDecimal("99.99"), "EUR");

        kafkaTemplate.send("shop.orders.created.v1", event.orderId(), event);

        await().atMost(Duration.ofSeconds(30))
               .untilAsserted(() -> assertThat(store.find("ORD-TC-1")).isPresent());
    }
}
```

### Reutilizar el contenedor entre tests

Arrancar Kafka una vez por clase de test es lo que hace que la suite tarde diez minutos.
Con un contenedor `static` compartido por herencia se arranca una sola vez:

```java
package com.acme.shop.consumer;

import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

public abstract class AbstractKafkaIT {

    @ServiceConnection
    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:4.2.0"))
                    .withReuse(true);          // requiere testcontainers.reuse.enable=true

    static {
        KAFKA.start();     // se arranca una sola vez para toda la JVM de test
    }
}
```

```properties
# ~/.testcontainers.properties
testcontainers.reuse.enable=true
```

### Testcontainers con Schema Registry

```java
static Network network = Network.newNetwork();

@Container
static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:4.2.0"))
        .withNetwork(network)
        .withNetworkAliases("kafka");

@Container
static GenericContainer<?> schemaRegistry =
        new GenericContainer<>(DockerImageName.parse("confluentinc/cp-schema-registry:8.0.0"))
                .withNetwork(network)
                .withExposedPorts(8081)
                .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:9093")
                .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
                .dependsOn(kafka);

@DynamicPropertySource
static void props(DynamicPropertyRegistry registry) {
    registry.add("spring.kafka.producer.properties.schema.registry.url",
            () -> "http://" + schemaRegistry.getHost() + ":" + schemaRegistry.getMappedPort(8081));
}
```

---

## 15.5 Tests de contrato

Verifica que el JSON que emites es el que el consumidor espera, **sin desplegar ninguno de
los dos**.

```java
package com.acme.shop.producer.event;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class OrderCreatedEventContractTest {

    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new com.fasterxml.jackson.datatype.jsr310.JavaTimeModule())
            .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @Test
    void elContratoNoHaCambiado() throws Exception {
        OrderCreatedEvent event = new OrderCreatedEvent(
                "evt-1", "shop.orders.created", 1,
                Instant.parse("2026-08-19T14:32:11.482Z"),
                "order-producer@1.0.0", "corr-1",
                "ORD-1", "CUST-1",
                List.of(new OrderItemPayload("SKU-1", "Teclado", 2, new BigDecimal("49.95"))),
                new BigDecimal("99.90"), "EUR");

        JsonNode json = mapper.valueToTree(event);

        // Campos que los consumidores DEPENDEN de que existan.
        // Si este test falla, has roto un contrato público.
        assertThat(json.has("eventId")).isTrue();
        assertThat(json.has("eventType")).isTrue();
        assertThat(json.has("eventVersion")).isTrue();
        assertThat(json.has("occurredAt")).isTrue();
        assertThat(json.has("orderId")).isTrue();
        assertThat(json.has("customerId")).isTrue();
        assertThat(json.has("totalAmount")).isTrue();
        assertThat(json.has("currency")).isTrue();
        assertThat(json.has("items")).isTrue();

        // Formatos que no pueden cambiar
        assertThat(json.get("occurredAt").asText()).isEqualTo("2026-08-19T14:32:11.482Z");
        assertThat(json.get("totalAmount").isNumber()).isTrue();
        assertThat(json.get("items").get(0).has("sku")).isTrue();
    }

    @Test
    void elConsumidorToleraCamposNuevos() throws Exception {
        // Simula que el productor ha añadido un campo que este consumidor no conoce
        String futureJson = """
                {
                  "eventId":"evt-1","eventType":"shop.orders.created","eventVersion":2,
                  "occurredAt":"2026-08-19T14:32:11.482Z",
                  "orderId":"ORD-1","customerId":"CUST-1",
                  "totalAmount":99.90,"currency":"EUR","items":[],
                  "discountCode":"BLACKFRIDAY",
                  "loyaltyPointsEarned":150
                }""";

        // No debe lanzar: @JsonIgnoreProperties(ignoreUnknown = true) hace su trabajo
        OrderCreatedEvent event = mapper.readValue(futureJson, OrderCreatedEvent.class);
        assertThat(event.orderId()).isEqualTo("ORD-1");
    }
}
```

Ese segundo test es la mitad del contrato de compatibilidad hacia atrás del módulo 08,
convertido en algo que falla en CI.

Para contratos entre equipos de verdad, **Spring Cloud Contract** o **Pact** llevan esta
idea al siguiente nivel: el consumidor declara qué espera y el productor lo verifica en su
propio pipeline.

---

## 15.6 Errores comunes en tests de Kafka

**`Thread.sleep(5000)`.** Lento y frágil a la vez: demasiado corto en CI cargado,
demasiado largo en local. Usa **Awaitility** siempre.

**Compartir `group.id` entre tests.** Los offsets se arrastran y un test ve los mensajes
del anterior. Genera un `group.id` único por test.

**No usar `auto-offset-reset=earliest` en tests.** Publicas antes de que el consumidor se
haya suscrito, y con `latest` no ve nada. Fallo intermitente garantizado.

**No esperar a la asignación de particiones.** El consumidor tarda en unirse al grupo. Si
publicas inmediatamente, el mensaje puede perderse desde el punto de vista del test:

```java
ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());
```

**Tests que dependen del orden entre particiones.** Con 3 particiones no hay orden global.
Si tu test asume que llegan en orden, es frágil por diseño.

**Olvidar `@DirtiesContext`.** El contexto de Spring se cachea entre clases de test, y los
consumidores del test anterior siguen vivos consumiendo tus mensajes.

**No cerrar el `TopologyTestDriver`.** Deja el directorio de estado y el siguiente test
falla con `LockException`. Siempre `@AfterEach`.

---

## 15.7 Estrategia recomendada

```
Lógica de negocio           → unitario, sin Kafka          (muchos, milisegundos)
Topologías Kafka Streams    → TopologyTestDriver           (muchos, milisegundos)
Serialización y contratos   → unitario con ObjectMapper    (unos cuantos)
Listener + error handling   → @EmbeddedKafka               (pocos, segundos)
Flujo completo crítico      → Testcontainers               (2-3, decenas de segundos)
```

Objetivo práctico: la suite completa por debajo de 2 minutos. Si tarda más, tienes
demasiados tests en los niveles 3 y 4, y probablemente lógica de negocio que deberías haber
extraído del listener.

---

## Puntos clave del módulo

1. Separa la lógica del listener: lo que se puede probar sin Kafka, se prueba sin Kafka.
2. `TopologyTestDriver` es rápido, determinista y controla el tiempo. Con Streams no hay
   excusa para no tener tests.
3. **Awaitility, nunca `Thread.sleep`.**
4. `group.id` único por test y `auto-offset-reset=earliest`. Los dos.
5. Testear reintentos, DLT e **idempotencia** debería ser rutinario, no excepcional.
6. Testcontainers da la máxima fidelidad; reutiliza el contenedor o tu CI se hará eterno.
7. Un test de contrato que verifica "el consumidor tolera campos nuevos" evita un incidente
   real.

---

[← 14 Observabilidad](14-observabilidad-tuning.md) · [Índice](README.md) · [Siguiente: Checklist de producción →](16-checklist-produccion.md)
