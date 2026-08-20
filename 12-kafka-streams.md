# 12 — Proyecto 3: `order-analytics` con Kafka Streams

[← 11 Idempotencia y EOS](11-idempotencia-transacciones-eos.md) · [Índice](README.md) · [Siguiente: Avro y Schema Registry →](13-avro-y-schema-registry.md)

---

Tercer proyecto: procesamiento de streams con estado. Enriquecemos pedidos, agregamos
métricas por cliente y detectamos patrones sospechosos en ventanas de tiempo.

**Puerto:** 8083 · **`application.id`:** `order-analytics`

---

## 12.1 Qué es Kafka Streams y cuándo usarlo

Kafka Streams es **una librería Java**, no un clúster. Tu aplicación Spring Boot es el
motor de procesamiento. No hay job manager, ni cluster de workers, ni submit de jobs: es un
JAR que despliegas como cualquier otro servicio.

| | Consumer API | Kafka Streams | Flink / Spark Streaming |
|---|---|---|---|
| Despliegue | tu app | **tu app** | clúster aparte |
| Estado | tuyo | RocksDB local + changelog en Kafka | gestionado por el clúster |
| Ventanas temporales | a mano | **nativas** | nativas |
| Joins entre streams | a mano | **nativos** | nativos |
| Exactly-once | manual | **una línea** | sí |
| Escalado | añadir instancias | añadir instancias | añadir workers |
| Fuentes/destinos | solo Kafka | **solo Kafka** | muchos |
| Curva | baja | media | alta |

**Usa Kafka Streams cuando:** entrada y salida son Kafka, necesitas estado/agregaciones/
ventanas/joins, y quieres desplegar como un microservicio más.

**No lo uses cuando:** necesitas leer de fuentes que no son Kafka, tu procesamiento es
sin estado y trivial (la Consumer API es más simple), o necesitas SQL ad-hoc sobre los
streams (ksqlDB o Flink SQL encajan mejor).

### La dualidad stream ↔ tabla

Es la idea que hace falta interiorizar:

```
STREAM: secuencia de cambios (KStream)
  ("A", 1) → ("B", 2) → ("A", 3) → ("B", 5)

TABLE: estado actual por clave (KTable)
  A → 3
  B → 5
```

Una tabla es la agregación (el `fold`) de un stream. Un stream es el changelog de una
tabla. Se convierten mutuamente y esa conversión es todo el trabajo de Streams.

```mermaid
flowchart LR
    KS["KStream<br/>secuencia de hechos"] -- "groupByKey().aggregate()" --> KT["KTable<br/>último valor por clave"]
    KT -- "toStream()" --> KS
    KT -.-> CH[("topic compactado<br/>changelog")]
```

| Abstracción | Semántica | Se materializa de |
|---|---|---|
| `KStream<K,V>` | flujo de hechos independientes | topic normal |
| `KTable<K,V>` | último valor por clave, **particionada** | topic compactado |
| `GlobalKTable<K,V>` | último valor por clave, **replicada entera en cada instancia** | topic compactado |

`KTable` vs `GlobalKTable`: la `KTable` se reparte entre instancias (cada una tiene su
trozo) y para hacer join necesita co-particionado. La `GlobalKTable` la tiene entera cada
instancia — permite join por cualquier campo, sin co-particionado, a cambio de memoria y
disco. Úsala solo con conjuntos de datos pequeños y de referencia (países, tarifas,
catálogo).

---

## 12.2 Árbol de archivos

```
order-analytics/
├── pom.xml
└── src
    ├── main
    │   ├── java/com/acme/shop/analytics
    │   │   ├── OrderAnalyticsApplication.java
    │   │   ├── config
    │   │   │   ├── SerdeConfig.java
    │   │   │   └── StreamsErrorConfig.java
    │   │   ├── model
    │   │   │   ├── OrderCreatedEvent.java
    │   │   │   ├── OrderItemPayload.java
    │   │   │   ├── PaymentAuthorizedEvent.java
    │   │   │   ├── CustomerSnapshot.java
    │   │   │   ├── EnrichedOrder.java
    │   │   │   ├── CustomerStats.java
    │   │   │   └── FraudAlert.java
    │   │   ├── topology
    │   │   │   ├── OrderEnrichmentTopology.java
    │   │   │   ├── CustomerAggregationTopology.java
    │   │   │   ├── WindowedRevenueTopology.java
    │   │   │   └── FraudDetectionTopology.java
    │   │   └── web
    │   │       ├── InteractiveQueryController.java
    │   │       └── TopologyController.java
    │   └── resources
    │       └── application.yml
    └── test
        └── java/com/acme/shop/analytics
            └── OrderEnrichmentTopologyTest.java     (módulo 15)
```

```bash
cd kafka-lab
mkdir -p order-analytics/src/main/java/com/acme/shop/analytics/{config,model,topology,web}
mkdir -p order-analytics/src/main/resources
mkdir -p order-analytics/src/test/java/com/acme/shop/analytics
```

### Topics necesarios

La topología completa que vamos a construir, de un vistazo:

```mermaid
flowchart LR
    O[["shop.orders.created.v1"]]
    C[["shop.customers.snapshot.v1<br/>compactado"]]
    PAY[["shop.payments.authorized.v1"]]

    C --> KT["KTable de clientes"]
    O --> F["filter + selectKey<br/>por customerId"]
    F --> J["leftJoin"]
    KT --> J
    J --> E[["shop.orders.enriched.v1"]]
    J --> SP{"split / branch"}
    SP -- "importe >= 500" --> HV[["shop.orders.high-value.v1"]]
    SP -- "resto" --> ST[["shop.orders.standard.v1"]]

    O --> AGG["groupBy + aggregate<br/>state store"]
    AGG --> CS[["shop.analytics.customer-stats.v1"]]
    AGG --> IQ["Consultas interactivas<br/>GET /api/analytics"]

    O --> W["windowedBy 1 min + suppress"]
    W --> REV[["shop.analytics.revenue-per-minute.v1"]]

    O --> FR["count por ventana de 2 min"]
    FR -- "más de 5 pedidos" --> AL[["shop.alerts.fraud.v1"]]

    O --> JW["join con ventana de 5 min"]
    PAY --> JW
```

```bash
kt --create --topic shop.orders.enriched.v1 --partitions 3 --replication-factor 1
kt --create --topic shop.customers.snapshot.v1 --partitions 3 --replication-factor 1 \
   --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.01
kt --create --topic shop.analytics.customer-stats.v1 --partitions 3 --replication-factor 1 \
   --config cleanup.policy=compact
kt --create --topic shop.analytics.revenue-per-minute.v1 --partitions 3 --replication-factor 1
kt --create --topic shop.alerts.fraud.v1 --partitions 3 --replication-factor 1
kt --create --topic shop.orders.high-value.v1 --partitions 3 --replication-factor 1
kt --create --topic shop.orders.standard.v1 --partitions 3 --replication-factor 1
```

---

## 12.3 `pom.xml`

**`order-analytics/pom.xml`**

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
    <artifactId>order-analytics</artifactId>
    <version>1.0.0</version>
    <name>order-analytics</name>
    <description>Procesamiento de streams de pedidos con Kafka Streams</description>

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
        <!-- La librería de Kafka Streams. La versión la fija el BOM de Boot -->
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-streams</artifactId>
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
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka-test</artifactId>
            <scope>test</scope>
        </dependency>
        <!-- TopologyTestDriver: tests de topologías sin broker (módulo 15) -->
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-streams-test-utils</artifactId>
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

> **Nota de versiones.** La versión de `kafka-streams` y `kafka-clients` viene del BOM de
> Spring Boot 3.5 (línea 3.9.x), no del broker. Un cliente 3.9 habla perfectamente con un
> broker 4.2 — Kafka mantiene compatibilidad bidireccional amplia. Si necesitas alguna
> característica de cliente de la 4.x, puedes forzar `<kafka.version>4.2.0</kafka.version>`
> en `<properties>`, pero verifica la matriz de compatibilidad de spring-kafka antes.

---

## 12.4 `application.yml`

**`order-analytics/src/main/resources/application.yml`**

```yaml
server:
  port: 8083

spring:
  application:
    name: order-analytics

  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}

    streams:
      # application.id ES el group.id, el prefijo de los topics internos y la
      # identidad del directorio de estado. CAMBIARLO = empezar de cero.
      application-id: order-analytics
      # Cada instancia necesita un directorio de estado propio
      state-dir: ${STREAMS_STATE_DIR:/tmp/kafka-streams/order-analytics}

      properties:
        # Exactly-once real: dentro de Kafka, funciona de verdad (módulo 11)
        processing.guarantee: exactly_once_v2

        # Hilos de procesamiento. Techo útil = nº de particiones de la entrada.
        num.stream.threads: 3

        # Réplicas en espera: recuperación rápida si cae una instancia
        num.standby.replicas: 1

        # Topics internos (repartition, changelog). Con 1 broker debe ser 1.
        replication.factor: 1

        # Cada cuánto se commitean offsets y se hace flush del estado.
        # Con EOS el default es 100ms; subirlo mejora el throughput y empeora
        # la latencia de las agregaciones.
        commit.interval.ms: 100

        # Buffer de deduplicación de la caché de state stores: menos escrituras
        # aguas abajo, más latencia. 0 = emitir cada actualización (útil en dev).
        statestore.cache.max.bytes: 10485760

        # Serdes por defecto (los concretos se pasan explícitamente en la topología)
        default.key.serde: org.apache.kafka.common.serialization.Serdes$StringSerde

        # Tolerancia a registros corruptos: se descartan en lugar de tumbar la app
        default.deserialization.exception.handler: org.apache.kafka.streams.errors.LogAndContinueExceptionHandler

        # Marca temporal por defecto = la del registro (tiempo de EVENTO).
        # No la sobrescribimos: es lo correcto para agregaciones reproducibles.
        # Si quisieras tiempo de ingesta, aquí pondrías:
        #   default.timestamp.extractor: org.apache.kafka.streams.processor.WallclockTimestampExtractor

management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus,kafkastreams
  endpoint:
    health:
      show-details: always
  health:
    kafkastreams:
      enabled: true

app:
  topics:
    orders-created: shop.orders.created.v1
    payments-authorized: shop.payments.authorized.v1
    customers-snapshot: shop.customers.snapshot.v1
    orders-enriched: shop.orders.enriched.v1
    customer-stats: shop.analytics.customer-stats.v1
    revenue-per-minute: shop.analytics.revenue-per-minute.v1
    fraud-alerts: shop.alerts.fraud.v1
    orders-high-value: shop.orders.high-value.v1
    orders-standard: shop.orders.standard.v1

logging:
  level:
    com.acme.shop: DEBUG
    org.apache.kafka.streams: INFO
```

> **⚠️ `application.id` es sagrado.** Determina el `group.id`, el nombre de los topics
> internos (`order-analytics-<store>-changelog`, `-repartition`) y el directorio local de
> estado. Cambiarlo equivale a desplegar una aplicación nueva que reprocesa desde el
> principio. En producción, nunca lo cambies como "solución" a un problema.

> **⚠️ `state-dir` en Kubernetes.** El estado de RocksDB debe vivir en un volumen
> persistente. Si usas `emptyDir`, cada reinicio de pod reconstruye todo el estado desde
> los topics changelog, lo que con estados grandes puede tardar mucho. `StatefulSet` +
> `PersistentVolumeClaim`.

---

## 12.5 Modelos

**`.../analytics/model/OrderItemPayload.java`**

```java
package com.acme.shop.analytics.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.math.BigDecimal;

@JsonIgnoreProperties(ignoreUnknown = true)
public record OrderItemPayload(String sku, String name, int quantity, BigDecimal unitPrice) {}
```

**`.../analytics/model/OrderCreatedEvent.java`**

```java
package com.acme.shop.analytics.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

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
) {
    public int itemCount() {
        return items == null ? 0 : items.stream().mapToInt(OrderItemPayload::quantity).sum();
    }
}
```

**`.../analytics/model/PaymentAuthorizedEvent.java`**

```java
package com.acme.shop.analytics.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.math.BigDecimal;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public record PaymentAuthorizedEvent(
        String eventId,
        String orderId,
        String customerId,
        BigDecimal amount,
        String paymentMethod,
        String authorizationCode,
        Instant occurredAt
) {}
```

**`.../analytics/model/CustomerSnapshot.java`**

```java
package com.acme.shop.analytics.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record CustomerSnapshot(
        String customerId,
        String name,
        String email,
        String tier,        // BRONZE | SILVER | GOLD | VIP
        String country
) {}
```

**`.../analytics/model/EnrichedOrder.java`**

```java
package com.acme.shop.analytics.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.math.BigDecimal;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public record EnrichedOrder(
        String orderId,
        String customerId,
        String customerName,
        String customerTier,
        String country,
        BigDecimal totalAmount,
        String currency,
        int itemCount,
        boolean highValue,
        Instant occurredAt,
        Instant enrichedAt
) {}
```

**`.../analytics/model/CustomerStats.java`**

```java
package com.acme.shop.analytics.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.math.BigDecimal;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public record CustomerStats(
        String customerId,
        long orderCount,
        BigDecimal totalSpent,
        BigDecimal averageOrderValue,
        BigDecimal maxOrderValue,
        Instant firstOrderAt,
        Instant lastOrderAt
) {

    public static CustomerStats empty(String customerId) {
        return new CustomerStats(customerId, 0, BigDecimal.ZERO, BigDecimal.ZERO,
                BigDecimal.ZERO, null, null);
    }

    /** Función de agregación: estado anterior + evento nuevo → estado nuevo. */
    public CustomerStats add(OrderCreatedEvent order) {
        long newCount = orderCount + 1;
        BigDecimal newTotal = totalSpent.add(order.totalAmount());
        BigDecimal newAvg = newTotal.divide(BigDecimal.valueOf(newCount), 2, java.math.RoundingMode.HALF_UP);
        BigDecimal newMax = order.totalAmount().max(maxOrderValue);

        return new CustomerStats(
                customerId,
                newCount,
                newTotal,
                newAvg,
                newMax,
                firstOrderAt == null ? order.occurredAt() : firstOrderAt,
                order.occurredAt()
        );
    }
}
```

**`.../analytics/model/FraudAlert.java`**

```java
package com.acme.shop.analytics.model;

import java.math.BigDecimal;
import java.time.Instant;

public record FraudAlert(
        String customerId,
        String reason,
        long orderCount,
        BigDecimal totalAmount,
        Instant windowStart,
        Instant windowEnd,
        Instant detectedAt
) {}
```

---

## 12.6 Serdes

**`.../analytics/config/SerdeConfig.java`**

```java
package com.acme.shop.analytics.config;

import com.acme.shop.analytics.model.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serde;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;

@Configuration
public class SerdeConfig {

    /**
     * JsonSerde con el ObjectMapper de Spring: hereda la configuración de fechas
     * (ISO-8601) y la tolerancia a campos desconocidos.
     *
     * ignoreTypeHeaders() es importante: el productor no envía __TypeId__ y no
     * queremos que Streams intente usarlo (módulo 08).
     */
    private <T> Serde<T> jsonSerde(Class<T> type, ObjectMapper mapper) {
        JsonSerde<T> serde = new JsonSerde<>(type, mapper);
        serde.ignoreTypeHeaders();
        return serde;
    }

    @Bean Serde<OrderCreatedEvent> orderCreatedSerde(ObjectMapper m) { return jsonSerde(OrderCreatedEvent.class, m); }
    @Bean Serde<PaymentAuthorizedEvent> paymentAuthorizedSerde(ObjectMapper m) { return jsonSerde(PaymentAuthorizedEvent.class, m); }
    @Bean Serde<CustomerSnapshot> customerSnapshotSerde(ObjectMapper m) { return jsonSerde(CustomerSnapshot.class, m); }
    @Bean Serde<EnrichedOrder> enrichedOrderSerde(ObjectMapper m) { return jsonSerde(EnrichedOrder.class, m); }
    @Bean Serde<CustomerStats> customerStatsSerde(ObjectMapper m) { return jsonSerde(CustomerStats.class, m); }
    @Bean Serde<FraudAlert> fraudAlertSerde(ObjectMapper m) { return jsonSerde(FraudAlert.class, m); }
}
```

---

## 12.7 Topología 1: transformaciones sin estado y enriquecimiento

**`.../analytics/topology/OrderEnrichmentTopology.java`**

```java
package com.acme.shop.analytics.topology;

import com.acme.shop.analytics.model.CustomerSnapshot;
import com.acme.shop.analytics.model.EnrichedOrder;
import com.acme.shop.analytics.model.OrderCreatedEvent;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.math.BigDecimal;
import java.time.Instant;

@Configuration
public class OrderEnrichmentTopology {

    private static final Logger log = LoggerFactory.getLogger(OrderEnrichmentTopology.class);
    private static final BigDecimal HIGH_VALUE_THRESHOLD = new BigDecimal("500.00");

    @Bean
    KStream<String, EnrichedOrder> orderEnrichmentStream(
            StreamsBuilder builder,
            Serde<OrderCreatedEvent> orderSerde,
            Serde<CustomerSnapshot> customerSerde,
            Serde<EnrichedOrder> enrichedSerde,
            @Value("${app.topics.orders-created}") String ordersTopic,
            @Value("${app.topics.customers-snapshot}") String customersTopic,
            @Value("${app.topics.orders-enriched}") String enrichedTopic,
            @Value("${app.topics.orders-high-value}") String highValueTopic,
            @Value("${app.topics.orders-standard}") String standardTopic) {

        // ---------- FUENTES ----------

        // Topic compactado → tabla de referencia con el último estado de cada cliente
        KTable<String, CustomerSnapshot> customers = builder.table(
                customersTopic,
                Consumed.with(Serdes.String(), customerSerde),
                Materialized.<String, CustomerSnapshot, org.apache.kafka.streams.state.KeyValueStore<org.apache.kafka.common.utils.Bytes, byte[]>>as("customers-store")
                        .withKeySerde(Serdes.String())
                        .withValueSerde(customerSerde));

        KStream<String, OrderCreatedEvent> orders = builder.stream(
                ordersTopic, Consumed.with(Serdes.String(), orderSerde));

        // ---------- OPERACIONES SIN ESTADO ----------

        KStream<String, OrderCreatedEvent> validOrders = orders
                // peek: efecto lateral sin modificar el stream. Ideal para logs y métricas.
                .peek((key, value) -> log.debug("→ pedido {} entra en la topología", key))

                // filter: descarta lo que no cumple
                .filter((key, order) -> order != null
                        && order.totalAmount() != null
                        && order.totalAmount().compareTo(BigDecimal.ZERO) > 0)

                // filterNot: la negación, más legible que negar el predicado
                .filterNot((key, order) -> "TEST".equals(order.currency()));

        // selectKey: re-clave el stream. ¡Provoca REPARTICIÓN! (ver nota abajo)
        KStream<String, OrderCreatedEvent> byCustomer = validOrders
                .selectKey((key, order) -> order.customerId());

        // ---------- JOIN stream-tabla ----------
        // Cada pedido se enriquece con el estado ACTUAL del cliente en la KTable.
        // El join es no-simétrico: solo se dispara cuando llega un registro del stream.
        KStream<String, EnrichedOrder> enriched = byCustomer.leftJoin(
                customers,
                (order, customer) -> new EnrichedOrder(
                        order.orderId(),
                        order.customerId(),
                        customer != null ? customer.name() : "DESCONOCIDO",
                        customer != null ? customer.tier() : "UNKNOWN",
                        customer != null ? customer.country() : "??",
                        order.totalAmount(),
                        order.currency(),
                        order.itemCount(),
                        order.totalAmount().compareTo(HIGH_VALUE_THRESHOLD) >= 0,
                        order.occurredAt(),
                        Instant.now()
                ),
                Joined.with(Serdes.String(), orderSerde, customerSerde));

        // ---------- SALIDA ----------
        enriched.to(enrichedTopic, Produced.with(Serdes.String(), enrichedSerde));

        // ---------- BRANCHING: dividir el stream en varias ramas ----------
        enriched.split(Named.as("orders-"))
                .branch((key, order) -> order.highValue(),
                        Branched.withConsumer(ks -> ks
                                .peek((k, v) -> log.info("Pedido de alto valor: {} ({})", v.orderId(), v.totalAmount()))
                                .to(highValueTopic, Produced.with(Serdes.String(), enrichedSerde)),
                                "high-value"))
                .defaultBranch(
                        Branched.withConsumer(ks -> ks
                                .to(standardTopic, Produced.with(Serdes.String(), enrichedSerde)),
                                "standard"));

        return enriched;
    }
}
```

### La repartición: el coste que hay que conocer

`selectKey`, `map`, `groupBy` y `flatMap` **cambian la clave**. Kafka Streams marca
entonces el stream como "necesita repartición": antes de cualquier operación con estado,
escribe los datos en un **topic interno de repartición** (`order-analytics-...-repartition`)
para garantizar que todos los registros de una clave acaben en la misma instancia.

Consecuencias: escritura + lectura extra en Kafka, latencia añadida y un topic interno más
que gestionar.

**Optimizaciones:**

- `mapValues` / `flatMapValues` en lugar de `map` / `flatMap` cuando no cambias la clave.
  Streams sabe que no hace falta repartir.
- Si vas a agrupar por una clave, considera que el **productor** ya publique con esa clave.
- `groupByKey()` (sin repartición) en lugar de `groupBy()` (con repartición) cuando la
  clave ya es la correcta.

---

## 12.8 Topología 2: agregaciones con estado

**`.../analytics/topology/CustomerAggregationTopology.java`**

```java
package com.acme.shop.analytics.topology;

import com.acme.shop.analytics.model.CustomerStats;
import com.acme.shop.analytics.model.OrderCreatedEvent;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class CustomerAggregationTopology {

    public static final String CUSTOMER_STATS_STORE = "customer-stats-store";

    @Bean
    KTable<String, CustomerStats> customerStatsTable(
            StreamsBuilder builder,
            Serde<OrderCreatedEvent> orderSerde,
            Serde<CustomerStats> statsSerde,
            @Value("${app.topics.orders-created}") String ordersTopic,
            @Value("${app.topics.customer-stats}") String statsTopic) {

        KTable<String, CustomerStats> stats = builder
                .stream(ordersTopic, Consumed.with(Serdes.String(), orderSerde))
                .filter((k, v) -> v != null && v.customerId() != null)

                // groupBy cambia la clave → repartición. Si el productor ya
                // publicara con customerId, usaríamos groupByKey() y nos la
                // ahorraríamos.
                .groupBy((key, order) -> order.customerId(),
                        Grouped.with(Serdes.String(), orderSerde))

                // aggregate: (inicializador, agregador, materialización)
                .aggregate(
                        () -> CustomerStats.empty("unknown"),
                        (customerId, order, current) -> {
                            CustomerStats base = current.orderCount() == 0
                                    ? CustomerStats.empty(customerId)
                                    : current;
                            return base.add(order);
                        },
                        Materialized.<String, CustomerStats, KeyValueStore<Bytes, byte[]>>as(CUSTOMER_STATS_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(statsSerde)
                );

        // toStream(): convertir la tabla en el stream de sus cambios
        stats.toStream().to(statsTopic, Produced.with(Serdes.String(), statsSerde));

        return stats;
    }

    /**
     * Variantes de agregación, para referencia:
     *
     *   .count(Materialized.as("order-count-store"))
     *      → KTable<String, Long>
     *
     *   .reduce((v1, v2) -> v2, Materialized.as("last-order-store"))
     *      → mismo tipo de entrada y salida; útil para "último valor"
     *
     *   .aggregate(initializer, adder, subtractor, Materialized.as(...))
     *      → la variante de 3 funciones se usa al agregar sobre una KTable:
     *        el "subtractor" retira el valor antiguo cuando una clave se actualiza.
     */
}
```

### Dónde vive el estado

```mermaid
flowchart TB
    subgraph INST["Instancia de la aplicación"]
        RDB[("RocksDB local · state-dir<br/>customer-stats-store")]
    end
    RDB -- "replica cada cambio" --> CH[["Kafka<br/>order-analytics-customer-stats-store-changelog<br/>topic COMPACTADO, creado automáticamente"]]
    CH -. "si la instancia muere, otra<br/>reconstruye el estado desde aquí" .-> RDB
```

Si la instancia muere, otra reconstruye el estado leyendo ese changelog. **El estado nunca
se pierde**, aunque reconstruirlo lleva tiempo — de ahí `num.standby.replicas: 1`, que
mantiene una copia caliente en otra instancia y reduce la recuperación de minutos a
segundos.

---

## 12.9 Topología 3: ventanas temporales

**`.../analytics/topology/WindowedRevenueTopology.java`**

```java
package com.acme.shop.analytics.topology;

import com.acme.shop.analytics.model.OrderCreatedEvent;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

@Configuration
public class WindowedRevenueTopology {

    private static final Logger log = LoggerFactory.getLogger(WindowedRevenueTopology.class);
    public static final String REVENUE_WINDOW_STORE = "revenue-per-minute-store";

    @Bean
    KStream<String, String> revenuePerMinute(
            StreamsBuilder builder,
            Serde<OrderCreatedEvent> orderSerde,
            @Value("${app.topics.orders-created}") String ordersTopic,
            @Value("${app.topics.revenue-per-minute}") String outputTopic) {

        KStream<String, String> result = builder
                .stream(ordersTopic, Consumed.with(Serdes.String(), orderSerde))
                .filter((k, v) -> v != null && v.currency() != null)

                // Agrupamos por moneda para tener la facturación por divisa
                .groupBy((key, order) -> order.currency(),
                        Grouped.with(Serdes.String(), orderSerde))

                // ---- VENTANA FIJA (tumbling): tramos de 1 minuto que no se solapan ----
                // "AndGrace" define cuánto esperamos a los eventos que llegan tarde.
                .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(1), Duration.ofSeconds(10)))

                .aggregate(
                        () -> 0.0,
                        (currency, order, total) -> total + order.totalAmount().doubleValue(),
                        Materialized.<String, Double, org.apache.kafka.streams.state.WindowStore<org.apache.kafka.common.utils.Bytes, byte[]>>as(REVENUE_WINDOW_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.Double())
                )

                // suppress: emitir SOLO el resultado final de cada ventana, cuando
                // se cierra. Sin esto se emite un resultado por cada actualización.
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))

                .toStream()
                .map((windowedKey, total) -> {
                    String key = windowedKey.key();
                    var window = windowedKey.window();
                    String value = """
                            {"currency":"%s","revenue":%.2f,"windowStart":"%s","windowEnd":"%s"}"""
                            .formatted(key, total, window.startTime(), window.endTime());
                    log.info("Facturación {} entre {} y {}: {}",
                            key, window.startTime(), window.endTime(), total);
                    return KeyValue.pair(key, value);
                });

        result.to(outputTopic, Produced.with(Serdes.String(), Serdes.String()));
        return result;
    }
}
```

### Los cuatro tipos de ventana

```java
// FIJA (tumbling) — tramos contiguos que no se solapan. Un evento cae en una sola.
TimeWindows.ofSizeAndGrace(Duration.ofMinutes(5), Duration.ofSeconds(30))
// |--0-5--|--5-10--|--10-15--|

// DESLIZANTE POR SALTO (hopping) — se solapan. Un evento cae en varias.
TimeWindows.ofSizeAndGrace(Duration.ofMinutes(5), Duration.ofSeconds(30))
           .advanceBy(Duration.ofMinutes(1))
// |--0-5--|
//   |--1-6--|
//     |--2-7--|

// DESLIZANTE (sliding) — ventana centrada en cada evento
SlidingWindows.ofTimeDifferenceAndGrace(Duration.ofMinutes(5), Duration.ofSeconds(30))

// DE SESIÓN — agrupa por actividad; la ventana se cierra tras N de inactividad
SessionWindows.ofInactivityGapAndGrace(Duration.ofMinutes(30), Duration.ofMinutes(5))
// Ideal para "sesión de navegación de un usuario"
```

### Tiempo de evento vs tiempo de proceso

Kafka Streams usa por defecto el **timestamp del registro**, que normalmente es el
`CreateTime` puesto por el productor: **tiempo de evento**. Es lo correcto para
agregaciones de negocio, porque los resultados son reproducibles: reprocesar el mismo input
da el mismo output, aunque lo hagas mañana.

El *grace period* es cuánto esperas a eventos que llegan tarde. Pasado ese margen, un
evento cuya ventana ya cerró **se descarta**. Dimensiónalo según tu tolerancia real de
llegada tardía; ampliarlo cuesta memoria en los buffers de supresión.

Si prefieres el tiempo de ingesta (menos correcto, más simple):

```yaml
default.timestamp.extractor: org.apache.kafka.streams.processor.WallclockTimestampExtractor
```

O uno propio que lea tu campo `occurredAt`:

```java
public class OccurredAtExtractor implements TimestampExtractor {
    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        if (record.value() instanceof OrderCreatedEvent e && e.occurredAt() != null) {
            return e.occurredAt().toEpochMilli();
        }
        return record.timestamp() >= 0 ? record.timestamp() : partitionTime;
    }
}
```

---

## 12.10 Topología 4: joins y detección de patrones

**`.../analytics/topology/FraudDetectionTopology.java`**

```java
package com.acme.shop.analytics.topology;

import com.acme.shop.analytics.model.FraudAlert;
import com.acme.shop.analytics.model.OrderCreatedEvent;
import com.acme.shop.analytics.model.PaymentAuthorizedEvent;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;

@Configuration
public class FraudDetectionTopology {

    private static final Logger log = LoggerFactory.getLogger(FraudDetectionTopology.class);
    private static final long MAX_ORDERS_PER_WINDOW = 5;

    /**
     * Regla: más de 5 pedidos del mismo cliente en 2 minutos → alerta.
     */
    @Bean
    KStream<String, FraudAlert> fraudDetection(
            StreamsBuilder builder,
            Serde<OrderCreatedEvent> orderSerde,
            Serde<FraudAlert> alertSerde,
            @Value("${app.topics.orders-created}") String ordersTopic,
            @Value("${app.topics.fraud-alerts}") String alertsTopic) {

        KStream<String, FraudAlert> alerts = builder
                .stream(ordersTopic, Consumed.with(Serdes.String(), orderSerde))
                .filter((k, v) -> v != null && v.customerId() != null)
                .groupBy((k, order) -> order.customerId(),
                        Grouped.with(Serdes.String(), orderSerde))
                .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(2), Duration.ofSeconds(10)))
                .count(Materialized.as("fraud-order-count-store"))
                .toStream()
                .filter((windowedKey, count) -> count != null && count > MAX_ORDERS_PER_WINDOW)
                .map((windowedKey, count) -> {
                    var w = windowedKey.window();
                    FraudAlert alert = new FraudAlert(
                            windowedKey.key(),
                            "Más de %d pedidos en 2 minutos".formatted(MAX_ORDERS_PER_WINDOW),
                            count,
                            BigDecimal.ZERO,
                            w.startTime(),
                            w.endTime(),
                            Instant.now());
                    log.warn("⚠ ALERTA DE FRAUDE: cliente {} con {} pedidos entre {} y {}",
                            windowedKey.key(), count, w.startTime(), w.endTime());
                    return KeyValue.pair(windowedKey.key(), alert);
                });

        alerts.to(alertsTopic, Produced.with(Serdes.String(), alertSerde));
        return alerts;
    }

    /**
     * Join stream-stream con ventana: correlaciona un pedido con su autorización
     * de pago dentro de los 5 minutos siguientes.
     *
     * Requisito no negociable: AMBOS topics deben estar CO-PARTICIONADOS —
     * mismo número de particiones y misma estrategia de particionado.
     * Si no lo están, Streams no puede garantizar que las claves coincidentes
     * caigan en la misma instancia y el join no encontrará las parejas.
     */
    @Bean
    KStream<String, String> orderPaymentJoin(
            StreamsBuilder builder,
            Serde<OrderCreatedEvent> orderSerde,
            Serde<PaymentAuthorizedEvent> paymentSerde,
            @Value("${app.topics.orders-created}") String ordersTopic,
            @Value("${app.topics.payments-authorized}") String paymentsTopic) {

        KStream<String, OrderCreatedEvent> orders = builder
                .stream(ordersTopic, Consumed.with(Serdes.String(), orderSerde));

        KStream<String, PaymentAuthorizedEvent> payments = builder
                .stream(paymentsTopic, Consumed.with(Serdes.String(), paymentSerde))
                .selectKey((k, p) -> p.orderId());

        return orders.join(
                payments,
                (order, payment) -> {
                    String msg = "Pedido %s conciliado con el pago %s"
                            .formatted(order.orderId(), payment.authorizationCode());
                    log.info(msg);
                    return msg;
                },
                JoinWindows.ofTimeDifferenceAndGrace(Duration.ofMinutes(5), Duration.ofSeconds(30)),
                StreamJoined.with(Serdes.String(), orderSerde, paymentSerde)
                            .withName("order-payment-join")
                            .withStoreName("order-payment-join-store"));
    }
}
```

### Tipos de join, resumidos

| Join | Ventana | Dispara cuando | Uso típico |
|---|---|---|---|
| `KStream` ⨝ `KStream` | **obligatoria** | llega cualquiera de los dos | correlacionar eventos en el tiempo |
| `KStream` ⨝ `KTable` | no | llega el stream | enriquecer con estado actual |
| `KStream` ⨝ `GlobalKTable` | no | llega el stream | enriquecer con tabla de referencia pequeña |
| `KTable` ⨝ `KTable` | no | cambia cualquiera | combinar dos vistas materializadas |

Variantes: `join` (inner), `leftJoin`, `outerJoin` (solo stream-stream y table-table).

**Co-particionado.** Para todo join salvo con `GlobalKTable`, ambos lados necesitan: mismo
número de particiones, misma estrategia de particionado y claves del mismo tipo. Si no se
cumple, el join *silenciosamente* no encuentra parejas. Es una de las causas más frustrantes
de "mi join no funciona".

`GlobalKTable` está exenta porque cada instancia tiene la tabla completa. Ese es su
propósito, y su coste.

---

## 12.11 Consultas interactivas

El estado de Kafka Streams es **consultable desde tu API REST**. Esto convierte a la
aplicación de streaming en un servicio de consulta sin necesidad de una base de datos
aparte.

**`.../analytics/web/InteractiveQueryController.java`**

```java
package com.acme.shop.analytics.web;

import com.acme.shop.analytics.model.CustomerStats;
import com.acme.shop.analytics.topology.CustomerAggregationTopology;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyQueryMetadata;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/analytics")
public class InteractiveQueryController {

    private final StreamsBuilderFactoryBean factoryBean;

    public InteractiveQueryController(StreamsBuilderFactoryBean factoryBean) {
        this.factoryBean = factoryBean;
    }

    @GetMapping("/customers/{customerId}/stats")
    public ResponseEntity<?> customerStats(@PathVariable String customerId) {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        if (streams == null || streams.state() != KafkaStreams.State.RUNNING) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "Streams no está RUNNING",
                                 "state", streams == null ? "NULL" : streams.state().name()));
        }
        try {
            ReadOnlyKeyValueStore<String, CustomerStats> store = streams.store(
                    StoreQueryParameters.fromNameAndType(
                            CustomerAggregationTopology.CUSTOMER_STATS_STORE,
                            QueryableStoreTypes.keyValueStore()));

            CustomerStats stats = store.get(customerId);
            if (stats != null) return ResponseEntity.ok(stats);

            // La clave puede vivir en OTRA instancia: aquí es donde, en producción,
            // harías un reenvío HTTP al host que la tiene.
            KeyQueryMetadata metadata = streams.queryMetadataForKey(
                    CustomerAggregationTopology.CUSTOMER_STATS_STORE,
                    customerId,
                    org.apache.kafka.common.serialization.Serdes.String().serializer());

            if (metadata != null && metadata.activeHost() != null) {
                return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of(
                        "message", "No encontrado en esta instancia",
                        "hint", "La clave vive en " + metadata.activeHost().host()
                                + ":" + metadata.activeHost().port()));
            }
            return ResponseEntity.notFound().build();

        } catch (InvalidStateStoreException e) {
            // Ocurre durante un rebalanceo: el store se está migrando
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "Store no disponible (rebalanceo en curso)"));
        }
    }

    @GetMapping("/customers/stats")
    public ResponseEntity<?> allStats(@RequestParam(defaultValue = "100") int limit) {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        if (streams == null || streams.state() != KafkaStreams.State.RUNNING) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
        }
        ReadOnlyKeyValueStore<String, CustomerStats> store = streams.store(
                StoreQueryParameters.fromNameAndType(
                        CustomerAggregationTopology.CUSTOMER_STATS_STORE,
                        QueryableStoreTypes.keyValueStore()));

        List<CustomerStats> result = new ArrayList<>();
        try (var it = store.all()) {
            while (it.hasNext() && result.size() < limit) {
                result.add(it.next().value);
            }
        }
        return ResponseEntity.ok(result);
    }
}
```

Para que el reenvío entre instancias funcione hay que declarar la dirección de cada una:

```yaml
spring:
  kafka:
    streams:
      properties:
        application.server: ${HOSTNAME:localhost}:${server.port:8083}
```

> **⚠️ Producción.** Las consultas interactivas son excelentes para dashboards y APIs de
> lectura, pero: el estado es eventualmente consistente, durante un rebalanceo el store no
> está disponible (`InvalidStateStoreException`), y con varias instancias necesitas
> implementar el reenvío. No las uses como sustituto de una base de datos transaccional.

---

## 12.12 Inspeccionar y depurar la topología

**`.../analytics/web/TopologyController.java`**

```java
package com.acme.shop.analytics.web;

import org.apache.kafka.streams.KafkaStreams;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api/streams")
public class TopologyController {

    private final StreamsBuilderFactoryBean factoryBean;

    public TopologyController(StreamsBuilderFactoryBean factoryBean) {
        this.factoryBean = factoryBean;
    }

    /** Descripción textual de la topología. Pégala en https://zz85.github.io/kafka-streams-viz/ */
    @GetMapping(value = "/topology", produces = "text/plain")
    public String topology() {
        return factoryBean.getTopology() == null
                ? "topología no construida"
                : factoryBean.getTopology().describe().toString();
    }

    @GetMapping("/state")
    public Map<String, Object> state() {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        if (streams == null) return Map.of("state", "NOT_STARTED");

        Map<String, Object> result = new HashMap<>();
        result.put("state", streams.state().name());
        result.put("threads", streams.metadataForLocalThreads().stream()
                .map(t -> Map.of(
                        "threadName", t.threadName(),
                        "threadState", t.threadState(),
                        "activeTasks", t.activeTasks().stream()
                                .map(task -> task.taskId().toString()).collect(Collectors.toList()),
                        "standbyTasks", t.standbyTasks().stream()
                                .map(task -> task.taskId().toString()).collect(Collectors.toList())))
                .toList());
        return result;
    }
}
```

```bash
curl -s http://localhost:8083/api/streams/topology
curl -s http://localhost:8083/api/streams/state | jq
```

La salida de `describe()` muestra sub-topologías, fuentes, procesadores, stores y sumideros.
Pegarla en el visualizador de topologías es la forma más rápida de entender qué acabas de
construir — y de detectar reparticiones que no esperabas.

---

## 12.13 Manejo de errores en Streams

**`.../analytics/config/StreamsErrorConfig.java`**

```java
package com.acme.shop.analytics.config;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;
import org.springframework.context.annotation.Configuration;

@Configuration
public class StreamsErrorConfig {

    private static final Logger log = LoggerFactory.getLogger(StreamsErrorConfig.class);

    @Bean
    StreamsBuilderFactoryBeanConfigurer streamsConfigurer() {
        return factoryBean -> {

            factoryBean.setStreamsUncaughtExceptionHandler(throwable -> {
                log.error("Excepción no capturada en Kafka Streams", throwable);

                // REPLACE_THREAD        → sustituye el hilo y sigue (bueno para fallos transitorios)
                // SHUTDOWN_CLIENT       → para esta instancia
                // SHUTDOWN_APPLICATION  → para TODAS las instancias del application.id
                return StreamsUncaughtExceptionHandler
                        .StreamThreadExceptionResponse.REPLACE_THREAD;
            });

            factoryBean.setStateListener((newState, oldState) -> {
                log.info("Kafka Streams: {} → {}", oldState, newState);
                if (newState == KafkaStreams.State.ERROR) {
                    log.error("Kafka Streams en estado ERROR — requiere intervención");
                    // Aquí: métrica + alerta
                }
            });
        };
    }
}
```

Manejadores de errores de deserialización y producción:

```yaml
spring:
  kafka:
    streams:
      properties:
        # Registros de entrada corruptos
        # LogAndContinueExceptionHandler → los descarta y sigue (recomendado)
        # LogAndFailExceptionHandler     → para la aplicación (default)
        default.deserialization.exception.handler: org.apache.kafka.streams.errors.LogAndContinueExceptionHandler

        # Errores al producir hacia los topics de salida
        default.production.exception.handler: org.apache.kafka.streams.errors.DefaultProductionExceptionHandler
```

**`.../analytics/OrderAnalyticsApplication.java`**

```java
package com.acme.shop.analytics;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@SpringBootApplication
@EnableKafkaStreams          // ← construye el StreamsBuilderFactoryBean
public class OrderAnalyticsApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderAnalyticsApplication.class, args);
    }
}
```

---

## 12.14 Ejecutar y probar

```bash
cd order-analytics
mvn spring-boot:run
```

Carga la tabla de clientes (topic compactado):

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic shop.customers.snapshot.v1 \
  --property "parse.key=true" --property "key.separator=|"
```

```
CUST-1|{"customerId":"CUST-1","name":"Ana García","email":"ana@example.com","tier":"GOLD","country":"ES"}
CUST-2|{"customerId":"CUST-2","name":"Luis Pérez","email":"luis@example.com","tier":"BRONZE","country":"MX"}
CUST-3|{"customerId":"CUST-3","name":"Marta Ruiz","email":"marta@example.com","tier":"VIP","country":"CO"}
```

Genera pedidos desde el productor:

```bash
for i in 1 2 3; do
  for j in $(seq 1 4); do
    curl -s -X POST http://localhost:8081/api/orders -H 'Content-Type: application/json' \
      -d "{\"customerId\":\"CUST-$i\",\"items\":[{\"sku\":\"SKU-$j\",\"name\":\"Producto $j\",\"quantity\":$j,\"unitPrice\":75.50}]}" > /dev/null
  done
done
```

Consulta los resultados:

```bash
curl -s http://localhost:8083/api/analytics/customers/CUST-1/stats | jq
curl -s http://localhost:8083/api/analytics/customers/stats | jq
curl -s http://localhost:8083/api/streams/state | jq
```

Y en Kafka:

```bash
kcc --topic shop.orders.enriched.v1 --from-beginning --property print.key=true
kcc --topic shop.orders.high-value.v1 --from-beginning
kcc --topic shop.analytics.revenue-per-minute.v1 --from-beginning
```

Verás los topics internos que Streams creó solo:

```bash
kt --list | grep order-analytics
# order-analytics-customer-stats-store-changelog
# order-analytics-customer-stats-store-repartition
# order-analytics-fraud-order-count-store-changelog
# ...
```

---

## 12.15 Experimentos

**🔬 1 — Detección de fraude.** Envía 8 pedidos del mismo cliente en menos de 2 minutos.
Verás la alerta en los logs y en `shop.alerts.fraud.v1` cuando la ventana se cierre (más el
grace period).

**🔬 2 — El estado sobrevive al reinicio.** Genera pedidos, consulta las stats, para la
aplicación (`Ctrl+C`), arráncala de nuevo. Las stats siguen ahí: se reconstruyeron desde
RocksDB local, o desde el changelog si borras `state-dir`. Prueba las dos cosas y compara
el tiempo de arranque.

**🔬 3 — Escalado.** Arranca una segunda instancia:

```bash
SERVER_PORT=8084 STREAMS_STATE_DIR=/tmp/kafka-streams/order-analytics-2 mvn spring-boot:run
```

Las tareas se redistribuyen. `GET /api/streams/state` en ambas muestra el reparto. Consulta
una clave en la instancia "equivocada": obtendrás la pista de en qué host vive.

**🔬 4 — El coste de la repartición.** Cuenta los topics internos con `kt --list`. Ahora
haz que el productor publique con `customerId` como clave y sustituye `groupBy` por
`groupByKey`. Vuelve a contar: menos topics, menos latencia.

**🔬 5 — Ver la topología.** `curl -s http://localhost:8083/api/streams/topology` y pégalo
en https://zz85.github.io/kafka-streams-viz/. Cuenta las sub-topologías y localiza las
reparticiones.

---

## 12.16 Cuándo NO usar Kafka Streams

- **Estado enorme** (cientos de GB por instancia): RocksDB aguanta, pero la recuperación y
  el rebalanceo se vuelven muy lentos. Considera Flink con estado gestionado.
- **Necesitas leer de fuentes que no son Kafka.** Streams solo habla con Kafka.
- **Consultas SQL ad-hoc** sobre los streams: ksqlDB o Flink SQL.
- **Procesamiento trivial sin estado.** Un `@KafkaListener` es más simple, más fácil de
  testear y de operar. No metas Streams por moda.
- **Ventanas muy largas** (días o semanas) con alta cardinalidad: el estado crece sin
  control.

---

## Puntos clave del módulo

1. Kafka Streams es una **librería**, no un clúster. Se despliega como cualquier
   microservicio.
2. `application.id` determina el grupo, los topics internos y el estado. **Nunca lo
   cambies** en producción.
3. La dualidad stream ↔ tabla es la idea central: `KStream` = hechos, `KTable` = último
   valor por clave.
4. `map`/`groupBy`/`selectKey` provocan **repartición**, que cuesta. `mapValues` y
   `groupByKey` no.
5. El estado vive en RocksDB local y se replica en un topic changelog compactado.
   `num.standby.replicas` acelera muchísimo la recuperación.
6. Los joins (salvo `GlobalKTable`) exigen **co-particionado**. Si no lo hay, el join falla
   en silencio.
7. Las ventanas usan tiempo de evento y `grace period`; los eventos que llegan después se
   descartan.
8. `exactly_once_v2` funciona de verdad aquí, porque todo ocurre dentro de Kafka.
9. Las consultas interactivas convierten tu app de streaming en una API de lectura, con
   consistencia eventual.

---

[← 11 Idempotencia y EOS](11-idempotencia-transacciones-eos.md) · [Índice](README.md) · [Siguiente: Avro y Schema Registry →](13-avro-y-schema-registry.md)
