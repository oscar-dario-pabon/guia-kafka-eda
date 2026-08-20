# 13 — Avro y Schema Registry: contratos de verdad

[← 12 Kafka Streams](12-kafka-streams.md) · [Índice](README.md) · [Siguiente: Observabilidad y tuning →](14-observabilidad-tuning.md)

---

En el módulo 08 dejamos un problema abierto: con JSON, el esquema vive en la cabeza de la
gente. Nada impide publicar un evento que rompe a tres consumidores. Este módulo lo cierra.

---

## 13.1 El problema, en concreto

```java
// Lunes: el equipo de pedidos hace este cambio inocente
public record OrderCreatedEvent(
        String orderId,
        String customerId,
-       BigDecimal totalAmount,
+       Money total,               // "es más limpio"
        String currency
) {}
```

Compila. Los tests pasan. Se despliega. Y a las 03:14 del martes, cuatro consumidores en
tres equipos distintos empiezan a fallar. Nadie se dio cuenta porque **no había nada que
comprobara la compatibilidad**.

Schema Registry es exactamente ese algo.

```mermaid
flowchart LR
    DEV["Cambio en el esquema<br/>fichero .avsc en una PR"] --> CI{"CI: test-compatibility<br/>contra Schema Registry"}
    CI -- compatible --> REG["Registrar el esquema<br/>y desplegar"]
    CI -- incompatible --> FAIL["Falla el build EN TU RAMA<br/>no en producción a las 3 de la mañana"]
    REG --> K[["Kafka"]]
```

---

## 13.2 Cómo funciona

**Schema Registry** es un servicio HTTP que almacena esquemas versionados y aplica reglas
de compatibilidad. Los esquemas se guardan en un topic Kafka compactado (`_schemas`), así
que es tolerante a fallos por construcción.

El flujo con Avro:

```mermaid
sequenceDiagram
    autonumber
    participant P as Productor
    participant SR as Schema Registry
    participant K as Kafka
    participant C as Consumidor

    P->>SR: registra el esquema, o lo busca en su caché
    SR-->>P: schema id — un int
    P->>K: 0x00 + schema id de 4 bytes + payload Avro
    Note over K: el esquema NO viaja con cada mensaje,<br/>solo 5 bytes de cabecera

    K-->>C: registro
    C->>C: lee el schema id de los 5 primeros bytes
    C->>SR: getSchema(id) — con caché local
    SR-->>C: esquema del ESCRITOR
    C->>C: resolución: esquema del escritor + esquema del lector
```

Dos consecuencias importantes:

- **El esquema no viaja con cada mensaje**, solo 5 bytes de cabecera. Es la razón de que
  Avro sea tan compacto comparado con JSON.
- **La resolución de esquemas es real:** Avro puede leer datos escritos con un esquema
  distinto del que espera el lector, aplicando defaults y saltando campos. Esto es lo que
  hace la evolución posible.

### Estrategias de nombrado del subject

Cómo se llama el "subject" bajo el que se registra un esquema:

| Estrategia | Subject | Cuándo |
|---|---|---|
| `TopicNameStrategy` (default) | `<topic>-value`, `<topic>-key` | un tipo por topic |
| `RecordNameStrategy` | nombre completo del record Avro | el mismo tipo en varios topics |
| `TopicRecordNameStrategy` | `<topic>-<record>` | varios tipos en un topic |

Con `TopicNameStrategy` no puedes meter dos tipos distintos de evento en el mismo topic. Si
necesitas eso (por ejemplo, `OrderCreated` y `OrderCancelled` en un mismo topic para
preservar el orden entre ellos), usa `TopicRecordNameStrategy`.

---

## 13.3 Levantar el Schema Registry

Ya está en `docker/docker-compose.registry.yml` (módulo 05):

```bash
cd kafka-lab/docker
docker compose -f docker-compose.yml -f docker-compose.registry.yml up -d
curl -s http://localhost:8085/subjects        # []
```

API que vas a usar:

```bash
# Nivel de compatibilidad global
curl -s http://localhost:8085/config | jq

# Cambiarlo (BACKWARD | FORWARD | FULL | *_TRANSITIVE | NONE)
curl -X PUT -H "Content-Type: application/json" \
     --data '{"compatibility":"BACKWARD"}' http://localhost:8085/config

# Versiones de un subject
curl -s http://localhost:8085/subjects/shop.orders.created.v1-value/versions | jq

# Un esquema concreto
curl -s http://localhost:8085/subjects/shop.orders.created.v1-value/versions/latest | jq

# Probar compatibilidad SIN registrar (esto es lo que va en tu pipeline de CI)
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
     --data '{"schema":"{\"type\":\"record\",...}"}' \
     http://localhost:8085/compatibility/subjects/shop.orders.created.v1-value/versions/latest | jq
```

---

## 13.4 Proyecto: productor con Avro

Trabajaremos sobre una variante del `order-producer`. El árbol de lo que se añade:

```
order-producer/
├── pom.xml                                 ← modificado
└── src/main
    ├── avro
    │   ├── OrderItem.avsc                  ← nuevo
    │   └── OrderCreatedEvent.avsc          ← nuevo
    ├── java/com/acme/shop/producer
    │   └── messaging
    │       └── AvroOrderEventPublisher.java ← nuevo
    └── resources
        └── application-avro.yml            ← nuevo (perfil)
```

```bash
mkdir -p order-producer/src/main/avro
```

### Dependencias y plugin

Añade al `pom.xml`:

```xml
<properties>
    <java.version>21</java.version>
    <avro.version>1.12.0</avro.version>
    <confluent.version>8.0.0</confluent.version>
</properties>

<repositories>
    <repository>
        <id>confluent</id>
        <url>https://packages.confluent.io/maven/</url>
    </repository>
</repositories>

<dependencies>
    <!-- ... las anteriores ... -->

    <dependency>
        <groupId>org.apache.avro</groupId>
        <artifactId>avro</artifactId>
        <version>${avro.version}</version>
    </dependency>

    <!-- Serializador Avro integrado con Schema Registry -->
    <dependency>
        <groupId>io.confluent</groupId>
        <artifactId>kafka-avro-serializer</artifactId>
        <version>${confluent.version}</version>
        <exclusions>
            <!-- Evita conflictos con la versión de kafka-clients del BOM de Boot -->
            <exclusion>
                <groupId>org.apache.kafka</groupId>
                <artifactId>kafka-clients</artifactId>
            </exclusion>
        </exclusions>
    </dependency>
</dependencies>

<build>
    <plugins>
        <!-- ... los anteriores ... -->

        <!-- Genera clases Java a partir de los .avsc en target/generated-sources -->
        <plugin>
            <groupId>org.apache.avro</groupId>
            <artifactId>avro-maven-plugin</artifactId>
            <version>${avro.version}</version>
            <executions>
                <execution>
                    <phase>generate-sources</phase>
                    <goals>
                        <goal>schema</goal>
                    </goals>
                    <configuration>
                        <sourceDirectory>${project.basedir}/src/main/avro</sourceDirectory>
                        <outputDirectory>${project.build.directory}/generated-sources/avro</outputDirectory>
                        <stringType>String</stringType>
                        <enableDecimalLogicalType>true</enableDecimalLogicalType>
                        <fieldVisibility>PRIVATE</fieldVisibility>
                    </configuration>
                </execution>
            </executions>
        </plugin>

        <!-- Registrar y validar esquemas desde Maven -->
        <plugin>
            <groupId>io.confluent</groupId>
            <artifactId>kafka-schema-registry-maven-plugin</artifactId>
            <version>${confluent.version}</version>
            <configuration>
                <schemaRegistryUrls>
                    <param>http://localhost:8085</param>
                </schemaRegistryUrls>
                <subjects>
                    <shop.orders.created.v1-value>
                        src/main/avro/OrderCreatedEvent.avsc
                    </shop.orders.created.v1-value>
                </subjects>
            </configuration>
            <goals>
                <goal>test-compatibility</goal>
            </goals>
        </plugin>
    </plugins>
</build>
```

> **`<stringType>String</stringType>` no es opcional.** Sin él, Avro genera campos
> `CharSequence` (concretamente `Utf8`), y `equals` con un `String` normal devuelve `false`.
> Es una fuente inagotable de bugs sutiles.

### Los esquemas

**`order-producer/src/main/avro/OrderItem.avsc`**

```json
{
  "type": "record",
  "name": "OrderItem",
  "namespace": "com.acme.shop.avro",
  "doc": "Una línea de un pedido",
  "fields": [
    { "name": "sku",      "type": "string", "doc": "Referencia del producto" },
    { "name": "name",     "type": "string" },
    { "name": "quantity", "type": "int" },
    {
      "name": "unitPrice",
      "type": { "type": "bytes", "logicalType": "decimal", "precision": 12, "scale": 2 },
      "doc": "Precio unitario con 2 decimales"
    }
  ]
}
```

**`order-producer/src/main/avro/OrderCreatedEvent.avsc`**

```json
{
  "type": "record",
  "name": "OrderCreatedEvent",
  "namespace": "com.acme.shop.avro",
  "doc": "Evento emitido cuando se crea un pedido. Contrato público v1.",
  "fields": [
    { "name": "eventId",       "type": "string" },
    { "name": "eventType",     "type": "string", "default": "shop.orders.created" },
    { "name": "eventVersion",  "type": "int",    "default": 1 },
    {
      "name": "occurredAt",
      "type": { "type": "long", "logicalType": "timestamp-millis" }
    },
    { "name": "producer",      "type": ["null", "string"], "default": null },
    { "name": "correlationId", "type": ["null", "string"], "default": null },

    { "name": "orderId",       "type": "string" },
    { "name": "customerId",    "type": "string" },
    {
      "name": "items",
      "type": { "type": "array", "items": "com.acme.shop.avro.OrderItem" }
    },
    {
      "name": "totalAmount",
      "type": { "type": "bytes", "logicalType": "decimal", "precision": 14, "scale": 2 }
    },
    { "name": "currency",      "type": "string", "default": "EUR" }
  ]
}
```

Notas de diseño que importan:

- **`["null", "X"]` con `"default": null`** es cómo se declara un campo opcional en Avro.
  El orden importa: el default debe corresponder al **primer** tipo de la unión.
- **`decimal` como `bytes` con precision y scale** es la forma correcta de representar
  dinero. Nunca uses `double` para importes.
- **`timestamp-millis`** para instantes. Se mapea a `java.time.Instant`.
- **`doc`** en cada campo. Es la documentación que verán los otros equipos en la UI del
  registry, y es lo único que evita que alguien adivine qué significa un campo.

Genera las clases:

```bash
cd order-producer
mvn generate-sources
ls target/generated-sources/avro/com/acme/shop/avro/
# OrderCreatedEvent.java  OrderItem.java
```

### Configuración

**`order-producer/src/main/resources/application-avro.yml`**

```yaml
spring:
  kafka:
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: io.confluent.kafka.serializers.KafkaAvroSerializer
      properties:
        schema.registry.url: ${SCHEMA_REGISTRY_URL:http://localhost:8085}

        # Usa las clases generadas en lugar de GenericRecord
        specific.avro.reader: true

        # ⚠️ Producción: false. Los esquemas se registran en el pipeline de CI,
        # no desde la aplicación. Así un despliegue con un esquema incompatible
        # falla en CI y no en producción.
        auto.register.schemas: true

        # Cachea los esquemas en el cliente
        max.schemas.per.subject: 100

        enable.idempotence: true
        linger.ms: 20
        compression.type: lz4
```

Se activa con `--spring.profiles.active=avro`.

### El publisher

**`.../producer/messaging/AvroOrderEventPublisher.java`**

```java
package com.acme.shop.producer.messaging;

import com.acme.shop.avro.OrderCreatedEvent;
import com.acme.shop.avro.OrderItem;
import com.acme.shop.producer.domain.Order;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.UUID;

@Component
@Profile("avro")
public class AvroOrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(AvroOrderEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String topic;

    public AvroOrderEventPublisher(KafkaTemplate<String, Object> kafkaTemplate,
                                   @Value("${app.topics.orders-created}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public void publish(Order order, String correlationId) {

        List<OrderItem> items = order.items().stream()
                .map(i -> OrderItem.newBuilder()
                        .setSku(i.sku())
                        .setName(i.name())
                        .setQuantity(i.quantity())
                        .setUnitPrice(toDecimalBytes(i.unitPrice(), 2))
                        .build())
                .toList();

        OrderCreatedEvent event = OrderCreatedEvent.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setEventType("shop.orders.created")
                .setEventVersion(1)
                .setOccurredAt(order.createdAt())
                .setProducer("order-producer@1.0.0")
                .setCorrelationId(correlationId)
                .setOrderId(order.orderId())
                .setCustomerId(order.customerId())
                .setItems(items)
                .setTotalAmount(toDecimalBytes(order.totalAmount(), 2))
                .setCurrency(order.currency())
                .build();

        ProducerRecord<String, Object> record =
                new ProducerRecord<>(topic, order.orderId(), event);

        kafkaTemplate.send(record).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Fallo publicando (Avro) {}", order.orderId(), ex);
            } else {
                log.info("Publicado Avro {} → p{}@{}", order.orderId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }

    /** BigDecimal → bytes para el logicalType decimal de Avro. */
    private ByteBuffer toDecimalBytes(BigDecimal value, int scale) {
        return ByteBuffer.wrap(
                value.setScale(scale, java.math.RoundingMode.HALF_UP)
                     .unscaledValue().toByteArray());
    }
}
```

> **Sobre las conversiones de `decimal`.** Manejar `ByteBuffer` a mano es incómodo. El
> plugin de Avro puede generar código que use `BigDecimal` directamente si añades
> `<customConversions>org.apache.avro.Conversions$DecimalConversion</customConversions>` a
> su configuración. Merece la pena en cuanto tengas más de dos o tres campos decimales.

---

## 13.5 Consumidor con Avro

**`order-consumer/src/main/resources/application-avro.yml`**

```yaml
spring:
  kafka:
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        spring.deserializer.value.delegate.class: io.confluent.kafka.serializers.KafkaAvroDeserializer
        schema.registry.url: ${SCHEMA_REGISTRY_URL:http://localhost:8085}
        specific.avro.reader: true
```

> **`ErrorHandlingDeserializer` sigue siendo obligatorio.** Con Avro los datos corruptos
> son menos probables, pero no imposibles: un registro escrito con otro serializador, un
> schema id que ya no existe, o un fallo de red contra el registry. El poison pill del
> módulo 10 aplica igual.

```java
package com.acme.shop.consumer.listener;

import com.acme.shop.avro.OrderCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.nio.ByteBuffer;

@Component
@Profile("avro")
public class AvroOrderListener {

    private static final Logger log = LoggerFactory.getLogger(AvroOrderListener.class);

    @KafkaListener(id = "avro-orders-listener",
                   topics = "${app.topics.orders-created}",
                   groupId = "order-avro-group")
    public void onOrderCreated(OrderCreatedEvent event) {
        BigDecimal total = fromDecimalBytes(event.getTotalAmount(), 2);
        log.info("[Avro] pedido {} cliente {} total {} {} ({} líneas)",
                event.getOrderId(), event.getCustomerId(), total,
                event.getCurrency(), event.getItems().size());
    }

    private BigDecimal fromDecimalBytes(ByteBuffer buffer, int scale) {
        byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        return new BigDecimal(new java.math.BigInteger(bytes), scale);
    }
}
```

El consumidor **no necesita el fichero `.avsc`**: obtiene el esquema del escritor desde el
registry. Sí necesita las clases generadas si usa `specific.avro.reader: true`; con
`GenericRecord` no hace falta ni eso, lo que es muy útil en herramientas genéricas.

---

## 13.6 Evolución de esquemas en la práctica

### Cambio compatible: añadir un campo opcional

**v2:**

```json
{
  "name": "discountCode",
  "type": ["null", "string"],
  "default": null,
  "doc": "Código de descuento aplicado, si lo hay"
}
```

Comprueba antes de desplegar:

```bash
cd order-producer
mvn io.confluent:kafka-schema-registry-maven-plugin:test-compatibility
```

```
[INFO] Schema src/main/avro/OrderCreatedEvent.avsc is compatible with subject shop.orders.created.v1-value
```

**Esto es el corazón del módulo.** Ese comando en tu pipeline de CI convierte "romper a
cuatro equipos" en "el build falla en tu rama".

### Cambio incompatible: eliminar un campo obligatorio

```
[ERROR] Schema is not compatible with subject shop.orders.created.v1-value
[ERROR] Found incompatible change: Difference{jsonPath='/fields/9', type=READER_FIELD_MISSING_DEFAULT_VALUE}
```

Opciones:

1. Hazlo compatible: en vez de eliminar, marca el campo como deprecado en su `doc` y déjalo
   con un default. Elimínalo en un ciclo posterior, cuando nadie lo lea.
2. Crea un topic `v2` y migra (estrategia B del módulo 08).
3. Bajar el nivel de compatibilidad a `NONE` es la respuesta equivocada. Si lo haces,
   documenta por qué y avisa a todos los consumidores. Casi nunca vale la pena.

### Los niveles de compatibilidad

| Nivel | Comprueba contra | Migrar primero |
|---|---|---|
| `BACKWARD` (default) | la última versión | **consumidores** |
| `BACKWARD_TRANSITIVE` | todas las versiones | consumidores |
| `FORWARD` | la última versión | **productores** |
| `FORWARD_TRANSITIVE` | todas | productores |
| `FULL` | la última, en ambos sentidos | cualquiera |
| `FULL_TRANSITIVE` | todas, ambos sentidos | cualquiera |
| `NONE` | nada | 🙈 |

**Elegir:** `BACKWARD` es el default razonable. `FULL_TRANSITIVE` es lo que quieres para
eventos públicos consumidos por equipos que no controlas, aunque restringe bastante lo que
puedes cambiar. Y si haces replay de histórico completo (event sourcing), los niveles
`_TRANSITIVE` dejan de ser opcionales: un consumidor nuevo leerá esquemas de hace dos años.

Por subject:

```bash
curl -X PUT -H "Content-Type: application/json" \
     --data '{"compatibility":"FULL_TRANSITIVE"}' \
     http://localhost:8085/config/shop.orders.created.v1-value
```

---

## 13.7 Kafka Streams con Avro

```yaml
spring:
  kafka:
    streams:
      properties:
        schema.registry.url: http://localhost:8085
        default.key.serde: org.apache.kafka.common.serialization.Serdes$StringSerde
        default.value.serde: io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde
```

```java
@Bean
Serde<OrderCreatedEvent> avroOrderSerde(
        @Value("${spring.kafka.streams.properties.schema.registry.url}") String registryUrl) {

    SpecificAvroSerde<OrderCreatedEvent> serde = new SpecificAvroSerde<>();
    serde.configure(Map.of(
            AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, registryUrl,
            KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true
    ), false);   // false = es un serde de VALOR, no de clave
    return serde;
}
```

Requiere la dependencia `io.confluent:kafka-streams-avro-serde`.

---

## 13.8 Migrar de JSON a Avro sin parar el sistema

No hay que hacerlo de golpe. La ruta que funciona:

**Fase 1 — Preparar.** Levanta Schema Registry. Escribe los `.avsc` equivalentes a tus
clases JSON. Registra los esquemas. Nada en producción cambia todavía.

**Fase 2 — Doble publicación.** El productor publica en `shop.orders.created.v1` (JSON,
como siempre) **y** en `shop.orders.created.avro.v1`. Los consumidores existentes siguen
funcionando sin cambios.

**Fase 3 — Migrar consumidores.** Uno a uno, en el orden que cada equipo decida, apuntan al
topic Avro. Sin fechas límite impuestas.

**Fase 4 — Retirar.** Cuando el lag del topic JSON es cero y nadie lo lee, el productor
deja de publicarlo. Se archiva.

Duración típica: semanas o meses. Y está bien: es una migración sin ventana de riesgo, en
la que cada paso es reversible.

**Alternativa más barata:** quédate en JSON pero añade **JSON Schema** al registry.
Confluent Schema Registry soporta JSON Schema y Protobuf además de Avro. Obtienes la
validación de compatibilidad sin cambiar el formato de los datos ni tocar a los
consumidores. Para muchos equipos, es el 80% del beneficio con el 20% del esfuerzo.

---

## 13.9 Avro vs Protobuf vs JSON Schema

| | Avro | Protobuf | JSON Schema |
|---|---|---|---|
| Tamaño | pequeño | **más pequeño** | grande |
| Velocidad | rápido | **más rápido** | lento |
| Legible en crudo | no | no | **sí** |
| Esquema necesario para leer | **sí** (por eso el registry) | no (self-describing) | no |
| Evolución | excelente | excelente | buena |
| Ecosistema de datos (Spark, Hive, Iceberg) | **excelente** | bueno | limitado |
| Ecosistema RPC | limitado | **excelente (gRPC)** | n/a |
| Curva | media | media | **baja** |

**Elige Avro** si tu destino es un data lake o warehouse: es el formato nativo de ese
mundo.
**Elige Protobuf** si ya usas gRPC: un único lenguaje de esquemas para todo.
**Elige JSON Schema** si quieres validación sin renunciar a la legibilidad ni forzar
migraciones.

---

## 13.10 Buenas prácticas

**`auto.register.schemas: false` en producción.** Los esquemas se registran en el pipeline
de CI, desde una rama revisada. Con auto-registro, un desarrollador puede registrar un
esquema nuevo simplemente desplegando, y la validación de compatibilidad se convierte en
teatro.

**`use.latest.version: true` en el productor** cuando quieres que use el esquema registrado
más reciente en lugar del embebido en el código.

**Versiona los `.avsc` en Git, junto al código.** Son el contrato. Merecen revisión en PR,
y una PR que toca un `.avsc` debe llamar la atención de quien la revise.

**Un repositorio de esquemas compartido** (un repo `shop-schemas` con todos los `.avsc`)
funciona bien: cada servicio genera sus clases desde ahí en build time, y los cambios pasan
por PR con los equipos consumidores como revisores. Es la versión sana del "módulo
compartido" del módulo 08, porque comparte el *contrato*, no el *código*.

**Documenta con `doc`.** En dos años, ese campo va a ser lo único que explique qué
significa `flags`.

**Seguridad.** En producción el registry va con TLS y autenticación:

```yaml
spring.kafka.producer.properties:
  schema.registry.url: https://schema-registry.internal:8081
  basic.auth.credentials.source: USER_INFO
  basic.auth.user.info: ${SR_USER}:${SR_PASSWORD}
```

**Alternativas al Schema Registry de Confluent** (la licencia de Confluent Community no es
Apache 2.0): Apicurio Registry (Red Hat, Apache 2.0, compatible con la API de Confluent),
Karapace (Aiven, Apache 2.0), y AWS Glue Schema Registry. Si la licencia es un problema en
tu organización, Apicurio es el sustituto directo.

---

## Puntos clave del módulo

1. Schema Registry convierte "rompí a cuatro equipos en producción" en "el build falló en
   mi rama".
2. Avro no envía el esquema con cada mensaje: solo 5 bytes con el ID. De ahí su compacidad.
3. `<stringType>String</stringType>` en el plugin, o sufrirás con `CharSequence`.
4. `decimal` con `bytes` + precision/scale para dinero. Nunca `double`.
5. `["null","X"]` con `"default": null` es el campo opcional de Avro, y es lo que hace
   posible la evolución.
6. `auto.register.schemas: false` en producción. Los esquemas se registran en CI.
7. `test-compatibility` en el pipeline es la pieza que da valor real a todo esto.
8. Migrar de JSON a Avro se hace con doble publicación, sin ventana de riesgo.
9. Si Avro es demasiado, **JSON Schema en el registry** da la mayor parte del beneficio con
   una fracción del esfuerzo.

---

[← 12 Kafka Streams](12-kafka-streams.md) · [Índice](README.md) · [Siguiente: Observabilidad y tuning →](14-observabilidad-tuning.md)
