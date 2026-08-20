# 08 — Serialización y contratos de eventos

[← 07 Consumidor](07-proyecto-consumidor.md) · [Índice](README.md) · [Siguiente: Particiones y offsets →](09-particiones-grupos-offsets.md)

---

Kafka trata los valores como bytes opacos. La interpretación es 100% responsabilidad tuya,
y ahí es donde los sistemas de eventos se rompen a medio plazo. Este módulo trata la parte
que decide si tu plataforma de eventos envejece bien o se convierte en un campo de minas.

---

## 8.1 El problema real

No es "cómo convierto un objeto a bytes". Eso es fácil. El problema es:

> **Un evento publicado hoy será consumido dentro de dos años por un servicio que aún no
> existe, escrito por un equipo que no conoces, en un lenguaje que quizá no es Java.**

Ese es el contrato. Y a diferencia de una API REST, aquí no hay versión en la URL, no hay
negociación de contenido, y el consumidor no puede preguntarte nada: solo recibe bytes.

---

## 8.2 Opciones de formato

| Formato | Tamaño | Legible | Esquema | Evolución | Multi-lenguaje |
|---|---|---|---|---|---|
| **JSON** | grande | sí | implícito | frágil, manual | excelente |
| **JSON + JSON Schema** | grande | sí | explícito | verificable | excelente |
| **Avro** | pequeño | no | obligatorio | excelente | muy bueno |
| **Protobuf** | muy pequeño | no | obligatorio | excelente | excelente |
| **String / bytes** | — | depende | ninguno | ninguna | — |

**JSON** es el default correcto para empezar: depurable con `kafka-console-consumer`,
trivial de integrar, cero infraestructura extra. Su coste es que el esquema vive en la
cabeza de la gente y en el código, no en un sitio verificable.

**Avro** (módulo 13) es la elección madura: esquema obligatorio, registro central, reglas
de compatibilidad aplicadas *antes* de publicar. Es la respuesta cuando varios equipos
dependen de tus eventos.

**Protobuf** es equivalente a Avro en garantías, más compacto y más rápido, con mejor
tooling gRPC. Avro tiene mejor integración con el ecosistema de datos (Hive, Spark,
Iceberg). Si ya usas gRPC, Protobuf; si tu destino es un data lake, Avro.

**El camino que recomiendo:** JSON mientras el número de consumidores es pequeño y estable.
Avro o Protobuf en cuanto tengas equipos externos consumiendo, o antes si ya sabes que los
tendrás.

---

## 8.3 JSON en Spring Kafka: el detalle que causa dolor

`JsonSerializer` añade por defecto una cabecera `__TypeId__` con el **nombre completo de la
clase Java**:

```
__TypeId__: com.acme.shop.producer.event.OrderCreatedEvent
```

Y `JsonDeserializer`, por defecto, la usa para instanciar. Esto crea un acoplamiento
horrible: el consumidor necesita una clase con **exactamente ese nombre de paquete**. Si
renombras el paquete del productor, rompes a todos los consumidores. Si el consumidor está
en Python, no tiene ningún sentido.

**Tres formas de resolverlo, de peor a mejor:**

### Opción 1 — Type mapping explícito (aceptable)

El productor publica un alias lógico en lugar del nombre de la clase.

Productor:

```yaml
spring:
  kafka:
    producer:
      properties:
        spring.json.type.mapping: >
          orderCreated:com.acme.shop.producer.event.OrderCreatedEvent,
          orderCancelled:com.acme.shop.producer.event.OrderCancelledEvent
```

Consumidor:

```yaml
spring:
  kafka:
    consumer:
      properties:
        spring.json.type.mapping: >
          orderCreated:com.acme.shop.consumer.event.OrderCreatedEvent,
          orderCancelled:com.acme.shop.consumer.event.OrderCancelledEvent
```

Ahora la cabecera contiene `orderCreated` y cada lado la mapea a *su* clase. Los paquetes
son independientes. Es la solución correcta cuando un topic transporta **varios tipos de
evento**.

### Opción 2 — Sin cabeceras de tipo (lo que usamos en los módulos 06 y 07)

Productor:

```yaml
spring.kafka.producer.properties.spring.json.add.type.headers: false
```

Consumidor:

```yaml
spring.kafka.consumer.properties.spring.json.use.type.headers: false
spring.kafka.consumer.properties.spring.json.value.default.type: com.acme.shop.consumer.event.OrderCreatedEvent
```

El consumidor decide el tipo. Simple y sin acoplamiento. Limitación: un topic, un tipo. Es
una restricción sana en la mayoría de los casos.

### Opción 3 — Tu propia cabecera de tipo (la que escala)

Es lo que hicimos con `X-Event-Type` en el módulo 06. Una cabecera **tuya**, con un nombre
lógico de dominio (`shop.orders.created`), independiente del lenguaje y del framework.
Cualquier consumidor — Java, Python, Go — puede enrutar por ella.

```java
@KafkaListener(topics = "${app.topics.orders-created}")
public void onEvent(ConsumerRecord<String, byte[]> record) {
    String type = header(record, EventHeaders.EVENT_TYPE);
    int version = Integer.parseInt(header(record, EventHeaders.EVENT_VERSION));

    switch (type) {
        case "shop.orders.created" -> handleCreated(record.value(), version);
        case "shop.orders.cancelled" -> handleCancelled(record.value(), version);
        default -> log.warn("Tipo desconocido {}; ignorado", type);
    }
}
```

> **Regla de oro.** Nunca dejes que el nombre de una clase Java forme parte de un contrato
> público. Los nombres de clase son detalles de implementación.

### Seguridad: `trusted.packages`

```yaml
spring.json.trusted.packages: "com.acme.shop.*"
```

`JsonDeserializer` instancia clases a partir de una cabecera **controlada por el emisor**.
Con `trusted.packages: "*"` (que se ve demasiado en tutoriales) abres la puerta a
deserialización insegura. Restringe siempre a tus paquetes.

---

## 8.4 Diseño del evento: envelope + payload

Separa metadatos técnicos de datos de negocio. Es la estructura que aguanta el paso del
tiempo:

```json
{
  "eventId": "uuid",
  "eventType": "shop.orders.created",
  "eventVersion": 1,
  "occurredAt": "2026-08-19T14:32:11.482Z",
  "producer": "order-service@2.14.0",
  "correlationId": "req-88f21ac0",
  "causationId": "uuid-del-evento-anterior",
  "data": { }
}
```

Ventajas concretas: puedes enrutar sin conocer el payload; el `eventId` permite deduplicar;
`correlationId` + `causationId` reconstruyen el árbol causal; y `eventVersion` te da un
punto de decisión explícito cuando el esquema cambia.

En los módulos 06 y 07 aplanamos el envelope dentro del record por simplicidad didáctica.
En un sistema real, considera anidar bajo `data` o usar una clase genérica:

```java
public record EventEnvelope<T>(
        String eventId,
        String eventType,
        int eventVersion,
        Instant occurredAt,
        String producer,
        String correlationId,
        String causationId,
        T data
) {}
```

---

## 8.5 Compatibilidad: las reglas que no se negocian

Un esquema evoluciona. La pregunta es si lo hace rompiendo cosas o no.

### Compatibilidad hacia atrás (BACKWARD)

*Un consumidor con el esquema nuevo puede leer datos escritos con el esquema viejo.*

Permite **actualizar consumidores primero**. Es la política más común.

✅ Añadir un campo **con valor por defecto**
✅ Eliminar un campo que tenía valor por defecto

### Compatibilidad hacia delante (FORWARD)

*Un consumidor con el esquema viejo puede leer datos escritos con el esquema nuevo.*

Permite **actualizar productores primero**. Es lo que necesitas cuando no controlas a los
consumidores.

✅ Añadir un campo
✅ Eliminar un campo con valor por defecto

### FULL

Ambas. La más restrictiva y la más segura para eventos públicos entre equipos.

### La tabla que hay que pegar en la pared

| Cambio | ¿Seguro? | Nota |
|---|---|---|
| Añadir campo **opcional / con default** | ✅ | el cambio seguro por excelencia |
| Añadir campo **obligatorio** | ❌ | los eventos viejos no lo tienen |
| Eliminar campo opcional | ⚠️ | seguro si nadie lo usa; compruébalo |
| Eliminar campo obligatorio | ❌ | rompe a todo el mundo |
| Renombrar un campo | ❌ | es eliminar + añadir |
| Cambiar el tipo (`int` → `long`) | ⚠️ | a veces permitido; verifícalo |
| Cambiar el tipo (`String` → objeto) | ❌ | nunca |
| Añadir valor a un enum | ⚠️ | rompe consumidores que no lo conocen |
| Cambiar la unidad o el significado | ❌❌ | **lo peor**: compila y produce datos erróneos en silencio |

Esa última fila merece énfasis. Cambiar `totalAmount` de euros a céntimos sin cambiar el
nombre del campo no rompe ninguna deserialización: simplemente hace que todos los
consumidores calculen mal durante semanas hasta que alguien lo note. Si cambia el
significado, cambia el nombre.

### Qué hace posible la compatibilidad hacia atrás en JSON

```java
@JsonIgnoreProperties(ignoreUnknown = true)   // ← esto
public record OrderCreatedEvent(...) {}
```

Sin esa anotación, en cuanto el productor añada un campo, **todos los consumidores fallan**
con `UnrecognizedPropertyException`. Es una línea que evita un incidente.

Alternativa global en el consumidor:

```yaml
spring:
  jackson:
    deserialization:
      fail-on-unknown-properties: false
```

---

## 8.6 Versionado de eventos: las tres estrategias

### Estrategia A — Solo cambios compatibles (la mayoría del tiempo)

Añades campos opcionales, nunca quitas ni renombras. Un solo topic, una sola versión.
Es lo que debes hacer el 95% de las veces.

### Estrategia B — Versión en el topic (para cambios rompedores)

```
shop.orders.created.v1     ← productor sigue publicando
shop.orders.created.v2     ← nuevo esquema
```

Proceso de migración:

1. El productor publica en **ambos** topics (doble escritura temporal).
2. Los consumidores migran a v2 a su ritmo, uno a uno.
3. Cuando el lag de v1 es cero y nadie lo consume, se deja de publicar y se archiva.

Es la opción limpia, y la más honesta con los equipos consumidores: nadie se ve forzado a
migrar en una fecha que no eligió.

### Estrategia C — Versión en el evento (upcasting)

Un solo topic, eventos con `eventVersion` distinto, y el consumidor normaliza:

```java
public OrderCreatedEvent upcast(JsonNode raw) {
    int version = raw.path("eventVersion").asInt(1);
    return switch (version) {
        case 1 -> upcastV1toV2(raw);
        case 2 -> parseV2(raw);
        default -> throw new UnsupportedEventVersionException(version);
    };
}
```

Potente y flexible, pero acumula deuda: en tres años tendrás una escalera de upcasters que
nadie se atreve a tocar. Úsalo cuando el replay de histórico sea un requisito real (event
sourcing).

**Recomendación práctica:** A por defecto, B para rupturas, C solo si haces event sourcing.

---

## 8.7 Serializadores y deserializadores propios

A veces necesitas control total: cifrado de campos, compresión propia, o un formato legacy.

```java
package com.acme.shop.producer.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Serializer;

import java.nio.charset.StandardCharsets;

public class DomainEventSerializer implements Serializer<Object> {

    private final ObjectMapper mapper;

    public DomainEventSerializer(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public byte[] serialize(String topic, Object data) {
        return serialize(topic, null, data);
    }

    @Override
    public byte[] serialize(String topic, Headers headers, Object data) {
        if (data == null) return null;          // tombstone
        try {
            // Aquí podrías cifrar campos sensibles antes de serializar
            return mapper.writeValueAsBytes(data);
        } catch (Exception e) {
            throw new SerializationException("No se pudo serializar para el topic " + topic, e);
        }
    }
}
```

Registro:

```java
@Bean
ProducerFactory<String, Object> producerFactory(KafkaProperties props, ObjectMapper mapper) {
    var factory = new DefaultKafkaProducerFactory<String, Object>(
            props.buildProducerProperties(null));
    factory.setValueSerializer(new DomainEventSerializer(mapper));
    return factory;
}
```

> **Un `null` como valor es un tombstone**, no un error. En topics compactados significa
> "esta clave ha sido borrada". Tu deserializador debe tratarlo como válido, no lanzar.

---

## 8.8 `ObjectMapper`: configúralo o te morderá

```java
package com.acme.shop.producer.config;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.springframework.boot.autoconfigure.jackson.Jackson2ObjectMapperBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class JacksonConfig {

    @Bean
    Jackson2ObjectMapperBuilderCustomizer eventMapperCustomizer() {
        return builder -> builder
                // Fechas ISO-8601 en lugar de epoch numérico: legible e interoperable
                .featuresToDisable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                // Tolerar campos nuevos: es la mitad de la compatibilidad hacia atrás
                .featuresToDisable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                // No emitir nulls: eventos más pequeños y menos ambiguos
                .serializationInclusion(JsonInclude.Include.NON_NULL);
    }
}
```

**Los tres errores clásicos con fechas:**

1. `WRITE_DATES_AS_TIMESTAMPS` activo → publicas `1755614331482`. Ilegible y ambiguo (¿ms o
   s?). Desactívalo.
2. Usar `LocalDateTime` en eventos → **sin zona horaria**. Dos servicios en zonas distintas
   interpretan lo mismo de forma diferente. Usa siempre `Instant` o `OffsetDateTime`.
3. Serializar `BigDecimal` como `double` → pierdes precisión en importes. Jackson lo hace
   bien por defecto; no lo cambies.

---

## 8.9 Clase compartida vs clase duplicada

| | Módulo compartido (`shop-events.jar`) | Clase duplicada por servicio |
|---|---|---|
| Consistencia | garantizada | por convención |
| Duplicación | ninguna | sí |
| Acoplamiento de despliegue | **alto** — subir versión coordina releases | ninguno |
| Refactor accidental | fácil romper a todos | imposible |
| Consumidores no-Java | no sirve | irrelevante |
| Velocidad inicial | mayor | menor |

El módulo compartido es tentador y es la trampa clásica: convierte el JAR en un
monolito distribuido. Un cambio en él necesita coordinar N despliegues, que es exactamente
lo que EDA pretendía evitar.

**Punto medio pragmático:** un módulo compartido con **solo los tipos de evento**, sin
lógica, versionado semánticamente y con reglas estrictas de solo-añadir. Funciona si hay
disciplina. Cuando no la hay — y a menudo no la hay — duplica.

**La solución definitiva a este dilema es Schema Registry** (módulo 13): el contrato vive
en un servicio central, la compatibilidad se verifica automáticamente antes de publicar, y
cada equipo genera su clase desde el esquema en el lenguaje que quiera.

---

## 8.10 Checklist de diseño de un evento

Antes de publicar un tipo de evento nuevo en producción:

- [ ] El nombre está en **pasado** (`OrderCreated`, no `CreateOrder`).
- [ ] Tiene `eventId` único (permite deduplicación).
- [ ] Tiene `occurredAt` como `Instant`/UTC (tiempo del hecho, no de publicación).
- [ ] Tiene `correlationId` (trazabilidad de extremo a extremo).
- [ ] Tiene `eventVersion`.
- [ ] Lleva los datos que un consumidor razonable necesita, sin obligarle a llamar de vuelta.
- [ ] **No** lleva datos personales innecesarios (GDPR: el log es inmutable y retenido).
- [ ] Los consumidores toleran campos desconocidos (`ignoreUnknown = true`).
- [ ] El nombre del topic sigue la convención y lleva versión.
- [ ] La clave del registro es la unidad de orden correcta.
- [ ] El esquema está documentado en un sitio que la gente encuentra.
- [ ] Existe un plan explícito para el primer cambio rompedor.

> **⚠️ GDPR y el derecho al olvido.** Un evento en un topic con retención larga es
> prácticamente inmutable. Si contiene datos personales, "bórrame" es técnicamente
> difícil. Dos patrones habituales: (1) **crypto-shredding** — cifra los datos personales
> con una clave por usuario y destruye la clave; (2) referencia por ID y guarda los datos
> personales en un almacén borrable. Decide esto **antes** de publicar, no después de la
> primera solicitud de borrado.

---

## Puntos clave del módulo

1. El evento es un contrato que sobrevivirá a quien lo escribió. Diséñalo como API pública.
2. Nunca metas nombres de clase Java en el contrato. Usa alias lógicos o tu propia cabecera
   de tipo.
3. `@JsonIgnoreProperties(ignoreUnknown = true)` en todos los consumidores. Una línea, un
   incidente menos.
4. Añadir campos opcionales es seguro; renombrar, eliminar y **cambiar el significado** no.
   Lo último es lo peor porque no falla.
5. Versiona en el nombre del topic cuando rompas. Doble publicación durante la migración.
6. `Instant`, no `LocalDateTime`. ISO-8601, no epoch.
7. El módulo compartido de eventos es un monolito distribuido disfrazado. Schema Registry
   es la salida.

---

[← 07 Consumidor](07-proyecto-consumidor.md) · [Índice](README.md) · [Siguiente: Particiones y offsets →](09-particiones-grupos-offsets.md)
