# 10 — Resiliencia: reintentos, error handling y Dead Letter Topics

[← 09 Particiones](09-particiones-grupos-offsets.md) · [Índice](README.md) · [Siguiente: Idempotencia y EOS →](11-idempotencia-transacciones-eos.md)

---

Este es el módulo más importante de la guía. Un consumidor Kafka que no gestiona errores
explícitamente no está en producción: está esperando su turno para caerse.

Todo el código de este módulo va en el proyecto **`order-consumer`**.

---

## 10.1 El problema fundamental

En una cola tradicional, un mensaje que falla se aísla en la DLQ y el resto sigue. En Kafka
**no existe el concepto de "mensaje pendiente"**: solo hay un offset que avanza.

```
Partición 0:  [1000][1001][1002][1003][1004][1005] ...
                       ▲
                       └── el 1001 falla siempre
```

Si no haces nada:

- El offset no avanza.
- El siguiente `poll()` trae el 1001 otra vez.
- Falla otra vez.
- Los offsets 1002+ **nunca se procesan**.
- El lag crece indefinidamente.

Esto es un *poison pill*, y bloquea **toda la partición**, no un mensaje. Con
`concurrency: 3` y 3 particiones, un tercio de tu tráfico se detiene.

La contrapartida es el orden: precisamente porque Kafka no puede saltarse un registro para
procesar el siguiente, garantiza el orden. Gestionar esto es tu trabajo.

---

## 10.2 Clasificar errores: el paso previo a todo

Ninguna política de reintentos tiene sentido sin esta clasificación:

| Tipo | Ejemplos | Reintentar | Destino final |
|---|---|---|---|
| **Transitorio** | timeout de red, BD saturada, 503, `OptimisticLockException` | **sí**, con backoff | éxito, o DLT tras N intentos |
| **Permanente** | JSON corrupto, campo obligatorio ausente, regla de negocio violada, cliente inexistente | **no** | DLT inmediato |
| **Envenenado** | no deserializa | **no** | DLT inmediato |
| **Catastrófico** | BD caída, credenciales caducadas, `OutOfMemoryError` | ni reintentar ni DLT | **parar el consumidor** |

La cuarta fila es la que la gente olvida y la que más daño hace. Si tu base de datos está
caída, reintentar 3 veces y enviar al DLT convierte una caída de 5 minutos en **miles de
registros en el DLT** que alguien tendrá que reprocesar a mano. Lo correcto es parar el
consumidor: el lag crece, la alerta salta, y cuando la BD vuelve, todo se procesa
normalmente sin intervención.

> **La regla:** el DLT es para registros que *individualmente* no se pueden procesar. No es
> para fallos de infraestructura. Si todos los registros fallan, el problema no son los
> registros.

---

## 10.3 Reintentos bloqueantes: `DefaultErrorHandler`

Es el mecanismo por defecto y el adecuado para reintentos **cortos** (segundos).

**`.../consumer/config/KafkaErrorHandlingConfig.java`**

```java
package com.acme.shop.consumer.config;

import com.acme.shop.consumer.service.exception.InvalidOrderException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.converter.ConversionException;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.messaging.converter.MessageConversionException;
import org.springframework.util.backoff.ExponentialBackOffWithMaxRetries;

import java.nio.charset.StandardCharsets;

@Configuration
public class KafkaErrorHandlingConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandlingConfig.class);

    /**
     * Publica el registro fallido en <topic-original>.DLT, manteniendo la misma
     * partición que tenía en el topic original (útil para depurar).
     */
    @Bean
    DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            KafkaOperations<String, Object> template,
            @Value("${app.topics.orders-created-dlt}") String dltTopic) {

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                template,
                (record, exception) -> {
                    log.error("→ DLT: topic={} p{}@{} key={} causa={}",
                            record.topic(), record.partition(), record.offset(),
                            record.key(), rootCause(exception).toString());
                    // Si el DLT tiene menos particiones que el original, usa -1
                    // para dejar que Kafka elija: new TopicPartition(dltTopic, -1)
                    return new TopicPartition(dltTopic, record.partition());
                });

        // Cabeceras propias además de las que añade Spring automáticamente
        recoverer.setHeadersFunction((record, ex) -> {
            var headers = new org.apache.kafka.common.header.internals.RecordHeaders();
            headers.add("X-DLT-Root-Cause",
                    rootCause(ex).getClass().getName().getBytes(StandardCharsets.UTF_8));
            headers.add("X-DLT-Failed-At",
                    java.time.Instant.now().toString().getBytes(StandardCharsets.UTF_8));
            headers.add("X-DLT-Consumer-Group",
                    "order-processing-group".getBytes(StandardCharsets.UTF_8));
            return headers;
        });

        return recoverer;
    }

    @Bean
    DefaultErrorHandler defaultErrorHandler(DeadLetterPublishingRecoverer recoverer) {

        // 4 reintentos: 1s → 2s → 4s → 8s (máximo 10s), y luego al DLT
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(4);
        backOff.setInitialInterval(1_000L);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(10_000L);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);

        // ---- Errores PERMANENTES: al DLT sin reintentar ----
        handler.addNotRetryableExceptions(
                InvalidOrderException.class,
                DeserializationException.class,
                MessageConversionException.class,
                ConversionException.class,
                IllegalArgumentException.class,
                NullPointerException.class,
                ClassCastException.class
        );

        // Traza de cada intento fallido
        handler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("Intento {} fallido para key={} p{}@{}: {}",
                        deliveryAttempt, record.key(), record.partition(),
                        record.offset(), ex.getMessage()));

        // Un solo log por registro fallido en vez de uno por cada uno del lote
        handler.setLogLevel(org.springframework.kafka.KafkaException.Level.WARN);

        return handler;
    }

    static Throwable rootCause(Throwable t) {
        Throwable cause = t;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        return cause;
    }
}
```

Spring Boot detecta automáticamente el bean `DefaultErrorHandler` y lo aplica a la
`ConcurrentKafkaListenerContainerFactory` autoconfigurada. No hay que cablearlo a mano.

### Habilitar la cabecera de intento de entrega

```yaml
spring:
  kafka:
    listener:
      # Expone KafkaHeaders.DELIVERY_ATTEMPT en el listener
      # (útil para decidir según el número de intento)
      # En YAML de Boot: no hay propiedad directa; se activa por código:
```

```java
@Bean
ContainerCustomizer<String, Object, ConcurrentMessageListenerContainer<String, Object>>
        deliveryAttemptCustomizer() {
    return container -> container.getContainerProperties().setDeliveryAttemptHeader(true);
}
```

Y en el listener:

```java
public void onOrderCreated(@Payload OrderCreatedEvent event,
                           @Header(name = KafkaHeaders.DELIVERY_ATTEMPT, required = false) Integer attempt) {
    if (attempt != null && attempt > 1) {
        log.info("Reintento {} para {}", attempt, event.orderId());
    }
    ...
}
```

### Cabeceras que añade el `DeadLetterPublishingRecoverer`

Automáticamente, sin que hagas nada:

| Cabecera (constante en `KafkaHeaders`) | Contenido |
|---|---|
| `DLT_ORIGINAL_TOPIC` | topic de origen |
| `DLT_ORIGINAL_PARTITION` | partición de origen |
| `DLT_ORIGINAL_OFFSET` | offset de origen |
| `DLT_ORIGINAL_TIMESTAMP` | timestamp original |
| `DLT_ORIGINAL_CONSUMER_GROUP` | grupo que falló |
| `DLT_EXCEPTION_FQCN` | clase de la excepción |
| `DLT_EXCEPTION_MESSAGE` | mensaje de la excepción |
| `DLT_EXCEPTION_STACKTRACE` | traza completa |

Esto es lo que hace que un DLT sea depurable en lugar de un cementerio de bytes.

### Lo que hay que saber de los reintentos bloqueantes

**Bloquean la partición.** Durante los 15 segundos de backoff, esa partición no procesa
nada más. Con `concurrency: 3`, un tercio del throughput parado.

**Compiten con `max.poll.interval.ms`.** Los reintentos ocurren en el hilo del listener.
Versiones recientes de Spring Kafka mitigan el riesgo pausando el consumidor durante el
backoff para no ser expulsado del grupo, pero el bloqueo de la partición sigue ahí.

**Por eso el backoff bloqueante debe ser corto.** Regla práctica: **si el backoff total
supera unos pocos segundos, usa reintentos no bloqueantes.**

### Errores catastróficos: parar en lugar de vaciar al DLT

```java
package com.acme.shop.consumer.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.CommonDelegatingErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;

import java.util.Map;

@Configuration
public class DelegatingErrorHandlingConfig {

    /**
     * Enruta según el tipo de excepción:
     *   - fallo de infraestructura → PARAR el contenedor (que salte la alerta)
     *   - todo lo demás           → reintentos + DLT
     */
    @Bean
    CommonDelegatingErrorHandler delegatingErrorHandler(DefaultErrorHandler defaultHandler) {

        CommonDelegatingErrorHandler delegating = new CommonDelegatingErrorHandler(defaultHandler);

        delegating.setErrorHandlers(Map.of(
                DataAccessResourceFailureException.class, new CommonContainerStoppingErrorHandler(),
                java.sql.SQLTransientConnectionException.class, new CommonContainerStoppingErrorHandler()
        ));

        return delegating;
    }
}
```

> **⚠️ Producción.** Si registras este bean, elimina o marca como `@Primary` uno de los
> dos: no puede haber dos `CommonErrorHandler` candidatos. Y si paras el contenedor,
> **necesitas una alerta** sobre `spring.kafka.listener` / el health check, o el sistema se
> quedará parado en silencio. Un contenedor parado sin alerta es peor que un DLT lleno.

---

## 10.4 Reintentos no bloqueantes: `@RetryableTopic`

La solución de Spring Kafka al bloqueo de partición: el registro fallido se **publica en
un topic de reintento** y el original avanza inmediatamente.

```mermaid
flowchart TD
    T0[["shop.orders.created.v1<br/>topic principal"]] -- falla --> T1[["shop.orders.created.v1-retry-0<br/>espera 1 s"]]
    T1 -- falla --> T2[["shop.orders.created.v1-retry-1<br/>espera 5 s"]]
    T2 -- falla --> T3[["shop.orders.created.v1-retry-2<br/>espera 25 s"]]
    T3 -- falla --> DLT[["shop.orders.created.v1-dlt"]]
    T0 -. "el offset avanza al instante" .-> NEXT(["siguiente registro<br/>el topic principal NUNCA se bloquea"])
```

Cada topic de reintento tiene su propio consumidor y su propio delay. **El topic principal
nunca se bloquea.**

**`.../consumer/listener/RetryableOrderListener.java`**

```java
package com.acme.shop.consumer.listener;

import com.acme.shop.consumer.event.OrderCreatedEvent;
import com.acme.shop.consumer.service.OrderProcessingService;
import com.acme.shop.consumer.service.exception.InvalidOrderException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.retrytopic.SameIntervalTopicReuseStrategy;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

@Component
public class RetryableOrderListener {

    private static final Logger log = LoggerFactory.getLogger(RetryableOrderListener.class);

    private final OrderProcessingService processingService;

    public RetryableOrderListener(OrderProcessingService processingService) {
        this.processingService = processingService;
    }

    @RetryableTopic(
            attempts = "4",                              // 1 original + 3 reintentos
            backoff = @Backoff(delay = 1_000, multiplier = 5.0, maxDelay = 60_000),

            // Reintentar SOLO estos; el resto va directo al DLT
            include = { com.acme.shop.consumer.service.exception.TransientProcessingException.class },
            exclude = { InvalidOrderException.class },

            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            autoCreateTopics = "true",                   // false en producción
            numPartitions = "3",
            replicationFactor = "1",                     // 3 en producción

            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            sameIntervalTopicReuseStrategy = SameIntervalTopicReuseStrategy.SINGLE_TOPIC,

            // Grupo propio para los topics de reintento
            kafkaTemplate = "kafkaTemplate"
    )
    @KafkaListener(
            id = "retryable-orders-listener",
            topics = "${app.topics.orders-created}",
            groupId = "order-retryable-group",
            autoStartup = "${app.listeners.retryable.enabled:false}"
    )
    public void onOrderCreated(OrderCreatedEvent event,
                               @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                               @Header(name = KafkaHeaders.DELIVERY_ATTEMPT, required = false) Integer attempt) {

        log.info("Procesando {} desde {} (intento {})", event.orderId(), topic, attempt);
        processingService.process(event, -1, -1);
    }

    /**
     * Se invoca cuando se agotan los reintentos o el error es no reintentable.
     * Aquí NO se relanza la excepción: si lo haces, el registro vuelve al DLT
     * en bucle.
     */
    @DltHandler
    public void onDlt(OrderCreatedEvent event,
                      ConsumerRecord<String, OrderCreatedEvent> record,
                      @Header(KafkaHeaders.ORIGINAL_TOPIC) String originalTopic,
                      @Header(KafkaHeaders.EXCEPTION_MESSAGE) String exceptionMessage,
                      @Header(name = KafkaHeaders.EXCEPTION_FQCN, required = false) String exceptionClass) {

        log.error("DLT ← pedido {} (origen {}, causa {}: {})",
                event != null ? event.orderId() : "?", originalTopic, exceptionClass, exceptionMessage);

        // Acciones típicas aquí:
        //  - persistir en una tabla de incidencias para revisión manual
        //  - incrementar un contador Micrometer (métrica + alerta)
        //  - notificar al equipo responsable del dominio
        //  - abrir un ticket automáticamente
    }
}
```

Activa el listener en `application.yml` cuando quieras probarlo:

```yaml
app:
  listeners:
    retryable:
      enabled: true
```

### Configuración global equivalente (sin anotaciones)

Más flexible y, a mi juicio, preferible en proyectos grandes: la política de reintentos
deja de estar dispersa por los listeners.

```java
package com.acme.shop.consumer.config;

import com.acme.shop.consumer.service.exception.InvalidOrderException;
import com.acme.shop.consumer.service.exception.TransientProcessingException;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
import org.springframework.kafka.retrytopic.RetryTopicConfigurationBuilder;
import org.springframework.kafka.support.serializer.DeserializationException;

@Configuration
public class RetryTopicConfig {

    @Bean
    RetryTopicConfiguration ordersRetryTopicConfiguration(KafkaTemplate<String, Object> template) {
        return RetryTopicConfigurationBuilder
                .newInstance()
                .includeTopic("shop.orders.created.v1")
                .maxAttempts(4)
                .exponentialBackoff(1_000, 5.0, 60_000)
                .retryOn(TransientProcessingException.class)
                .notRetryOn(InvalidOrderException.class)
                .notRetryOn(DeserializationException.class)
                .autoCreateTopics(true, 3, (short) 1)
                .listenerFactory("kafkaListenerContainerFactory")
                .dltSuffix(".DLT")
                .create(template);
    }
}
```

### Bloqueante vs no bloqueante: cuándo cada uno

| | Bloqueante (`DefaultErrorHandler`) | No bloqueante (`@RetryableTopic`) |
|---|---|---|
| Bloquea la partición | **sí** | no |
| Preserva el orden | **sí** | **no** |
| Topics extra | no | uno por nivel de reintento |
| Backoff largo (minutos) | inviable | natural |
| Complejidad | baja | media |
| Depuración | simple | hay que mirar varios topics |

**La decisión se reduce a una pregunta: ¿el orden importa?**

Si `OrderConfirmed` debe procesarse después de `OrderCreated` y el primero se va a un topic
de reintento, el segundo se procesará antes. Has roto el orden. Para flujos donde eso es
inaceptable, reintentos bloqueantes cortos y al DLT rápido.

**Estrategia híbrida, que es la que suelo recomendar:**

```mermaid
flowchart TD
    A["DefaultErrorHandler<br/>2 reintentos rápidos · 500 ms y 1 s"] --> B{"¿sigue fallando?"}
    B -- no --> OK(["procesado"])
    B -- "sí · cubre parpadeos de red" --> C["@RetryableTopic o publicación manual<br/>a un topic de reintento"]
    C --> D{"¿sigue fallando?"}
    D -- no --> OK
    D -- "sí · cubre caídas más largas" --> DLT[["DLT"]]
```

---

## 10.5 Circuit breaker: no martillear un sistema caído

Reintentar contra un servicio caído lo mantiene caído. Un circuit breaker corta el flujo y
deja que se recupere.

**`.../consumer/service/InventoryClient.java`**

```java
package com.acme.shop.consumer.service;

import com.acme.shop.consumer.service.exception.TransientProcessingException;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class InventoryClient {

    private static final Logger log = LoggerFactory.getLogger(InventoryClient.class);

    @CircuitBreaker(name = "inventory", fallbackMethod = "reserveFallback")
    @Retry(name = "inventory")
    public void reserve(String orderId, String sku, int quantity) {
        // Llamada HTTP real al servicio de inventario
        log.debug("Reservando {} x {} para {}", quantity, sku, orderId);
    }

    /**
     * Con el circuito ABIERTO se lanza una excepción transitoria: el error handler
     * de Kafka reintentará más tarde, y mientras tanto no bombardeamos al servicio.
     */
    private void reserveFallback(String orderId, String sku, int quantity, Throwable t) {
        log.warn("Circuito abierto para inventario; se aplaza {} ({})", orderId, t.toString());
        throw new TransientProcessingException("Inventario no disponible para " + orderId, t);
    }
}
```

```yaml
resilience4j:
  circuitbreaker:
    instances:
      inventory:
        sliding-window-type: COUNT_BASED
        sliding-window-size: 20
        minimum-number-of-calls: 10
        failure-rate-threshold: 50           # 50% de fallos → abrir
        wait-duration-in-open-state: 30s
        permitted-number-of-calls-in-half-open-state: 3
        automatic-transition-from-open-to-half-open-enabled: true
  retry:
    instances:
      inventory:
        max-attempts: 3
        wait-duration: 200ms
        exponential-backoff-multiplier: 2
```

### Mejor todavía: pausar el consumidor cuando el circuito se abre

Enviar cientos de registros al DLT porque un servicio externo lleva 5 minutos caído es un
antipatrón. Lo correcto es **dejar de consumir** y esperar.

```java
package com.acme.shop.consumer.service;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.stereotype.Component;

@Component
public class CircuitBreakerConsumerControl {

    private static final Logger log = LoggerFactory.getLogger(CircuitBreakerConsumerControl.class);
    private static final String LISTENER_ID = "orders-created-listener";

    private final CircuitBreakerRegistry registry;
    private final KafkaListenerEndpointRegistry listenerRegistry;

    public CircuitBreakerConsumerControl(CircuitBreakerRegistry registry,
                                         KafkaListenerEndpointRegistry listenerRegistry) {
        this.registry = registry;
        this.listenerRegistry = listenerRegistry;
    }

    @PostConstruct
    void wire() {
        CircuitBreaker cb = registry.circuitBreaker("inventory");
        cb.getEventPublisher().onStateTransition(event -> {
            var to = event.getStateTransition().getToState();
            var container = listenerRegistry.getListenerContainer(LISTENER_ID);
            if (container == null) return;

            switch (to) {
                case OPEN -> {
                    log.error("Circuito ABIERTO → pausando el consumo de pedidos");
                    container.pause();
                }
                case CLOSED, HALF_OPEN -> {
                    log.info("Circuito {} → reanudando el consumo", to);
                    container.resume();
                }
                default -> { }
            }
        });
    }
}
```

Resultado: cuando el servicio externo cae, el lag crece (visible, alertable) y **ningún
registro se pierde ni acaba en el DLT**. Cuando se recupera, el consumo se reanuda solo y
el lag baja. Esto es resiliencia de verdad.

---

## 10.6 Gestionar el Dead Letter Topic

Un DLT sin proceso de gestión es un cementerio. Necesitas tres cosas: visibilidad,
clasificación y reprocesamiento.

### Consumidor del DLT con métricas

**`.../consumer/listener/DeadLetterListener.java`**

```java
package com.acme.shop.consumer.listener;

import com.acme.shop.consumer.dlt.DeadLetterRecord;
import com.acme.shop.consumer.dlt.DeadLetterStore;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

@Component
public class DeadLetterListener {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterListener.class);

    private final DeadLetterStore store;
    private final MeterRegistry meterRegistry;

    public DeadLetterListener(DeadLetterStore store, MeterRegistry meterRegistry) {
        this.store = store;
        this.meterRegistry = meterRegistry;
    }

    @KafkaListener(
            id = "dlt-listener",
            topics = "${app.topics.orders-created-dlt}",
            groupId = "order-dlt-monitor-group",
            properties = {
                // El DLT puede contener basura: leer como bytes crudos, nunca deserializar
                "value.deserializer=org.apache.kafka.common.serialization.ByteArrayDeserializer",
                "spring.deserializer.value.delegate.class=org.apache.kafka.common.serialization.ByteArrayDeserializer"
            })
    public void onDeadLetter(ConsumerRecord<String, byte[]> record,
                             @Header(name = KafkaHeaders.DLT_ORIGINAL_TOPIC, required = false) byte[] originalTopic,
                             @Header(name = KafkaHeaders.DLT_EXCEPTION_FQCN, required = false) byte[] exceptionFqcn,
                             @Header(name = KafkaHeaders.DLT_EXCEPTION_MESSAGE, required = false) byte[] exceptionMsg,
                             @Header(name = KafkaHeaders.DLT_ORIGINAL_OFFSET, required = false) byte[] originalOffset) {

        String exceptionClass = str(exceptionFqcn, "unknown");

        DeadLetterRecord dlr = new DeadLetterRecord(
                record.key(),
                new String(record.value() == null ? new byte[0] : record.value(), StandardCharsets.UTF_8),
                str(originalTopic, "unknown"),
                exceptionClass,
                str(exceptionMsg, ""),
                record.partition(),
                record.offset(),
                Instant.ofEpochMilli(record.timestamp())
        );

        store.add(dlr);

        Counter.builder("kafka.dlt.records")
                .tag("topic", dlr.originalTopic())
                .tag("exception", shortName(exceptionClass))
                .register(meterRegistry)
                .increment();

        log.error("[DLT] key={} origen={} excepción={} mensaje={}",
                dlr.key(), dlr.originalTopic(), exceptionClass, dlr.exceptionMessage());
    }

    private static String str(byte[] bytes, String fallback) {
        return bytes == null ? fallback : new String(bytes, StandardCharsets.UTF_8);
    }

    private static String shortName(String fqcn) {
        int i = fqcn.lastIndexOf('.');
        return i < 0 ? fqcn : fqcn.substring(i + 1);
    }
}
```

**`.../consumer/dlt/DeadLetterRecord.java`**

```java
package com.acme.shop.consumer.dlt;

import java.time.Instant;

public record DeadLetterRecord(
        String key,
        String payload,
        String originalTopic,
        String exceptionClass,
        String exceptionMessage,
        int dltPartition,
        long dltOffset,
        Instant failedAt
) {}
```

**`.../consumer/dlt/DeadLetterStore.java`**

```java
package com.acme.shop.consumer.dlt;

import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.stream.Collectors;

/** En producción esto es una tabla, no una cola en memoria. */
@Component
public class DeadLetterStore {

    private static final int MAX = 1000;
    private final ConcurrentLinkedDeque<DeadLetterRecord> records = new ConcurrentLinkedDeque<>();

    public void add(DeadLetterRecord r) {
        records.addFirst(r);
        while (records.size() > MAX) records.removeLast();
    }

    public List<DeadLetterRecord> all() {
        return List.copyOf(records);
    }

    public Map<String, Long> countByException() {
        return records.stream().collect(
                Collectors.groupingBy(DeadLetterRecord::exceptionClass, Collectors.counting()));
    }
}
```

### Reprocesar desde el DLT

**`.../consumer/dlt/DeadLetterReprocessor.java`**

```java
package com.acme.shop.consumer.dlt;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Reenvía registros del DLT al topic original.
 *
 * ⚠️ Antes de reprocesar hay que haber ARREGLADO la causa. Reprocesar sin
 * arreglar solo vuelve a llenar el DLT.
 */
@Service
public class DeadLetterReprocessor {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterReprocessor.class);

    private final ConsumerFactory<String, byte[]> consumerFactory;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String dltTopic;
    private final String targetTopic;

    public DeadLetterReprocessor(ConsumerFactory<String, byte[]> consumerFactory,
                                 KafkaTemplate<String, Object> kafkaTemplate,
                                 @Value("${app.topics.orders-created-dlt}") String dltTopic,
                                 @Value("${app.topics.orders-created}") String targetTopic) {
        this.consumerFactory = consumerFactory;
        this.kafkaTemplate = kafkaTemplate;
        this.dltTopic = dltTopic;
        this.targetTopic = targetTopic;
    }

    /**
     * @param maxRecords    cuántos como máximo
     * @param exceptionFilter reprocesar solo los que fallaron con esta excepción (null = todos)
     * @return número de registros reenviados
     */
    public int reprocess(int maxRecords, String exceptionFilter) {

        int sent = 0;
        try (Consumer<String, byte[]> consumer =
                     consumerFactory.createConsumer("dlt-reprocessor", "reproc-" + System.currentTimeMillis())) {

            List<PartitionInfo> partitions = consumer.partitionsFor(dltTopic);
            List<TopicPartition> tps = partitions.stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition()))
                    .toList();

            consumer.assign(tps);
            consumer.seekToBeginning(tps);

            ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofSeconds(5));

            for (ConsumerRecord<String, byte[]> record : records) {
                if (sent >= maxRecords) break;

                if (exceptionFilter != null && !matchesException(record, exceptionFilter)) {
                    continue;
                }

                ProducerRecord<String, Object> replay =
                        new ProducerRecord<>(targetTopic, record.key(), record.value());

                // Marca de reprocesamiento: permite detectar bucles y auditar
                replay.headers().add("X-Reprocessed-From-DLT",
                        String.valueOf(record.offset()).getBytes(StandardCharsets.UTF_8));
                replay.headers().add("X-Reprocessed-At",
                        java.time.Instant.now().toString().getBytes(StandardCharsets.UTF_8));

                kafkaTemplate.send(replay);
                sent++;
            }
            kafkaTemplate.flush();
            log.warn("Reprocesados {} registros del DLT hacia {}", sent, targetTopic);
        }
        return sent;
    }

    public Map<String, Long> summary() {
        try (Consumer<String, byte[]> consumer =
                     consumerFactory.createConsumer("dlt-summary", "sum-" + System.currentTimeMillis())) {
            List<TopicPartition> tps = consumer.partitionsFor(dltTopic).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            consumer.assign(tps);
            consumer.seekToBeginning(tps);
            return java.util.stream.StreamSupport
                    .stream(consumer.poll(Duration.ofSeconds(5)).spliterator(), false)
                    .collect(Collectors.groupingBy(
                            r -> header(r, "kafka_dlt-exception-fqcn"), Collectors.counting()));
        }
    }

    private boolean matchesException(ConsumerRecord<String, byte[]> record, String filter) {
        return header(record, "kafka_dlt-exception-fqcn").contains(filter);
    }

    private String header(ConsumerRecord<String, byte[]> record, String name) {
        var h = record.headers().lastHeader(name);
        return h == null ? "unknown" : new String(h.value(), StandardCharsets.UTF_8);
    }
}
```

> **Nota:** el valor se reenvía como `byte[]` tal cual, sin deserializar. Es deliberado: un
> registro que llegó al DLT por corrupción no debe volver a intentar deserializarse aquí.
> El `KafkaTemplate` necesita entonces un serializador que acepte `byte[]`; con
> `JsonSerializer` esto falla. La forma limpia es un `KafkaTemplate` dedicado con
> `ByteArraySerializer`:

```java
@Bean
KafkaTemplate<String, byte[]> byteArrayKafkaTemplate(KafkaProperties props) {
    Map<String, Object> config = new HashMap<>(props.buildProducerProperties(null));
    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(config));
}
```

### Endpoint de operación

**`.../consumer/web/DeadLetterController.java`**

```java
package com.acme.shop.consumer.web;

import com.acme.shop.consumer.dlt.DeadLetterRecord;
import com.acme.shop.consumer.dlt.DeadLetterReprocessor;
import com.acme.shop.consumer.dlt.DeadLetterStore;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/dlt")
public class DeadLetterController {

    private final DeadLetterStore store;
    private final DeadLetterReprocessor reprocessor;

    public DeadLetterController(DeadLetterStore store, DeadLetterReprocessor reprocessor) {
        this.store = store;
        this.reprocessor = reprocessor;
    }

    @GetMapping
    public List<DeadLetterRecord> list() {
        return store.all();
    }

    @GetMapping("/stats")
    public Map<String, Long> stats() {
        return store.countByException();
    }

    @PostMapping("/reprocess")
    public Map<String, Object> reprocess(
            @RequestParam(defaultValue = "10") int max,
            @RequestParam(required = false) String exception) {
        int sent = reprocessor.reprocess(max, exception);
        return Map.of("reprocessed", sent);
    }
}
```

> **⚠️ Producción.** Este endpoint reinyecta eventos en el flujo de negocio. Protégelo con
> autenticación y autorización, exige confirmación explícita, y regístralo en auditoría.
> No es un endpoint de debug.

---

## 10.7 Experimentos

**🔬 1 — Ver el reintento y el DLT en acción.**

```bash
curl -X POST http://localhost:8081/api/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"CUST-FAIL","items":[{"sku":"S1","name":"X","quantity":1,"unitPrice":10.00}]}'
```

En los logs del consumidor:

```
Intento 1 fallido para key=ORD-1002 ...: Servicio de inventario no disponible
Intento 2 fallido ...
Intento 3 fallido ...
Intento 4 fallido ...
→ DLT: topic=shop.orders.created.v1 p1@7 key=ORD-1002 causa=TransientProcessingException
[DLT] key=ORD-1002 origen=shop.orders.created.v1 excepción=...TransientProcessingException
```

```bash
curl -s http://localhost:8082/api/dlt | jq
curl -s http://localhost:8082/api/dlt/stats | jq
```

**🔬 2 — Error permanente: directo al DLT.**

```bash
curl -X POST http://localhost:8081/api/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"CUST-POISON","items":[{"sku":"S1","name":"X","quantity":1,"unitPrice":10.00}]}'
```

Cero reintentos. Al DLT inmediatamente, porque `InvalidOrderException` está en
`addNotRetryableExceptions`. Compara los tiempos en los logs con el experimento anterior.

**🔬 3 — El poison pill (¡el importante!).**

Comenta la línea `value-deserializer: ...ErrorHandlingDeserializer` y déjalo en
`JsonDeserializer` directo. Reinicia el consumidor. Ahora inyecta basura:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic shop.orders.created.v1 \
  --property "parse.key=true" --property "key.separator=:"
> ORD-BAD:{esto no es json valido
```

Verás un bucle infinito de `SerializationException` y **la partición completamente
bloqueada**. Los mensajes buenos que envíes después no se procesan. Restaura
`ErrorHandlingDeserializer`, reinicia, y observa cómo el registro corrupto va al DLT y el
resto fluye.

Este experimento explica por qué esa línea de configuración no es negociable.

**🔬 4 — Bloqueo de partición por reintentos.**

Sube el backoff a `initialInterval=10_000` con 4 reintentos (40+ segundos). Envía un
`CUST-FAIL` seguido de 5 pedidos normales **con claves que caigan en la misma partición**.
Observa que los 5 buenos esperan a que el malo agote sus reintentos. Ahora activa
`@RetryableTopic` y repite: el topic principal no se detiene.

**🔬 5 — Circuit breaker.**

Fuerza 10 fallos consecutivos con `CUST-FAIL`. El circuito se abre, el consumidor se pausa,
el lag crece. Espera 30 s: pasa a half-open, se reanuda. Míralo en
`http://localhost:8082/actuator/metrics/resilience4j.circuitbreaker.state`.

---

## 10.8 Árbol de archivos añadidos en este módulo

```
order-consumer/src/main/java/com/acme/shop/consumer/
├── config
│   ├── KafkaConsumerConfig.java              (módulo 07)
│   ├── KafkaErrorHandlingConfig.java         ← nuevo
│   ├── DelegatingErrorHandlingConfig.java    ← nuevo (opcional)
│   └── RetryTopicConfig.java                 ← nuevo (alternativa a @RetryableTopic)
├── dlt                                       ← nuevo paquete
│   ├── DeadLetterRecord.java
│   ├── DeadLetterStore.java
│   └── DeadLetterReprocessor.java
├── listener
│   ├── OrderCreatedListener.java             (módulo 07)
│   ├── ManualAckListener.java                (módulo 07)
│   ├── RetryableOrderListener.java           ← nuevo
│   └── DeadLetterListener.java               ← nuevo
├── service
│   ├── OrderProcessingService.java           (módulo 07)
│   ├── InventoryClient.java                  ← nuevo
│   └── CircuitBreakerConsumerControl.java    ← nuevo
└── web
    ├── ProjectionController.java             (módulo 07)
    └── DeadLetterController.java             ← nuevo
```

---

## 10.9 Árbol de decisión

```mermaid
flowchart TD
    START(["Falló el procesamiento de un registro"]) --> Q1{"¿Es un fallo de INFRAESTRUCTURA?<br/>BD caída, red, credenciales"}
    Q1 -- sí --> A1["PARAR el contenedor + ALERTA<br/>ni reintentos ni DLT"]
    Q1 -- no --> Q2{"¿Es un error PERMANENTE?<br/>dato inválido, regla de negocio"}
    Q2 -- sí --> A2["DLT inmediato<br/>sin reintentos"]
    Q2 -- no --> Q3{"¿Es transitorio por un<br/>servicio externo caído?"}
    Q3 -- sí --> A3["Circuit breaker + container.pause()<br/>ni reintentos ni DLT"]
    Q3 -- no --> Q4{"¿El ORDEN importa?"}
    Q4 -- sí --> A4["DefaultErrorHandler<br/>backoff corto, menos de 5 s → DLT"]
    Q4 -- no --> A5["@RetryableTopic<br/>backoff largo → DLT"]
```

---

## Puntos clave del módulo

1. Un registro fallido bloquea **toda su partición**. Es la diferencia estructural con las
   colas y hay que gestionarla explícitamente.
2. `ErrorHandlingDeserializer` evita el poison pill. Sin él, no hay resiliencia posible.
3. Clasificar errores (transitorio / permanente / catastrófico) es previo a cualquier
   política de reintentos.
4. **Un fallo de infraestructura no va al DLT.** Va a "parar el consumidor y alertar".
5. Reintentos bloqueantes: cortos y preservan el orden. No bloqueantes: largos y lo rompen.
6. Circuit breaker + `container.pause()` es la respuesta correcta cuando cae un servicio
   externo.
7. Un DLT sin consumidor, métricas y flujo de reprocesamiento no sirve para nada.
8. Antes de reprocesar desde el DLT, **arregla la causa**.

---

[← 09 Particiones](09-particiones-grupos-offsets.md) · [Índice](README.md) · [Siguiente: Idempotencia y EOS →](11-idempotencia-transacciones-eos.md)
