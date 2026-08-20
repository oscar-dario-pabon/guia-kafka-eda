# 14 — Observabilidad, métricas y tuning

[← 13 Avro](13-avro-y-schema-registry.md) · [Índice](README.md) · [Siguiente: Testing →](15-testing.md)

---

Un sistema de eventos sin observabilidad es una caja negra donde los mensajes entran y a
veces salen. Este módulo es lo que convierte "creo que funciona" en "sé que funciona".

---

## 14.1 Las métricas que realmente importan

De los cientos de métricas que exponen Kafka y sus clientes, estas son las que van en tu
dashboard principal:

### Consumidor

| Métrica | Qué significa | Alerta |
|---|---|---|
| **`records-lag-max`** | cuánto va por detrás la partición peor | **la métrica #1** |
| `records-consumed-rate` | registros/s consumidos | caída brusca → algo pasa |
| `fetch-latency-avg` | latencia de fetch al broker | latencia de red o broker |
| `commit-latency-avg` | latencia del commit de offsets | |
| **`rebalance-rate-per-hour`** | rebalanceos por hora | **>1/h sostenido = problema** |
| `rebalance-latency-avg` | duración del rebalanceo | |
| `failed-rebalance-rate` | rebalanceos fallidos | siempre debería ser 0 |
| `last-poll-seconds-ago` | tiempo desde el último poll | cerca de `max.poll.interval` = peligro |

### Productor

| Métrica | Qué significa | Alerta |
|---|---|---|
| **`record-error-rate`** | registros que fallaron | **debería ser 0** |
| `record-send-rate` | registros/s enviados | |
| `request-latency-avg` | latencia al broker | |
| **`buffer-available-bytes`** | buffer libre | acercarse a 0 = `send()` bloqueará |
| `record-retry-rate` | reintentos | subida = broker degradado |
| `batch-size-avg` | tamaño medio de lote | muy pequeño = subir `linger.ms` |
| `compression-rate-avg` | ratio de compresión | |

### Broker (JMX)

| Métrica | Qué significa | Alerta |
|---|---|---|
| **`UnderReplicatedPartitions`** | particiones sin todas las réplicas al día | **>0 sostenido = incidente** |
| **`OfflinePartitionsCount`** | particiones sin leader | **>0 = pérdida de servicio** |
| `ActiveControllerCount` | debe ser exactamente 1 en el clúster | ≠1 = split brain |
| `IsrShrinksPerSec` | réplicas saliendo del ISR | picos = broker o red degradados |
| `RequestHandlerAvgIdlePercent` | ociosidad de los hilos de petición | <30% = broker saturado |
| `NetworkProcessorAvgIdlePercent` | ídem para red | <30% = saturado |
| `LogFlushRateAndTimeMs` | latencia de flush a disco | picos = disco lento |

### Aplicación (las tuyas)

| Métrica | Por qué |
|---|---|
| eventos procesados por tipo | volumen de negocio |
| latencia de procesamiento (p50/p95/p99) | detectar degradación |
| **latencia de extremo a extremo** (`occurredAt` → procesado) | lo que percibe el negocio |
| errores por tipo de excepción | qué falla y cuánto |
| **registros enviados al DLT** | debería ser casi 0; cualquier subida es una alerta |

---

## 14.2 Actuator + Micrometer

Con `spring-boot-starter-actuator` y `micrometer-registry-prometheus` (ya en los `pom.xml`
de los módulos 06, 07 y 12), Spring expone automáticamente las métricas de los clientes
Kafka.

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus,kafkastreams
  endpoint:
    health:
      show-details: always
      probes:
        enabled: true          # /health/liveness y /health/readiness (Kubernetes)
  health:
    kafka:
      enabled: true
  metrics:
    tags:
      application: ${spring.application.name}
      environment: ${ENVIRONMENT:local}
  observations:
    key-values:
      application: ${spring.application.name}
  prometheus:
    metrics:
      export:
        enabled: true
```

```bash
curl -s http://localhost:8082/actuator/prometheus | grep kafka_consumer | head -30
curl -s http://localhost:8082/actuator/metrics/kafka.consumer.fetch.manager.records.lag.max | jq
curl -s http://localhost:8082/actuator/health | jq
```

### Métricas de negocio

```java
package com.acme.shop.consumer.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class OrderMetrics {

    private final MeterRegistry registry;
    private final Timer processingTimer;
    private final Timer endToEndTimer;
    private final AtomicLong dltDepth = new AtomicLong();

    public OrderMetrics(MeterRegistry registry) {
        this.registry = registry;

        this.processingTimer = Timer.builder("shop.orders.processing")
                .description("Tiempo de procesamiento de un pedido en el consumidor")
                .publishPercentiles(0.5, 0.95, 0.99)
                .publishPercentileHistogram()
                .register(registry);

        // La métrica que le importa al negocio: desde que el hecho ocurrió
        // hasta que el sistema lo reflejó.
        this.endToEndTimer = Timer.builder("shop.orders.end.to.end")
                .description("Latencia desde occurredAt hasta el fin del procesamiento")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);

        registry.gauge("shop.dlt.depth", dltDepth);
    }

    public <T> T timeProcessing(java.util.function.Supplier<T> work) {
        return processingTimer.record(work);
    }

    public void recordEndToEnd(Instant occurredAt) {
        if (occurredAt != null) {
            endToEndTimer.record(Duration.between(occurredAt, Instant.now()));
        }
    }

    public void countProcessed(String eventType, String tier) {
        Counter.builder("shop.orders.processed")
                .tag("eventType", eventType)
                .tag("customerTier", tier == null ? "unknown" : tier)
                .register(registry)
                .increment();
    }

    public void countError(String eventType, Throwable ex) {
        Counter.builder("shop.orders.errors")
                .tag("eventType", eventType)
                .tag("exception", ex.getClass().getSimpleName())
                .register(registry)
                .increment();
    }

    public void setDltDepth(long depth) {
        dltDepth.set(depth);
    }
}
```

> **Cuidado con la cardinalidad.** Nunca etiquetes con `orderId`, `customerId`, `eventId` o
> cualquier identificador de alta cardinalidad. Cada combinación de etiquetas es una serie
> temporal en Prometheus; un `orderId` como tag genera millones de series y tumba tu
> sistema de métricas. Etiqueta por *categorías* (tipo de evento, tier, clase de
> excepción), nunca por instancias.

---

## 14.3 Tracing distribuido

Es lo que responde "¿por dónde pasó este pedido?" — la pregunta que más veces vas a hacer.

Con `micrometer-tracing-bridge-brave` y las propiedades del módulo 06/07:

```yaml
spring:
  kafka:
    template:
      observation-enabled: true
    listener:
      observation-enabled: true
management:
  tracing:
    sampling:
      probability: 1.0          # 0.01–0.1 en producción
```

Spring inyecta automáticamente la cabecera `traceparent` (W3C Trace Context) en cada
registro producido y la recupera en el consumidor. El resultado:

```mermaid
sequenceDiagram
    autonumber
    participant U as Cliente HTTP
    participant P as order-producer
    participant K as Kafka
    participant C as order-consumer
    participant DB as PostgreSQL
    participant INV as Servicio de inventario

    U->>P: POST /api/orders — 12 ms
    P->>K: send shop.orders.created.v1 — 3 ms
    P-->>U: 202 Accepted
    K->>C: receive shop.orders.created.v1 — 45 ms
    C->>DB: INSERT INTO order_projection — 8 ms
    C->>INV: POST /inventory/reserve — 31 ms
    Note over P,C: mismo traceId 4bf92f3577b34da6a3ce929d0e0e4736<br/>propagado en la cabecera traceparent
```

Exportar a un backend (Zipkin, Tempo, Jaeger):

```xml
<dependency>
    <groupId>io.zipkin.reporter2</groupId>
    <artifactId>zipkin-reporter-brave</artifactId>
</dependency>
```

```yaml
management:
  zipkin:
    tracing:
      endpoint: http://localhost:9411/api/v2/spans
```

```yaml
# Añádelo al docker-compose para probarlo
  zipkin:
    image: openzipkin/zipkin:latest
    container_name: zipkin
    ports: ["9411:9411"]
```

### Logs correlacionados

El patrón de `logback-spring.xml` de los módulos 06 y 07 ya incluye `%X{traceId}`. El
resultado:

```
14:32:11.482 INFO [main] [4bf92f3577b34da6,a3ce929d0e0e4736] OrderService - Pedido creado: ORD-1001
14:32:11.520 INFO [ntainer#0-0-C-1] [4bf92f3577b34da6,00f067aa0ba902b7] OrderProcessingService - Procesado ORD-1001
```

Con el mismo `traceId` en dos servicios distintos, un `grep` en tu agregador de logs te da
el recorrido completo. Es lo que convierte una investigación de dos horas en una de dos
minutos.

---

## 14.4 Monitorizar el lag como se debe

El lag no debe calcularse desde tus aplicaciones. Usa un exportador dedicado.

**`docker/docker-compose.monitoring.yml`**

```yaml
name: kafka-lab

services:

  kafka-exporter:
    image: danielqsj/kafka-exporter:latest
    container_name: kafka-exporter
    command:
      - --kafka.server=kafka:19092
      - --web.listen-address=:9308
    ports: ["9308:9308"]

  prometheus:
    image: prom/prometheus:latest
    container_name: prometheus
    ports: ["9090:9090"]
    volumes:
      - ./prometheus.yml:/etc/prometheus/prometheus.yml:ro

  grafana:
    image: grafana/grafana:latest
    container_name: grafana
    ports: ["3000:3000"]
    environment:
      GF_SECURITY_ADMIN_PASSWORD: admin
      GF_AUTH_ANONYMOUS_ENABLED: "true"
      GF_AUTH_ANONYMOUS_ORG_ROLE: Admin
    depends_on: [prometheus]
```

**`docker/prometheus.yml`**

```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: kafka-exporter
    static_configs:
      - targets: ['kafka-exporter:9308']

  - job_name: spring-apps
    metrics_path: /actuator/prometheus
    static_configs:
      - targets:
          - 'host.docker.internal:8081'   # order-producer
          - 'host.docker.internal:8082'   # order-consumer
          - 'host.docker.internal:8083'   # order-analytics
```

> En Linux, `host.docker.internal` requiere añadir
> `extra_hosts: ["host.docker.internal:host-gateway"]` al servicio `prometheus`.

```bash
docker compose -f docker-compose.yml -f docker-compose.monitoring.yml up -d
```

Grafana en http://localhost:3000. Importa el dashboard **7589** (Kafka Exporter Overview) y
el **4701** (JVM Micrometer).

### Consultas PromQL útiles

```promql
# Lag total por grupo
sum(kafka_consumergroup_lag) by (consumergroup)

# Lag por partición: revela particiones calientes
kafka_consumergroup_lag{consumergroup="order-processing-group"}

# ¿Cuánto tardará en ponerse al día? (segundos)
sum(kafka_consumergroup_lag) by (consumergroup)
  / sum(rate(kafka_consumergroup_current_offset[5m])) by (consumergroup)

# Throughput de producción por topic
sum(rate(kafka_topic_partition_current_offset[5m])) by (topic)

# Errores del productor
rate(kafka_producer_record_error_total[5m])

# Rebalanceos por hora
rate(kafka_consumer_coordinator_rebalance_total[1h]) * 3600

# Latencia p99 de procesamiento
histogram_quantile(0.99, sum(rate(shop_orders_processing_seconds_bucket[5m])) by (le))

# Registros en el DLT (¡esto siempre debe alertar!)
increase(kafka_dlt_records_total[15m])
```

### Alertas mínimas

**`docker/alerts.yml`**

```yaml
groups:
  - name: kafka
    rules:

      - alert: ConsumerLagAlto
        expr: sum(kafka_consumergroup_lag) by (consumergroup) > 10000
        for: 5m
        labels: { severity: warning }
        annotations:
          summary: "El grupo {{ $labels.consumergroup }} acumula {{ $value }} de lag"

      - alert: ConsumerLagCreciendoSinParar
        expr: deriv(sum(kafka_consumergroup_lag) by (consumergroup)[15m:]) > 0
        for: 15m
        labels: { severity: critical }
        annotations:
          summary: "El lag de {{ $labels.consumergroup }} crece de forma sostenida"

      - alert: ConsumerGroupSinMiembros
        expr: kafka_consumergroup_members == 0
        for: 2m
        labels: { severity: critical }
        annotations:
          summary: "El grupo {{ $labels.consumergroup }} no tiene consumidores"

      - alert: ParticionesSubReplicadas
        expr: kafka_brokers_under_replicated_partitions > 0
        for: 5m
        labels: { severity: critical }

      - alert: ParticionesSinLeader
        expr: kafka_topic_partition_leader_is_preferred == 0
        for: 10m
        labels: { severity: warning }

      - alert: RegistrosEnDLT
        expr: increase(kafka_dlt_records_total[15m]) > 0
        labels: { severity: warning }
        annotations:
          summary: "{{ $value }} registros al DLT en los últimos 15 min"

      - alert: ErroresDeProductor
        expr: rate(kafka_producer_record_error_total[5m]) > 0
        for: 2m
        labels: { severity: critical }
```

> **La alerta que la gente olvida y es la mejor:** `ConsumerLagCreciendoSinParar`. Un lag
> de 50.000 que está bajando es un sistema recuperándose. Un lag de 500 que sube sin parar
> es un sistema que va a caer en dos horas. **La derivada importa más que el valor
> absoluto.**

---

## 14.5 Tuning del productor

### Optimizar throughput

```yaml
spring.kafka.producer:
  batch-size: 131072           # 128 KB
  compression-type: lz4        # o zstd si la CPU sobra
  buffer-memory: 134217728     # 128 MB
  properties:
    linger.ms: 100             # esperar hasta 100 ms para llenar el lote
    max.in.flight.requests.per.connection: 5
```

El parámetro con mejor relación coste/beneficio es **`linger.ms`**. Subirlo de 0 a 20 puede
multiplicar el throughput por varias veces a cambio de 20 ms de latencia. Es casi siempre un
buen trato.

### Optimizar latencia

```yaml
spring.kafka.producer:
  batch-size: 16384
  compression-type: none       # comprimir cuesta CPU y tiempo
  properties:
    linger.ms: 0
    acks: 1                    # ⚠️ solo si puedes permitirte perder datos
```

### Compresión: cuál elegir

| Algoritmo | Ratio | CPU | Cuándo |
|---|---|---|---|
| `none` | 1x | 0 | latencia crítica, o payloads ya comprimidos |
| `lz4` | 2-3x | baja | **el default sensato** |
| `snappy` | 2-3x | baja | similar a lz4 |
| `zstd` | 3-5x | media | red o disco caros; el mejor ratio |
| `gzip` | 3-4x | **alta** | evítalo salvo por compatibilidad |

La compresión ocurre por lote, así que **lotes más grandes comprimen mucho mejor**.
`linger.ms` y `compression.type` se potencian mutuamente.

---

## 14.6 Tuning del consumidor

```yaml
spring.kafka.consumer:
  max-poll-records: 500
  fetch-min-size: 50000          # espera a acumular 50 KB
  properties:
    fetch.max.wait.ms: 500       # ...pero no más de 500 ms
    max.partition.fetch.bytes: 1048576
    receive.buffer.bytes: 262144
    max.poll.interval.ms: 300000
```

### La relación que causa el 80% de los incidentes

```
tiempo_procesamiento_por_registro × max.poll.records  <<  max.poll.interval.ms
```

Ejemplo real:

```
50 ms/registro × 500 registros = 25 s        ✅ (< 300 s, con margen enorme)
2 s/registro  × 500 registros = 1000 s       ❌ (> 300 s → expulsión y bucle)
```

**Siempre baja `max-poll-records` antes de subir `max.poll.interval.ms`.** Subir el timeout
solo retrasa la detección de un consumidor realmente colgado.

### Procesamiento por lotes hacia la base de datos

Si tu cuello de botella es la base de datos, el batching cambia el orden de magnitud:

```java
@KafkaListener(topics = "...", containerFactory = "batchListenerContainerFactory")
public void onBatch(List<OrderCreatedEvent> events) {
    // 1 operación en lugar de 500
    repository.saveAll(events.stream().map(this::toEntity).toList());
}
```

De 500 inserts individuales a un `saveAll` con `rewriteBatchedStatements=true` en la URL
JDBC hay habitualmente un factor de 10 a 50.

---

## 14.7 Dimensionar el clúster

### Particiones

```
particiones = max(
    throughput_objetivo / throughput_por_partición,
    paralelismo_de_consumo_deseado
)
```

Mide `throughput_por_partición` en tu entorno; no lo estimes. Referencias de partida:
1–10 MB/s por partición en producción, y en el consumidor lo que dé tu procesamiento.

Añade un margen de crecimiento de 12–24 meses, y no más: cada partición cuesta.

### Retención y disco

```
disco_por_broker =
    (throughput_bytes_por_dia × dias_retencion × factor_replicacion)
    / numero_de_brokers
    × 1.3     # margen para índices, segmentos activos y compactación
```

Ejemplo: 500 GB/día, 7 días, RF=3, 6 brokers
→ `(500 × 7 × 3) / 6 × 1.3 ≈ 2.3 TB por broker`.

Y planifica al 60-70% de ocupación máxima: un broker con el disco lleno deja de aceptar
escrituras, y recuperar de eso en caliente es desagradable.

### Memoria del broker

Kafka **no necesita un heap grande**: 6 GB suele bastar y más de 8 GB rara vez ayuda. El
resto de la RAM debe quedar libre para el **page cache del sistema operativo**, que es lo
que sirve las lecturas calientes sin tocar el disco. Un broker con 64 GB de RAM y 6 GB de
heap es una configuración saludable.

```bash
KAFKA_HEAP_OPTS="-Xmx6G -Xms6G"
KAFKA_JVM_PERFORMANCE_OPTS="-XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35"
```

---

## 14.8 Health checks para Kubernetes

```java
package com.acme.shop.consumer.health;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

@Component
public class KafkaListenersHealthIndicator implements HealthIndicator {

    private final KafkaListenerEndpointRegistry registry;

    public KafkaListenersHealthIndicator(KafkaListenerEndpointRegistry registry) {
        this.registry = registry;
    }

    @Override
    public Health health() {
        Health.Builder builder = Health.up();
        boolean healthy = true;

        for (MessageListenerContainer container : registry.getListenerContainers()) {
            String id = String.valueOf(container.getListenerId());
            boolean running = container.isRunning();
            boolean assigned = container.getAssignedPartitions() != null
                    && !container.getAssignedPartitions().isEmpty();

            builder.withDetail(id, java.util.Map.of(
                    "running", running,
                    "paused", container.isPauseRequested(),
                    "partitions", String.valueOf(container.getAssignedPartitions())));

            // Un contenedor parado (por ejemplo, por un error catastrófico del
            // módulo 10) debe reflejarse como NO saludable.
            if (!running || !assigned) healthy = false;
        }

        return healthy ? builder.build() : builder.down().build();
    }
}
```

```yaml
# Kubernetes
livenessProbe:
  httpGet: { path: /actuator/health/liveness, port: 8082 }
  initialDelaySeconds: 30
  periodSeconds: 10
readinessProbe:
  httpGet: { path: /actuator/health/readiness, port: 8082 }
  initialDelaySeconds: 20
  periodSeconds: 5
```

> **⚠️ Cuidado con el liveness probe.** Si lo haces depender del lag, un pico de tráfico
> reinicia todos tus pods justo cuando más falta hacen. El liveness solo debe fallar cuando
> el proceso está genuinamente roto. El lag va en las **alertas**, no en el liveness.

### Apagado ordenado

Crítico para no provocar rebalanceos innecesarios ni perder trabajo en vuelo:

```yaml
server:
  shutdown: graceful
spring:
  lifecycle:
    timeout-per-shutdown-phase: 30s
  kafka:
    listener:
      # Espera a que termine el registro en curso antes de cerrar
      immediate-stop: false
```

En Kubernetes, `terminationGracePeriodSeconds` debe ser mayor que ese timeout.

---

## 14.9 Diagnóstico: síntoma → causa

| Síntoma | Causas probables | Cómo confirmarlo |
|---|---|---|
| Lag creciendo sin parar | consumo más lento que producción | comparar `records-consumed-rate` con la tasa de producción |
| Lag concentrado en una partición | clave mal elegida (partición caliente) | `kafka-consumer-groups --describe` |
| Rebalanceos constantes | `max.poll.records` demasiado alto; pods reiniciando | `rebalance-rate-per-hour`, logs de `CommitFailedException` |
| El productor bloquea en `send()` | `buffer.memory` lleno; broker degradado | `buffer-available-bytes` cerca de 0 |
| Duplicados en el destino | at-least-once sin idempotencia | módulo 11 |
| Mensajes "perdidos" | `acks=1` + caída de leader; `catch` silencioso en el listener | revisar `acks`, revisar el código del listener |
| Latencia alta de fin a fin | `linger.ms` alto; lag; procesamiento lento | descomponer con tracing |
| `UnderReplicatedPartitions` > 0 | broker caído, red saturada, disco lento | métricas JMX del broker |
| El consumidor no recibe nada | `auto.offset.reset=latest`; topic equivocado; sin permisos | logs de asignación de particiones |
| OOM en el productor | `buffer.memory` + muchas particiones | `batch.size × particiones` vs heap |
| OOM en Kafka Streams | caché de state stores; estado grande | `statestore.cache.max.bytes`, tamaño de RocksDB |

---

## 14.10 Checklist de observabilidad

Antes de decir que un servicio Kafka está listo para producción:

- [ ] Métricas de cliente Kafka exportadas a Prometheus.
- [ ] Lag monitorizado por un **exportador dedicado**, no calculado por la app.
- [ ] Alerta de lag por **valor** y por **derivada**.
- [ ] Alerta de grupo sin miembros.
- [ ] Alerta de registros llegando al DLT.
- [ ] Alerta de `record-error-rate` del productor.
- [ ] Tracing distribuido activo, productor y consumidor.
- [ ] `traceId` en todos los logs.
- [ ] Métrica de **latencia de extremo a extremo** basada en `occurredAt`.
- [ ] Health check que refleja el estado real de los listeners.
- [ ] Apagado ordenado configurado.
- [ ] Dashboard con: lag, throughput, tasa de error, latencia p99, profundidad del DLT.
- [ ] Runbook escrito para las tres alertas más probables.

---

## Puntos clave del módulo

1. **El lag es la métrica.** Y su derivada dice más que su valor absoluto.
2. Nunca etiquetes métricas con identificadores de alta cardinalidad.
3. El tracing distribuido es lo que hace depurable un sistema asíncrono. No es opcional.
4. `linger.ms` es el ajuste con mejor relación coste/beneficio del productor.
5. `max.poll.records` × tiempo de procesamiento debe quedar **muy** por debajo de
   `max.poll.interval.ms`.
6. Kafka quiere poco heap y mucho page cache. No le des 32 GB de heap.
7. El liveness probe no debe depender del lag, o un pico de tráfico reiniciará tu flota.
8. Mide la latencia de fin a fin desde `occurredAt`: es la única que le importa al negocio.

---

[← 13 Avro](13-avro-y-schema-registry.md) · [Índice](README.md) · [Siguiente: Testing →](15-testing.md)
