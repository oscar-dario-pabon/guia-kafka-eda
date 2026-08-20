# Guía práctica: Arquitectura Orientada a Eventos con Apache Kafka y Java 21 / Spring Boot 3

> Una guía progresiva escrita desde la perspectiva de arquitectura orientada a eventos y
> desarrollo resiliente. Empieza en los fundamentos y termina en Kafka Streams,
> exactly-once, Avro y checklist de producción.

---

## Sobre esta guía

**Para quién es:** desarrolladores Java con experiencia en Spring Boot que necesitan
entender Kafka de verdad — no solo `@KafkaListener`, sino *por qué* el sistema se
comporta como se comporta cuando algo falla.

**Cómo está construida:** cada módulo es un documento independiente. Los módulos 05 en
adelante construyen **tres proyectos Maven reales** que se ejecutan en tu máquina (sin
Docker para las apps; Docker solo para la infraestructura Kafka).

**Stack fijado en esta guía:**

| Componente | Versión | Nota |
|---|---|---|
| Java | **21 (LTS)** | Records, pattern matching, virtual threads |
| Spring Boot | **3.5.16** | Último parche OSS de la línea 3.5 (EOL OSS: 30-jun-2026) |
| Spring for Apache Kafka | **3.3.x** | Lo trae el BOM de Boot 3.5 |
| Apache Kafka (broker) | **4.2.0** | Solo KRaft — ZooKeeper fue eliminado en 4.0 |
| Confluent Schema Registry | **8.0.x** | Solo para el módulo de Avro |
| Maven | 3.9+ | |
| Docker / Docker Compose | v2 | Solo para la infraestructura |

> ⚠️ **Nota honesta sobre versiones.** Spring Boot 3.5 alcanzó su fin de vida en soporte
> open source el 30 de junio de 2026, y la línea actual es Spring Boot 4.x (con
> spring-kafka 4.x). Esta guía usa Spring Boot 3 porque es lo que pediste y porque es lo
> que la mayoría de empresas tiene hoy en producción. En el
> [módulo 16](16-checklist-produccion.md#166-migración-a-spring-boot-4) hay una sección con
> los cambios concretos que necesitarás para migrar a 4.x.

**Los tres proyectos:**

```
kafka-lab/
├── docker/                 → infraestructura (módulo 05)
├── order-producer/         → publica eventos       (módulo 06)  puerto 8081
├── order-consumer/         → consume + resiliencia (módulo 07)  puerto 8082
└── order-analytics/        → Kafka Streams         (módulo 12)  puerto 8083
```

Y así encajan entre sí:

```mermaid
flowchart LR
    U["Cliente HTTP"] --> P["order-producer<br/>:8081"]
    P --> T1[["shop.orders.created.v1"]]
    T1 --> C["order-consumer<br/>:8082"]
    T1 --> A["order-analytics<br/>:8083 · Kafka Streams"]
    C --> PR["Proyección consultable<br/>GET /api/projections"]
    C -- "fallo tras reintentos" --> DLT[["shop.orders.created.v1.DLT"]]
    A --> T2[["shop.orders.enriched.v1"]]
    A --> T3[["shop.analytics.customer-stats.v1"]]
    A --> T4[["shop.alerts.fraud.v1"]]
```

---

## Tabla de contenido

### Parte I — Fundamentos conceptuales

| # | Módulo | Qué vas a entender |
|---|---|---|
| 01 | [Arquitectura Orientada a Eventos](01-arquitectura-orientada-a-eventos.md) | Qué es un evento, EDA vs request/response, patrones (event notification, event-carried state transfer, event sourcing, CQRS, saga), acoplamiento temporal, cuándo NO usar eventos |
| 02 | [Qué es Kafka y por qué es tan poderoso](02-que-es-kafka.md) | Log distribuido, la abstracción central, por qué domina el mercado, casos de uso reales, mitos comunes |
| 03 | [Kafka vs otras tecnologías de mensajería](03-kafka-vs-alternativas.md) | Comparativa honesta contra RabbitMQ, ActiveMQ/JMS, AWS SQS/SNS/Kinesis, Google Pub/Sub, Apache Pulsar, NATS, Redis Streams. Tabla de decisión |
| 04 | [Conceptos fundamentales de Kafka](04-conceptos-fundamentales.md) | Topic, partición, offset, réplica, ISR, leader, consumer group, rebalance, retención, compactación, KRaft |

### Parte II — Manos a la obra

| # | Módulo | Qué vas a construir |
|---|---|---|
| 05 | [Levantar Kafka con Docker Compose](05-entorno-docker-compose.md) | Broker KRaft single-node + UI + (opcional) clúster de 3 brokers y Schema Registry. Comandos CLI esenciales |
| 06 | [Proyecto 1 — Productor Spring Boot](06-proyecto-productor.md) | `order-producer`: árbol completo, `pom.xml`, REST → Kafka, `KafkaTemplate`, claves, particionado, callbacks |
| 07 | [Proyecto 2 — Consumidor Spring Boot](07-proyecto-consumidor.md) | `order-consumer`: árbol completo, `@KafkaListener`, contenedores, concurrencia, ack modes |
| 08 | [Serialización y contratos de eventos](08-serializacion-y-contratos.md) | JSON con type mapping, versionado de eventos, headers, envelope, compatibilidad hacia atrás |
| 09 | [Particiones, grupos y offsets a fondo](09-particiones-grupos-offsets.md) | Ordenamiento, escalado, rebalance (eager vs cooperative), `seek`, offsets manuales, lag |

### Parte III — Resiliencia (el corazón de la guía)

| # | Módulo | Qué vas a dominar |
|---|---|---|
| 10 | [Reintentos, error handling y Dead Letter Topics](10-resiliencia-reintentos-dlt.md) | `DefaultErrorHandler`, backoff exponencial, errores fatales vs transitorios, `@RetryableTopic` (no bloqueante), DLT, reprocesamiento desde DLT |
| 11 | [Idempotencia, transacciones y exactly-once](11-idempotencia-transacciones-eos.md) | At-most/at-least/exactly-once, productor idempotente, transacciones, `read_committed`, patrón Outbox, consumidor idempotente, dual-write problem |

### Parte IV — Temas avanzados

| # | Módulo | Qué vas a construir |
|---|---|---|
| 12 | [Proyecto 3 — Kafka Streams](12-kafka-streams.md) | `order-analytics`: KStream/KTable/GlobalKTable, `map`/`filter`/`branch`, agregaciones, ventanas, joins, state stores, consultas interactivas, topología |
| 13 | [Avro y Schema Registry](13-avro-y-schema-registry.md) | Contratos fuertes, `avro-maven-plugin`, compatibilidad `BACKWARD`/`FORWARD`/`FULL`, migración desde JSON, evolución de esquemas sin romper consumidores |
| 14 | [Observabilidad, métricas y tuning](14-observabilidad-tuning.md) | Actuator + Micrometer, tracing distribuido, consumer lag, métricas que importan, tuning de productor y consumidor, dimensionar particiones |
| 15 | [Testing de aplicaciones Kafka](15-testing.md) | `@EmbeddedKafka`, Testcontainers, `TopologyTestDriver` para Streams, tests de contrato, tests de reintentos y DLT |
| 16 | [Checklist de producción](16-checklist-produccion.md) | Configuración segura por defecto, seguridad (SASL/TLS/ACL), multi-DC, naming, gobierno, errores frecuentes, migración a Spring Boot 4 |

---

## Cómo recorrerla

**Si tienes prisa y ya conoces EDA:** 04 → 05 → 06 → 07 → 10 → 11.

**Si vienes de RabbitMQ/JMS:** empieza en 03 (la comparativa te va a reordenar el modelo
mental), luego 04 y sigue el orden normal. El módulo 09 es obligatorio: el modelo de
consumo de Kafka es lo que más confunde a quien viene de colas tradicionales.

**Si el objetivo es un sistema resiliente en producción:** todo, pero no te saltes 10, 11
y 14. La mayoría de incidentes en producción con Kafka salen de esos tres.

**Ruta didáctica completa (recomendada):** en orden, 01 → 16. Cada módulo asume el
anterior.

---

## Convenciones

- **Nombres de topics:** `<dominio>.<entidad>.<evento>.v<versión>` → `shop.orders.created.v1`
- **Paquete raíz Java:** `com.acme.shop`
- **`groupId` Maven:** `com.acme.shop`
- Los bloques marcados **`⚠️ Producción`** señalan diferencias entre lo que funciona en el
  laboratorio y lo que necesitas de verdad en producción.
- Los bloques marcados **`🔬 Experimento`** son cosas que deberías ejecutar y romper a
  propósito para entender el comportamiento.
- Los diagramas están en **Mermaid**: se renderizan en GitHub, GitLab, Obsidian, y en VS Code
  con la extensión *Markdown Preview Mermaid Support*. Los diagramas que representan un
  **layout literal** — el log con sus offsets, la asignación de particiones a consumidores,
  la anatomía en bytes de un record y los árboles de archivos — se mantienen en ASCII a
  propósito: ahí Mermaid comunicaría peor.

---

## Requisitos previos

```bash
java -version     # debe decir 21
mvn -version      # 3.9+
docker --version
docker compose version
```

Si no tienes Java 21, [SDKMAN!](https://sdkman.io/) es la vía más rápida:

```bash
sdk install java 21.0.7-tem
sdk use java 21.0.7-tem
```

---

Empieza por [**01 — Arquitectura Orientada a Eventos**](01-arquitectura-orientada-a-eventos.md).
