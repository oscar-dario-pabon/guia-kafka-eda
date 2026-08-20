# 16 — Checklist de producción

[← 15 Testing](15-testing.md) · [Índice](README.md)

---

El módulo de cierre: lo que hay que tener resuelto antes de que esto sirva a clientes
reales, y los errores que casi todo el mundo comete al menos una vez.

---

## 16.1 Configuración segura por defecto

### Topics

```properties
replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false
retention.ms=604800000                 # 7 días; ajústalo por topic
compression.type=producer              # respeta la del productor, no recomprime
max.message.bytes=1048576              # súbelo solo si es imprescindible
```

### Broker

```properties
auto.create.topics.enable=false
default.replication.factor=3
min.insync.replicas=2
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
num.partitions=6
log.retention.check.interval.ms=300000
delete.topic.enable=true
```

### Productor

```yaml
spring.kafka.producer:
  acks: all
  retries: 2147483647
  compression-type: lz4
  batch-size: 32768
  buffer-memory: 67108864
  properties:
    enable.idempotence: true
    max.in.flight.requests.per.connection: 5
    linger.ms: 20
    delivery.timeout.ms: 120000
    request.timeout.ms: 30000
    max.block.ms: 10000            # falla rápido en vez de colgar tu API
```

### Consumidor

```yaml
spring.kafka.consumer:
  enable-auto-commit: false
  auto-offset-reset: earliest      # decisión consciente (ver 07.4)
  max-poll-records: 100            # ajústalo a tu tiempo de procesamiento
  key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
  value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
  properties:
    spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JsonDeserializer
    spring.json.trusted.packages: "com.acme.shop.*"
    partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
    isolation.level: read_committed
    session.timeout.ms: 45000
    max.poll.interval.ms: 300000
    group.instance.id: ${HOSTNAME:app-1}     # static membership
```

---

## 16.2 Seguridad

En el laboratorio usamos `PLAINTEXT`. En producción eso es inaceptable: cualquiera con
acceso de red lee y escribe todos tus topics.

### Cifrado en tránsito (TLS)

```yaml
spring:
  kafka:
    security:
      protocol: SASL_SSL
    ssl:
      trust-store-location: file:/etc/kafka/secrets/kafka.truststore.jks
      trust-store-password: ${KAFKA_TRUSTSTORE_PASSWORD}
```

### Autenticación (SASL)

```yaml
spring:
  kafka:
    properties:
      sasl.mechanism: SCRAM-SHA-512
      sasl.jaas.config: >
        org.apache.kafka.common.security.scram.ScramLoginModule required
        username="${KAFKA_USERNAME}"
        password="${KAFKA_PASSWORD}";
```

Mecanismos habituales:

| Mecanismo | Uso |
|---|---|
| `PLAIN` | usuario/contraseña — **solo sobre TLS** |
| `SCRAM-SHA-512` | usuario/contraseña con hash — el default sensato |
| `GSSAPI` | Kerberos — entornos corporativos |
| `OAUTHBEARER` | OAuth2 / OIDC — lo más moderno |
| mTLS | certificados de cliente — el más fuerte, el más incómodo de rotar |

### Autorización (ACLs)

Principio de mínimo privilegio, siempre:

```bash
alias kacl='docker exec -it kafka /opt/kafka/bin/kafka-acls.sh --bootstrap-server localhost:9092'

# El productor SOLO puede escribir en su topic
kacl --add --allow-principal User:order-producer \
     --operation Write --operation Describe \
     --topic shop.orders.created.v1

# El consumidor SOLO puede leer ese topic con su grupo
kacl --add --allow-principal User:order-consumer \
     --operation Read --operation Describe \
     --topic shop.orders.created.v1
kacl --add --allow-principal User:order-consumer \
     --operation Read --group order-processing-group

kacl --list --topic shop.orders.created.v1
```

Un principal por servicio. Nunca un superusuario compartido: el día que investigues quién
publicó un evento corrupto, lo vas a agradecer.

### Datos sensibles

- **Nunca** publiques secretos, tokens o tarjetas en eventos.
- **Datos personales:** aplica lo del módulo 08 (crypto-shredding o referencia por ID). Un
  topic con retención larga es prácticamente inmutable, y "bórrame" llegará.
- **Cifrado a nivel de campo** cuando haga falta: un serializador propio que cifre campos
  concretos (módulo 08) protege incluso frente a quien tiene acceso al broker.

---

## 16.3 Convenciones y gobierno

Nada de esto es técnico y todo importa a partir del tercer equipo.

### Nombres

```
Topics:            <dominio>.<entidad>.<evento>.v<versión>
                   shop.orders.created.v1

DLT:               <topic>.DLT
Retry:             <topic>-retry-<n>
Consumer groups:   <servicio>-<propósito>
                   order-consumer-processing
Schema subjects:   <topic>-value / <topic>-key
```

### Propiedad

Cada topic tiene un **equipo propietario** documentado. Ese equipo decide el esquema, la
retención y la política de compatibilidad. Sin propiedad explícita, los topics se vuelven
tierra de nadie y nadie se atreve a tocarlos.

### Catálogo de eventos

Un sitio donde encontrar: qué eventos existen, quién los emite, quién los consume, qué
significan sus campos y cómo evolucionan. Puede ser el Schema Registry con `doc` bien
escritos, un repositorio de esquemas con README, o una herramienta dedicada
(AsyncAPI, EventCatalog). Lo importante es que **exista y esté actualizado**.

### Proceso de cambio

1. PR sobre el esquema, con los equipos consumidores como revisores.
2. `test-compatibility` en CI (módulo 13).
3. Registro del esquema desde el pipeline, no desde la aplicación.
4. Despliegue.

---

## 16.4 Los 15 errores más frecuentes

**1. `auto.create.topics.enable=true` en producción.** Un typo crea un topic con 1
partición y sin replicación. Y nadie lo detecta hasta que se pierde algo.

**2. Ignorar el resultado de `send()`.** El fallo se pierde en silencio, el evento nunca
sale y el pedido queda huérfano.

**3. `catch (Exception e) { log.error(...) }` dentro del listener.** El offset avanza, el
evento se descarta, el lag es cero y todo parece sano. El bug más difícil de encontrar de
toda esta guía.

**4. No usar `ErrorHandlingDeserializer`.** Un JSON corrupto bloquea la partición para
siempre.

**5. Elegir mal la clave.** Partición caliente. No se arregla escalando.

**6. `max.poll.records` demasiado alto.** Bucle de rebalanceos, lag creciente, cero
progreso.

**7. Suponer exactly-once sin idempotencia.** El día que haya un rebalanceo, duplicados en
la base de datos.

**8. Dual write sin Outbox.** Eventos que se pierden cuando el proceso muere en el momento
justo. Ocurre más de lo que parece.

**9. Compartir la clase del evento en un JAR común.** Monolito distribuido: cada cambio
coordina N despliegues.

**10. No versionar los topics.** El primer cambio rompedor se convierte en una crisis
organizativa.

**11. Sin observabilidad de lag.** Descubres el problema cuando llama el cliente.

**12. Reintentar errores permanentes.** 5 reintentos × 30 s para un evento que nunca va a
funcionar. Y bloqueando la partición.

**13. Enviar fallos de infraestructura al DLT.** Una caída de 5 minutos de la BD produce
miles de registros en el DLT que alguien reprocesará a mano.

**14. Un DLT sin consumidor.** Cementerio de eventos que nadie mira.

**15. Adoptar Kafka sin necesitarlo.** 200 mensajes al día no justifican un clúster ni la
carga cognitiva.

---

## 16.5 Multi-datacenter y recuperación ante desastres

**MirrorMaker 2** (parte de Kafka Connect) replica topics entre clústeres.

```properties
clusters = primary, secondary
primary.bootstrap.servers = kafka-dc1:9092
secondary.bootstrap.servers = kafka-dc2:9092

primary->secondary.enabled = true
primary->secondary.topics = shop\..*

# Traduce los offsets entre clústeres: crítico para el failover de consumidores
sync.group.offsets.enabled = true
emit.checkpoints.enabled = true
replication.factor = 3
```

Topologías:

- **Activo-pasivo:** el DC2 es una réplica de solo lectura. Failover manual. La más simple.
- **Activo-activo:** ambos aceptan escrituras, cada uno replica al otro. Requiere resolver
  conflictos y evitar bucles (MM2 usa prefijos de clúster en los nombres de topic).
- **Hub-and-spoke:** varios regionales replican a uno central para analítica.

> **Realidad operativa.** El failover multi-DC es difícil y se practica poco. Si no vas a
> ensayarlo con regularidad, un backup de configuración + retención suficiente puede darte
> más valor real que una replicación que nadie sabe activar bajo presión.

**Lo que sí debes tener siempre:**

- Configuración de topics y ACLs en control de versiones (IaC).
- Un procedimiento probado para recrear el clúster desde cero.
- Retención suficiente para reprocesar tras un incidente.
- Backup de `__consumer_offsets` o capacidad de recalcular posiciones por timestamp.

---

## 16.6 Migración a Spring Boot 4

Spring Boot 3.5 alcanzó su fin de vida OSS el 30 de junio de 2026. Si vas a llevar esto a
producción, planifica la migración. Los puntos que afectan a lo visto en esta guía:

**Versiones.** Spring Boot 4.x trae **spring-kafka 4.x**. La mayor parte de la API de
`@KafkaListener`, `KafkaTemplate`, `DefaultErrorHandler` y `@RetryableTopic` se mantiene.

**Java.** Spring Boot 4 exige Java 17 como mínimo; Java 21 (lo que usamos) es la línea
recomendada. Sin cambios por ese lado.

**Qué revisar en tu código:**

- Métodos y clases marcados como deprecados en spring-kafka 3.x que desaparecen en 4.x.
  Compila con `-Xlint:deprecation` **antes** de migrar y limpia los avisos.
- `spring.kafka.*` en `application.yml`: revisa las notas de migración por si alguna
  propiedad cambió de nombre.
- La versión de `kafka-clients` que trae el BOM: alinéala con la de tu broker y comprueba
  la matriz de compatibilidad de spring-kafka.

**Estrategia recomendada:** migra primero a la última 3.5.x (3.5.16), elimina todos los
usos deprecados con el compilador como guía, y solo entonces sube el parent a 4.x. Hacer
las dos cosas a la vez multiplica el trabajo de diagnóstico.

---

## 16.7 Checklist antes de ir a producción

### Infraestructura

- [ ] Clúster con ≥3 brokers, en ≥3 zonas de disponibilidad.
- [ ] Controllers KRaft separados de los brokers.
- [ ] `replication.factor=3`, `min.insync.replicas=2` en todos los topics de negocio.
- [ ] `unclean.leader.election.enable=false`.
- [ ] `auto.create.topics.enable=false`.
- [ ] Topics creados con IaC y revisados en PR.
- [ ] Disco dimensionado con margen y monitorizado (alerta al 70%).
- [ ] Heap de broker ≤8 GB; el resto de RAM para el page cache.
- [ ] TLS + SASL activos.
- [ ] ACLs con mínimo privilegio, un principal por servicio.

### Productores

- [ ] `acks=all`.
- [ ] `enable.idempotence=true`.
- [ ] Compresión activada.
- [ ] `max.block.ms` acotado para que la API no cuelgue.
- [ ] **Se comprueba el resultado de cada `send()`.**
- [ ] Clave de partición elegida con criterio y documentada.
- [ ] Outbox implementado si el evento deriva de un cambio en la BD.

### Consumidores

- [ ] `ErrorHandlingDeserializer` configurado.
- [ ] `enable.auto.commit=false`.
- [ ] `CooperativeStickyAssignor`.
- [ ] `group.instance.id` estable (static membership).
- [ ] `max.poll.records` acorde al tiempo de procesamiento.
- [ ] Error handler con clasificación transitorio / permanente / catastrófico.
- [ ] DLT configurado, con consumidor, métricas y proceso de reprocesamiento.
- [ ] **Procesamiento idempotente** verificado con un test.
- [ ] Apagado ordenado configurado.
- [ ] Circuit breaker hacia dependencias externas.

### Contratos

- [ ] Esquemas versionados en Git.
- [ ] Schema Registry (o JSON Schema) con validación de compatibilidad en CI.
- [ ] `auto.register.schemas=false` en producción.
- [ ] Convención de nombres de topics aplicada.
- [ ] Propietario documentado por topic.
- [ ] Plan escrito para el primer cambio rompedor.
- [ ] Consumidores toleran campos desconocidos.

### Observabilidad

- [ ] Métricas de cliente en Prometheus.
- [ ] Lag monitorizado por exportador dedicado.
- [ ] Alertas: lag por valor y por derivada, grupo sin miembros, DLT, errores de productor,
      particiones sub-replicadas.
- [ ] Tracing distribuido activo de extremo a extremo.
- [ ] `traceId` en todos los logs.
- [ ] Métrica de latencia de fin a fin desde `occurredAt`.
- [ ] Dashboard operativo.
- [ ] Runbooks para las alertas más probables.

### Operación

- [ ] Procedimiento de reprocesamiento (`--reset-offsets`) documentado y **ensayado**.
- [ ] Procedimiento de reprocesamiento desde DLT documentado y con control de acceso.
- [ ] Rolling restart probado sin pérdida ni duplicación observable.
- [ ] Escalado de consumidores probado.
- [ ] Retención revisada por topic con criterio de negocio y de coste.
- [ ] Plan de crecimiento de particiones a 12-24 meses.
- [ ] Alguien de guardia sabe qué hacer cuando el lag se dispara.

---

## 16.8 Recursos para seguir

**Documentación oficial**

- Apache Kafka — https://kafka.apache.org/documentation/
- Spring for Apache Kafka — https://docs.spring.io/spring-kafka/reference/
- Kafka Streams Developer Guide — https://kafka.apache.org/documentation/streams/
- Confluent Schema Registry — https://docs.confluent.io/platform/current/schema-registry/

**Libros**

- *Kafka: The Definitive Guide* (Narkhede, Shapira, Palino) — la referencia.
- *Designing Data-Intensive Applications* (Kleppmann) — el capítulo 11 explica por qué
  Kafka es como es mejor que ningún otro texto.
- *Designing Event-Driven Systems* (Stopford) — gratuito, corto y muy bueno sobre EDA.
- *Building Event-Driven Microservices* (Bellemare).

**Herramientas**

- kafbat UI / AKHQ / Conduktor — interfaces de administración.
- `kcat` (antes kafkacat) — la navaja suiza de línea de comandos.
- Debezium — CDC desde bases de datos.
- Strimzi — Kafka en Kubernetes con operadores.
- Kafka Lag Exporter / Burrow — monitorización de lag.
- Visualizador de topologías Streams — https://zz85.github.io/kafka-streams-viz/

---

## 16.9 Cierre: las diez ideas que quedan

Si solo te llevas diez cosas de toda la guía, que sean estas:

1. **Kafka es un log**, no una cola. Leer no consume; el offset lo lleva el consumidor. De
   ahí sale todo lo demás.
2. **La partición es el concepto central.** Da orden y paralelismo, y elegir la clave es
   elegir la unidad de orden de tu sistema.
3. **El evento es un contrato público** que sobrevivirá a quien lo escribió. Diséñalo como
   una API, versiónalo y valida su compatibilidad automáticamente.
4. **At-least-once + idempotencia** es la arquitectura correcta. Exactly-once solo existe
   dentro de Kafka.
5. **Un registro fallido bloquea su partición.** Clasificar errores y gestionar el DLT no
   es opcional.
6. **Un fallo de infraestructura no va al DLT.** Va a "parar y alertar".
7. **El dual write se resuelve con Outbox**, no con transacciones que no existen.
8. **Sin observabilidad, EDA es una caja negra.** El lag y el tracing son prerrequisitos,
   no mejoras futuras.
9. **La consistencia eventual es una decisión de negocio.** Necesita reconciliación, y la
   UI tiene que estar diseñada para ella.
10. **Kafka no es siempre la respuesta.** Un monolito modular bien hecho supera a un
    sistema distribuido mal hecho en casi todas las métricas.

---

Has llegado al final. Ahora rompe cosas a propósito en el laboratorio: mata brokers durante
una escritura, provoca rebalanceos, llena buffers, envenena particiones. **Lo que enseña
Kafka no es lo que funciona, es lo que pasa cuando algo se rompe.**

---

[← 15 Testing](15-testing.md) · [Índice](README.md)
