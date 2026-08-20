# 05 — Levantar Kafka con Docker Compose

[← 04 Conceptos](04-conceptos-fundamentales.md) · [Índice](README.md) · [Siguiente: Proyecto Productor →](06-proyecto-productor.md)

---

A partir de aquí escribimos código. Este módulo deja el entorno funcionando.

## 5.1 Estructura del laboratorio

Crea la carpeta raíz. Todo lo que sigue cuelga de aquí:

```
kafka-lab/
├── docker/
│   ├── docker-compose.yml            # broker único KRaft + UI  (empezamos aquí)
│   ├── docker-compose.cluster.yml    # 3 brokers  (módulo 09 en adelante)
│   ├── docker-compose.registry.yml   # + Schema Registry  (módulo 13)
│   └── .env
├── order-producer/     # módulo 06
├── order-consumer/     # módulo 07
└── order-analytics/    # módulo 12
```

```bash
mkdir -p kafka-lab/docker
cd kafka-lab
```

---

## 5.2 El compose principal (broker único)

**`docker/docker-compose.yml`**

```yaml
name: kafka-lab

services:

  kafka:
    image: apache/kafka:4.2.0
    container_name: kafka
    hostname: kafka
    ports:
      - "9092:9092"     # listener EXTERNAL: para tus apps Spring Boot en el host
    environment:
      # ---------- identidad y roles KRaft ----------
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      CLUSTER_ID: 4L6g3nShT-eMCtK--X86sw

      # ---------- listeners ----------
      # INTERNAL  → tráfico entre contenedores (kafka-ui, schema-registry)
      # EXTERNAL  → tráfico desde el host (tus apps Java)
      # CONTROLLER→ quórum KRaft
      KAFKA_LISTENERS: INTERNAL://0.0.0.0:19092,EXTERNAL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:19092,EXTERNAL://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL

      # ---------- topics internos (1 solo broker ⇒ RF=1) ----------
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR: 1

      # ---------- calidad de vida en desarrollo ----------
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
      KAFKA_NUM_PARTITIONS: 3
      KAFKA_LOG_RETENTION_HOURS: 168
      KAFKA_HEAP_OPTS: "-Xmx1G -Xms1G"
    volumes:
      - kafka-data:/var/lib/kafka/data
    healthcheck:
      test: ["CMD-SHELL", "/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 >/dev/null 2>&1 || exit 1"]
      interval: 10s
      timeout: 10s
      retries: 12
      start_period: 20s

  kafka-ui:
    image: kafbat/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      kafka:
        condition: service_healthy
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: kafka-lab
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:19092
      DYNAMIC_CONFIG_ENABLED: "true"

volumes:
  kafka-data:
```

### Por qué esta configuración y no otra

```mermaid
flowchart LR
    subgraph HOST["Tu máquina · el host"]
        APP1["order-producer<br/>:8081"]
        APP2["order-consumer<br/>:8082"]
        APP3["order-analytics<br/>:8083"]
    end

    subgraph DOCKER["Red de Docker · proyecto kafka-lab"]
        K["Broker Kafka<br/>apache/kafka:4.2.0 · KRaft"]
        UI["kafka-ui<br/>:8080"]
        SR["schema-registry<br/>:8085"]
    end

    APP1 -- "listener EXTERNAL<br/>localhost:9092" --> K
    APP2 -- "listener EXTERNAL<br/>localhost:9092" --> K
    APP3 -- "listener EXTERNAL<br/>localhost:9092" --> K
    UI -- "listener INTERNAL<br/>kafka:19092" --> K
    SR -- "listener INTERNAL<br/>kafka:19092" --> K
```

**Dos listeners es obligatorio, no opcional.** Es el error número uno con Kafka en Docker.
El broker anuncia una dirección a los clientes tras la conexión inicial (*advertised
listeners*), y esa dirección tiene que ser resoluble *desde el cliente*:

- Tus apps Spring Boot corren en el host → necesitan `localhost:9092`.
- `kafka-ui` corre en la red de Docker → necesita `kafka:19092`.

Un solo listener no puede ser correcto para ambos. Si algún día ves
`Connection to node -1 could not be established` o el cliente conecta y luego se queda
colgado, revisa siempre esto primero.

**`CLUSTER_ID`** es un UUID en base64 que identifica el clúster. El valor de arriba sirve
para el laboratorio. Para generar el tuyo:

```bash
docker run --rm apache/kafka:4.2.0 /opt/kafka/bin/kafka-storage.sh random-uuid
```

**`AUTO_CREATE_TOPICS_ENABLE: false`** desde el minuto uno. Queremos que crear un topic sea
un acto deliberado, con particiones y replicación pensadas. Si un typo en el nombre del
topic crea uno nuevo silenciosamente, vas a perder una tarde.

**`GROUP_INITIAL_REBALANCE_DELAY_MS: 0`** hace que los grupos se formen al instante. En
producción vale 3000 para evitar rebalanceos en cascada durante el arranque de un
despliegue.

---

## 5.3 Arrancar y verificar

```bash
cd docker
docker compose up -d
docker compose ps
```

Espera a que `kafka` aparezca como `healthy` (unos 20–30 s la primera vez).

```bash
docker compose logs -f kafka | grep -i "Kafka Server started"
```

Abre la UI en **http://localhost:8080**. Deberías ver el clúster `kafka-lab` con 0 topics.

---

## 5.4 Crear los topics del laboratorio

Las herramientas CLI están dentro de la imagen. Un alias hace la vida más fácil:

```bash
alias kt='docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092'
```

Crea los topics que usaremos:

```bash
# Topic principal de pedidos: 3 particiones, orden por orderId
kt --create --topic shop.orders.created.v1 --partitions 3 --replication-factor 1

# Pagos (módulo 11 y 12)
kt --create --topic shop.payments.authorized.v1 --partitions 3 --replication-factor 1

# Salida enriquecida de Kafka Streams (módulo 12)
kt --create --topic shop.orders.enriched.v1 --partitions 3 --replication-factor 1

# Tabla de clientes: COMPACTADO — retiene el último valor por clave
kt --create --topic shop.customers.snapshot.v1 --partitions 3 --replication-factor 1 \
   --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.01

# Dead Letter Topic (módulo 10)
kt --create --topic shop.orders.created.v1.DLT --partitions 3 --replication-factor 1
```

Verifica:

```bash
kt --list
kt --describe --topic shop.orders.created.v1
```

Salida esperada:

```
Topic: shop.orders.created.v1   PartitionCount: 3   ReplicationFactor: 1  Configs:
    Topic: shop.orders.created.v1  Partition: 0  Leader: 1  Replicas: 1  Isr: 1
    Topic: shop.orders.created.v1  Partition: 1  Leader: 1  Replicas: 1  Isr: 1
    Topic: shop.orders.created.v1  Partition: 2  Leader: 1  Replicas: 1  Isr: 1
```

---

## 5.5 CLI: los comandos que vas a usar constantemente

Más alias:

```bash
alias kcp='docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092'
alias kcc='docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092'
alias kcg='docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092'
alias kcfg='docker exec -it kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092'
```

### Producir a mano

```bash
kcp --topic shop.orders.created.v1 --property "parse.key=true" --property "key.separator=:"
```

Escribe (`Ctrl+C` para salir):

```
ORD-001:{"orderId":"ORD-001","customerId":"CUST-1","totalAmount":99.90}
ORD-002:{"orderId":"ORD-002","customerId":"CUST-2","totalAmount":45.00}
ORD-001:{"orderId":"ORD-001","customerId":"CUST-1","totalAmount":120.00}
```

### Consumir

```bash
# Todo desde el principio, mostrando metadatos
kcc --topic shop.orders.created.v1 --from-beginning \
    --property print.key=true --property print.partition=true \
    --property print.offset=true --property print.timestamp=true
```

**🔬 Experimento.** Fíjate en la salida: `ORD-001` aparece dos veces y **siempre en la misma
partición**. Ese es el particionado por clave del módulo 04, en vivo.

```bash
# Solo una partición concreta
kcc --topic shop.orders.created.v1 --partition 0 --from-beginning

# Desde un offset concreto
kcc --topic shop.orders.created.v1 --partition 0 --offset 2

# Los últimos N mensajes
kcc --topic shop.orders.created.v1 --max-messages 5 --from-beginning
```

### Inspeccionar grupos de consumidores

```bash
kcg --list
kcg --describe --group order-processing-group
```

Salida (la columna `LAG` es la que vas a mirar mil veces):

```
GROUP                   TOPIC                    PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID
order-processing-group  shop.orders.created.v1   0          42              47              5    consumer-1-...
order-processing-group  shop.orders.created.v1   1          31              31              0    consumer-1-...
order-processing-group  shop.orders.created.v1   2          19              25              6    consumer-2-...
```

### Manipular offsets (reprocesar)

Requiere que **el grupo esté parado** (ningún consumidor activo):

```bash
# Simular primero (--dry-run es el default sin --execute)
kcg --group order-processing-group --topic shop.orders.created.v1 --reset-offsets --to-earliest --dry-run

# Ejecutar de verdad
kcg --group order-processing-group --topic shop.orders.created.v1 --reset-offsets --to-earliest --execute

# Otras opciones útiles
--to-latest
--to-offset 100
--to-datetime 2026-08-19T00:00:00.000
--shift-by -50          # retroceder 50
--by-duration PT1H      # retroceder 1 hora
```

Esta capacidad **es** la red de seguridad de Kafka. Cuando despliegues un consumidor con un
bug, lo arreglas, retrocedes offsets y reprocesas. Guárdalo.

### Ver y cambiar configuración de un topic

```bash
kcfg --describe --entity-type topics --entity-name shop.orders.created.v1

kcfg --alter --entity-type topics --entity-name shop.orders.created.v1 \
     --add-config retention.ms=86400000

kcfg --alter --entity-type topics --entity-name shop.orders.created.v1 \
     --delete-config retention.ms
```

### Añadir particiones (con cuidado)

```bash
kt --alter --topic shop.orders.created.v1 --partitions 6
```

> **⚠️ Producción.** Esto **rompe el mapeo clave→partición** para los mensajes futuros.
> `ORD-001` puede pasar a otra partición y perder el orden respecto a sus eventos
> anteriores. No se puede reducir el número de particiones. Piénsalo dos veces.

---

## 5.6 Variante: clúster de 3 brokers

Necesario para experimentar con `min.insync.replicas`, tolerancia a fallos y elección de
leader (módulos 09 y 11). Puedes dejarlo para cuando llegues ahí.

**`docker/docker-compose.cluster.yml`**

```yaml
name: kafka-lab-cluster

x-kafka-common: &kafka-common
  image: apache/kafka:4.2.0
  environment: &kafka-common-env
    KAFKA_PROCESS_ROLES: broker,controller
    KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka1:9093,2@kafka2:9093,3@kafka3:9093
    KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
    KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
    KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
    CLUSTER_ID: 4L6g3nShT-eMCtK--X86sw
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
    KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
    KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
    KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR: 3
    KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR: 2
    KAFKA_DEFAULT_REPLICATION_FACTOR: 3
    KAFKA_MIN_INSYNC_REPLICAS: 2
    KAFKA_NUM_PARTITIONS: 3
    KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
    KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
    KAFKA_HEAP_OPTS: "-Xmx1G -Xms1G"

services:

  kafka1:
    <<: *kafka-common
    container_name: kafka1
    hostname: kafka1
    ports: ["9092:9092"]
    environment:
      <<: *kafka-common-env
      KAFKA_NODE_ID: 1
      KAFKA_LISTENERS: INTERNAL://0.0.0.0:19092,EXTERNAL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka1:19092,EXTERNAL://localhost:9092
    volumes: ["kafka1-data:/var/lib/kafka/data"]

  kafka2:
    <<: *kafka-common
    container_name: kafka2
    hostname: kafka2
    ports: ["9094:9094"]
    environment:
      <<: *kafka-common-env
      KAFKA_NODE_ID: 2
      KAFKA_LISTENERS: INTERNAL://0.0.0.0:19092,EXTERNAL://0.0.0.0:9094,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka2:19092,EXTERNAL://localhost:9094
    volumes: ["kafka2-data:/var/lib/kafka/data"]

  kafka3:
    <<: *kafka-common
    container_name: kafka3
    hostname: kafka3
    ports: ["9096:9096"]
    environment:
      <<: *kafka-common-env
      KAFKA_NODE_ID: 3
      KAFKA_LISTENERS: INTERNAL://0.0.0.0:19092,EXTERNAL://0.0.0.0:9096,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka3:19092,EXTERNAL://localhost:9096
    volumes: ["kafka3-data:/var/lib/kafka/data"]

  kafka-ui:
    image: kafbat/kafka-ui:latest
    container_name: kafka-ui-cluster
    depends_on: [kafka1, kafka2, kafka3]
    ports: ["8080:8080"]
    environment:
      KAFKA_CLUSTERS_0_NAME: kafka-lab-cluster
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka1:19092,kafka2:19092,kafka3:19092
      DYNAMIC_CONFIG_ENABLED: "true"

volumes:
  kafka1-data:
  kafka2-data:
  kafka3-data:
```

Uso:

```bash
docker compose -f docker-compose.cluster.yml up -d
```

En tus apps, `bootstrap-servers: localhost:9092,localhost:9094,localhost:9096`.

> **⚠️ Producción.** En un clúster real los controllers van **separados** de los brokers
> (`process.roles=controller` en 3 nodos pequeños, `process.roles=broker` en los demás). El
> modo combinado es solo para desarrollo.

**🔬 Experimento (hazlo cuando llegues al módulo 11):**

```bash
# Topic con RF=3 y minISR=2
kt --create --topic test.resiliencia --partitions 1 --replication-factor 3 \
   --config min.insync.replicas=2

docker compose -f docker-compose.cluster.yml stop kafka3   # 1 caído → sigue funcionando
docker compose -f docker-compose.cluster.yml stop kafka2   # 2 caídos → acks=all falla
```

Con dos brokers caídos, un productor con `acks=all` recibe
`NotEnoughReplicasException`. Kafka prefiere rechazar la escritura antes que aceptar un
dato que podría perderse. Ver ese error en vivo enseña más que leerlo.

---

## 5.7 Variante: Schema Registry (módulo 13)

**`docker/docker-compose.registry.yml`**

```yaml
name: kafka-lab

services:
  schema-registry:
    image: confluentinc/cp-schema-registry:8.0.0
    container_name: schema-registry
    ports:
      - "8085:8085"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8085
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: PLAINTEXT://kafka:19092
      SCHEMA_REGISTRY_KAFKASTORE_TOPIC: _schemas
      SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR: 1
      SCHEMA_REGISTRY_SCHEMA_COMPATIBILITY_LEVEL: backward
```

Se levanta encima del compose principal (mismo `name:` ⇒ misma red y mismo proyecto):

```bash
docker compose -f docker-compose.yml -f docker-compose.registry.yml up -d
```

Para que `kafka-ui` muestre los esquemas, añade a su bloque `environment`:

```yaml
      KAFKA_CLUSTERS_0_SCHEMAREGISTRY: http://schema-registry:8085
```

Comprobación:

```bash
curl -s http://localhost:8085/subjects
# []
```

---

## 5.8 Operación diaria

```bash
docker compose up -d              # levantar
docker compose ps                 # estado
docker compose logs -f kafka      # logs
docker compose stop               # parar conservando datos
docker compose down               # parar y borrar contenedores (los volúmenes quedan)
docker compose down -v            # BORRAR TAMBIÉN LOS DATOS — empezar de cero
docker compose restart kafka
```

Cuando algo se comporte de forma inexplicable en el laboratorio, `down -v` y volver a crear
los topics resuelve el 90% de los casos. En producción esa opción no existe, y por eso el
módulo 14 importa.

---

## 5.9 Diagnóstico de problemas frecuentes

| Síntoma | Causa habitual | Solución |
|---|---|---|
| `Connection to node -1 (localhost/127.0.0.1:9092) could not be established` | el broker no arrancó o el puerto no está mapeado | `docker compose ps`, `logs kafka` |
| El cliente conecta y se queda colgado sin consumir | `advertised.listeners` mal: anuncia `kafka:19092` a un cliente del host | usa el listener EXTERNAL (`localhost:9092`) |
| `UnknownTopicOrPartitionException` | el topic no existe y la creación automática está desactivada | créalo con `kt --create` |
| `TimeoutException: Topic not present in metadata after 60000 ms` | mismo caso anterior, visto desde el productor | ídem |
| El consumidor no recibe nada, pero hay mensajes | `auto.offset.reset=latest` con grupo nuevo | usa `earliest` o produce después de arrancar |
| Rebalanceos constantes | procesamiento más lento que `max.poll.interval.ms` | baja `max.poll.records` |
| `NotEnoughReplicasException` | menos ISR que `min.insync.replicas` | revisa brokers caídos |
| El broker no arranca tras cambiar `CLUSTER_ID` | el volumen tiene el ID anterior | `docker compose down -v` |
| Puerto 8080 ocupado | otra cosa lo usa | cambia el mapeo de `kafka-ui` |

---

## Puntos clave del módulo

1. **Dos listeners** (INTERNAL para contenedores, EXTERNAL para el host) es obligatorio.
   Es el fallo número uno de Kafka en Docker.
2. `auto.create.topics.enable=false` desde el principio. Los topics se crean a propósito.
3. `kafka-consumer-groups.sh --describe` y su columna `LAG` van a ser tu herramienta más
   usada.
4. `--reset-offsets` es la red de seguridad de Kafka: reprocesar es una operación normal.
5. Añadir particiones rompe el orden por clave. No es una operación inocente.

---

[← 04 Conceptos](04-conceptos-fundamentales.md) · [Índice](README.md) · [Siguiente: Proyecto Productor →](06-proyecto-productor.md)
