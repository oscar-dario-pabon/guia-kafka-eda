# 01 — Arquitectura Orientada a Eventos (EDA)

[← Índice](README.md) · [Siguiente: Qué es Kafka →](02-que-es-kafka.md)

---

## 1.1 El problema que resuelve

Empecemos por el dolor, no por la definición.

Tienes un e-commerce. Cuando alguien confirma un pedido hay que: cobrar, reservar
inventario, notificar al cliente, avisar a logística, actualizar el dashboard de ventas,
alimentar el motor de recomendaciones y registrar el evento para auditoría.

La implementación ingenua, síncrona:

```java
@Transactional
public Order confirm(OrderRequest req) {
    Order order = repository.save(new Order(req));
    paymentClient.charge(order);          // HTTP
    inventoryClient.reserve(order);       // HTTP
    notificationClient.sendEmail(order);  // HTTP
    logisticsClient.schedule(order);      // HTTP
    analyticsClient.track(order);         // HTTP
    recommendationClient.feed(order);     // HTTP
    return order;
}
```

Este código tiene cuatro problemas estructurales, y ninguno se arregla con más retries:

**1. Disponibilidad multiplicativa.** Si cada servicio tiene 99.9% de disponibilidad, la
operación completa tiene `0.999^6 ≈ 99.4%`. Pasaste de 43 minutos de caída al mes a 4
horas. Añadir servicios *empeora* el sistema.

**2. Latencia aditiva.** La respuesta al usuario tarda lo que tarda la suma de las seis
llamadas. El cliente espera por el motor de recomendaciones, algo que no le importa.

**3. Acoplamiento de despliegue.** `OrderService` conoce a los seis. Añadir un séptimo
consumidor (por ejemplo, un servicio antifraude) exige modificar, testear y desplegar
`OrderService`. El equipo de pedidos se convierte en cuello de botella de todos los demás.

**4. Consistencia imposible.** ¿Qué pasa si el cobro funciona y la reserva de inventario
falla? `@Transactional` no cubre llamadas HTTP. Estás haciendo un commit distribuido a
mano, y mal.

La arquitectura orientada a eventos invierte la dirección de la dependencia:

```java
@Transactional
public Order confirm(OrderRequest req) {
    Order order = repository.save(new Order(req));
    events.publish(new OrderConfirmed(order));   // uno solo
    return order;
}
```

`OrderService` ya no sabe quién escucha. Puede haber cero consumidores o veinte. Añadir
antifraude no toca una línea de este código.

```mermaid
flowchart LR
    subgraph SYNC["Síncrono · acoplado"]
        direction TB
        O1["OrderService"] --> PA["Payment"]
        O1 --> IN["Inventory"]
        O1 --> NO["Notification"]
        O1 --> LO["Logistics"]
        O1 --> AN["Analytics"]
        O1 --> RE["Recommendation"]
    end

    subgraph EDA["Orientado a eventos · desacoplado"]
        direction TB
        O2["OrderService"] --> T[["topic shop.orders.confirmed.v1"]]
        T --> PA2["Payment"]
        T --> IN2["Inventory"]
        T --> NO2["Notification"]
        T --> LO2["Logistics"]
        T --> AN2["Analytics"]
        T --> RE2["Recommendation"]
        T -. "se añade sin tocar OrderService" .-> NEW["Antifraude"]
    end
```

---

## 1.2 Qué es un evento (y qué no)

Un **evento** es un registro inmutable de un hecho que ya ocurrió.

Tres propiedades que definen todo:

- **Pasado.** `OrderConfirmed`, no `ConfirmOrder`. Un evento no pide nada, informa.
- **Inmutable.** Ocurrió. No se edita ni se borra. Si estaba mal, emites un evento
  correctivo (`OrderCorrected`), igual que en contabilidad de partida doble.
- **Sin destinatario.** El emisor no sabe ni le importa quién lo consume.

Esa última propiedad es la que hace toda la diferencia. Compara:

| | Comando | Evento | Query |
|---|---|---|---|
| Intención | "haz esto" | "esto pasó" | "dime esto" |
| Nombre | imperativo (`ReserveStock`) | pasado (`StockReserved`) | interrogativo (`GetStock`) |
| Destinatarios | exactamente uno | 0..N desconocidos | uno |
| Puede rechazarse | sí | no (ya ocurrió) | n/a |
| Acoplamiento | emisor conoce receptor | ninguno | fuerte |

**Error muy común:** publicar comandos disfrazados de eventos. Si tu "evento" se llama
`SendWelcomeEmail` y viaja por Kafka, no tienes EDA: tienes RPC asíncrono con pasos
extra. El emisor sigue sabiendo exactamente qué debe pasar después.

Esto no significa que los comandos sean malos — significa que hay que llamarlos por su
nombre. Un topic de comandos (`shop.email.send.v1`) es legítimo, pero es una cola de
trabajo, no un flujo de eventos de dominio, y no se diseña igual.

### Anatomía de un evento bien formado

```json
{
  "eventId": "5f6a1e2b-9c3d-4e5f-a0b1-c2d3e4f5a6b7",
  "eventType": "shop.orders.confirmed",
  "eventVersion": 1,
  "occurredAt": "2026-08-19T14:32:11.482Z",
  "producer": "order-service@2.14.0",
  "correlationId": "req-88f21ac0",
  "causationId": "3a1b...",
  "subject": "ORD-10045",
  "data": {
    "orderId": "ORD-10045",
    "customerId": "CUST-991",
    "totalAmount": 249.90,
    "currency": "EUR",
    "items": [ { "sku": "SKU-77", "qty": 2, "unitPrice": 124.95 } ]
  }
}
```

Los campos que la gente olvida y luego lamenta:

- **`eventId`** — identificador único del evento. Es lo que permite deduplicar en el
  consumidor. Sin esto, la idempotencia (módulo 11) es imposible.
- **`occurredAt`** — el momento del *hecho de negocio*, no el momento de publicación. Son
  distintos y la diferencia importa cuando reprocesas histórico.
- **`correlationId`** — hilo que une todos los eventos originados por una misma petición.
  Es lo que hace posible depurar en producción.
- **`causationId`** — el `eventId` del evento que causó éste. Con `correlationId` +
  `causationId` puedes reconstruir el árbol causal completo de una operación.
- **`eventVersion`** — te salvará dentro de dieciocho meses. Ver módulo 08.

---

## 1.3 Los patrones de EDA

No hay "una" arquitectura de eventos. Hay al menos cinco patrones distintos que la gente
mete en el mismo saco, y confundirlos es la principal fuente de diseños malos.

### Patrón 1 — Event Notification

El evento es un aviso mínimo: "algo pasó con la entidad X". El consumidor, si le interesa,
llama de vuelta al emisor para pedir detalles.

```json
{ "eventType": "OrderConfirmed", "orderId": "ORD-10045" }
```

**A favor:** payload minúsculo, cero duplicación de datos, el emisor mantiene una única
fuente de verdad.

**En contra:** reintroduces el acoplamiento síncrono (el callback HTTP). Si el emisor está
caído, el consumidor no puede procesar. Y con muchos consumidores generas una tormenta de
lecturas contra el emisor justo después de cada evento.

**Cuándo:** los datos son grandes, sensibles o cambian rápido; y tienes pocos consumidores.

### Patrón 2 — Event-Carried State Transfer

El evento lleva todo el estado que un consumidor razonable podría necesitar.

```json
{ "eventType": "OrderConfirmed", "order": { ...todo el pedido... } }
```

**A favor:** desacoplamiento temporal real. El consumidor procesa aunque el emisor lleve
horas caído. Cada consumidor puede mantener su propia réplica local de solo lectura.

**En contra:** duplicación de datos, eventos más pesados, y el esquema del evento se
convierte en una API pública que tienes que versionar con cuidado.

**Cuándo:** es el default sensato para la mayoría de sistemas de microservicios. Kafka
está diseñado precisamente para esto (retención larga, replay, compactación).

> **⚠️ Producción.** El punto medio práctico: lleva el estado que define el evento y los
> identificadores para lo demás. En `OrderConfirmed` incluye importe, moneda, cliente y
> líneas; no incluyas la dirección postal completa del cliente ni su historial. Si tu
> evento supera unos pocos cientos de KB, algo está mal modelado.

### Patrón 3 — Event Sourcing

Aquí sube la apuesta: el log de eventos **es** la base de datos. El estado actual no se
almacena, se deriva reproduciendo los eventos.

```mermaid
flowchart LR
    A["OrderCreated"] --> B["ItemAdded"]
    B --> C["ItemAdded"]
    C --> D["DiscountApplied"]
    D --> E["OrderConfirmed"]
    E --> F["OrderShipped"]
    F -.-> S(["Estado actual = fold de todos los eventos"])
```

**A favor:** auditoría perfecta por construcción, capacidad de responder "¿cómo estaba
esto el 3 de marzo?", debugging temporal, y puedes crear proyecciones nuevas sobre
historia pasada.

**En contra:** es *mucho* más difícil de lo que parece. Consultas ad-hoc complicadas,
snapshots necesarios por rendimiento, migración de esquemas de eventos históricos que no
puedes reescribir, y una curva de aprendizaje que hunde equipos.

**Cuándo:** dominios donde la historia *es* el negocio — contabilidad, trading, seguros,
sistemas regulados. **No** lo apliques a todo tu sistema. Aplícalo al agregado que lo
justifica y deja el resto en CRUD.

> Kafka **puede** ser el event store, pero no es lo que mejor hace. Cargar un agregado
> exige leer todos sus eventos, y Kafka no indexa por clave de agregado. Para event
> sourcing serio mira EventStoreDB, o una tabla en PostgreSQL con Kafka como bus de
> distribución.

### Patrón 4 — CQRS

Separar el modelo de escritura del de lectura. Los eventos son el puente.

```mermaid
flowchart LR
    CMD["Comando"] --> W["Modelo de escritura<br/>normalizado · PostgreSQL"]
    W --> EV(["Evento"])
    EV --> R1["Modelo de lectura<br/>Elasticsearch · búsqueda"]
    EV --> R2["Modelo de lectura<br/>Redis · caché"]
    EV --> R3["Modelo de lectura<br/>MongoDB · vistas"]
    R1 --> Q["Consultas"]
    R2 --> Q
    R3 --> Q
```

**A favor:** cada lado escala y se modela según sus necesidades. Lecturas ultrarrápidas
sin comprometer la integridad de las escrituras.

**En contra:** consistencia eventual visible para el usuario. El clásico "guardé y no
aparece en la lista". Hay que diseñar la UI para eso (optimistic UI, versión en la
respuesta, polling corto).

**Cuándo:** ratio lectura/escritura muy asimétrico, o necesidades de consulta que el
modelo de escritura no puede satisfacer sin destrozarse.

### Patrón 5 — Saga (coordinación de transacciones distribuidas)

No hay transacciones ACID entre servicios. Una saga es una secuencia de transacciones
locales, cada una con su **compensación**.

**Coreografía** — cada servicio reacciona a eventos, sin coordinador:

```mermaid
flowchart TD
    OC["OrderConfirmed"] --> PAY["Payment<br/>PaymentAuthorized"]
    PAY --> INV["Inventory<br/>StockReserved"]
    INV --> SHIP["Shipping<br/>ShipmentScheduled"]
    SHIP --> OK(["Pedido completado"])

    INV -. "falla" .-> FAIL["StockReservationFailed"]
    FAIL --> REF["Payment<br/>PaymentRefunded"]
    REF --> CAN["Order<br/>OrderCancelled"]

    classDef comp stroke-width:2px,stroke-dasharray:4 3
    class FAIL,REF,CAN comp
```

**Orquestación** — un componente dirige explícitamente:

```mermaid
flowchart TD
    S(["OrderSaga · orquestador"]) --> P1["1 · authorizePayment"]
    P1 -- ok --> P2["2 · reserveStock"]
    P1 -- falla --> E1(["Fin · pedido rechazado"])
    P2 -- ok --> P3["3 · scheduleShipment"]
    P2 -- falla --> C1["Compensar<br/>refundPayment"]
    P3 -- ok --> OK(["Pedido completado"])
    P3 -- falla --> C2["Compensar<br/>releaseStock + refundPayment"]
    C1 --> E2(["Fin · pedido cancelado"])
    C2 --> E2

    classDef comp stroke-width:2px,stroke-dasharray:4 3
    class C1,C2 comp
```

| | Coreografía | Orquestación |
|---|---|---|
| Acoplamiento | mínimo | el orquestador conoce a todos |
| Visibilidad del flujo | ninguna (está implícito) | explícita en un sitio |
| Debugging | difícil | manejable |
| Sagas de 3+ pasos | se vuelve caos | escala bien |

**Regla práctica:** coreografía hasta 3 pasos, orquestación a partir de ahí. Y de todas
formas necesitas *timeouts* en cada paso: una saga que se queda esperando un evento que
nunca llegará es un pedido colgado para siempre.

> **⚠️ Producción.** Las compensaciones no son rollbacks. Un `PaymentRefunded` deja huella
> en el extracto del cliente. El negocio tiene que aceptar explícitamente ese modelo, y a
> veces la compensación correcta es "abrir un ticket para un humano".

---

## 1.4 Las tres formas de acoplamiento

Esta es la lente que más te va a servir para evaluar diseños.

**Acoplamiento temporal** — ¿ambas partes deben estar vivas a la vez?
REST: sí. Mensajería asíncrona: no. Este es el que EDA elimina de forma más clara.

**Acoplamiento espacial (de ubicación)** — ¿el emisor necesita saber dónde está el
receptor? REST: sí (URL, service discovery). Pub/sub: no, solo conoce el nombre del topic.

**Acoplamiento de esquema** — ¿ambas partes deben coincidir en la forma de los datos?
**Este no desaparece nunca.** EDA lo cambia de sitio: pasa de estar en el contrato HTTP a
estar en el esquema del evento. Es la deuda que la gente olvida cuando dice "los eventos
nos desacoplan".

De hecho el acoplamiento de esquema en EDA es *más peligroso* que en REST, porque es
invisible: si rompes un contrato REST, el cliente falla en la siguiente llamada y te
enteras. Si rompes un esquema de evento, un consumidor del que ni te acuerdas empieza a
fallar silenciosamente a las 3 de la mañana. Por eso los módulos 08 y 13 dedican tanto
espacio al versionado.

---

## 1.5 Consistencia eventual: lo que hay que aceptar

En EDA el sistema es **eventualmente consistente**. Entre "el pedido se confirmó" y "el
dashboard lo muestra" hay una ventana de milisegundos a minutos.

Lo que *no* puedes asumir:

- Que un consumidor procesó cuando el productor terminó.
- Que dos consumidores del mismo evento están sincronizados entre sí.
- Que los eventos llegan en orden **global** (Kafka solo garantiza orden por partición —
  módulo 04).
- Que un evento llega exactamente una vez sin que hagas trabajo extra (módulo 11).

Lo que sí puedes construir encima:

- Orden por entidad, eligiendo bien la clave de particionado.
- Idempotencia en el consumidor, con `eventId` + tabla de deduplicación.
- Detección de huecos con números de secuencia por entidad.
- Reconciliación periódica: un job que compara y corrige divergencias. **Casi ningún
  sistema EDA maduro vive sin esto.** Los eventos se pierden por bugs, no por el broker.

---

## 1.6 Cuándo NO usar eventos

Esta sección es la que suele faltar en la literatura, y es la más rentable.

**No uses eventos cuando el llamador necesita la respuesta para continuar.** Validar un
cupón antes de mostrar el precio es una query. Hacerlo con eventos es masoquismo.

**No uses eventos para consistencia fuerte inmediata.** Reservar la última butaca del
avión necesita una transacción, no eventualidad. Modela ese agregado dentro de un límite
transaccional.

**No uses eventos entre módulos del mismo servicio.** Si emisor y consumidor se despliegan
juntos y comparten base de datos, un evento es indirección sin beneficio. Usa una llamada
a método. Los eventos in-process de Spring (`ApplicationEventPublisher`) tienen su lugar,
pero no son EDA distribuida.

**No uses eventos si el equipo no tiene observabilidad.** Un sistema asíncrono sin
tracing distribuido, sin métricas de lag y sin visor de DLT es una caja negra. Vas a pasar
semanas depurando "el pedido no llegó" sin herramientas para saber dónde murió. Si vas a
adoptar EDA, el módulo 14 no es opcional: es prerrequisito.

**No uses eventos por moda.** Un monolito modular bien hecho supera a un sistema
distribuido mal hecho en prácticamente todas las métricas: latencia, coste, tiempo de
desarrollo y facilidad de depuración.

### La pregunta que decide

> ¿El emisor necesita saber qué pasó con lo que emitió?

- **Sí** → probablemente quieres request/response, o un comando con respuesta.
- **No** → evento.

---

## 1.7 Dónde encaja Kafka

Nada de lo anterior menciona Kafka, y es a propósito: EDA es un estilo arquitectónico,
Kafka es una implementación. Puedes hacer EDA con RabbitMQ, con SQS, con Pulsar o con una
tabla de PostgreSQL y polling.

Lo que Kafka aporta específicamente, y por lo que se ha convertido en el default:

- **Retención**: los eventos no se borran al consumirse. Un consumidor nuevo puede leer
  desde el principio. Esto es lo que hace viable *event-carried state transfer* y
  *event sourcing*.
- **Replay**: puedes rebobinar y reprocesar. Es la red de seguridad ante bugs en
  consumidores.
- **Orden por partición** con throughput horizontal: el compromiso correcto para casi
  todos los dominios.
- **Multi-consumidor real**: N grupos de consumidores independientes leen el mismo flujo
  sin interferirse ni duplicar almacenamiento.

Eso es lo que veremos a continuación.

---

## Puntos clave del módulo

1. Un evento es un hecho pasado, inmutable y sin destinatario. Si tiene destinatario, es
   un comando.
2. EDA elimina el acoplamiento temporal y espacial, pero **no** el de esquema — lo mueve y
   lo hace más peligroso por invisible.
3. Hay cinco patrones distintos (notification, state transfer, event sourcing, CQRS,
   saga); confundirlos produce diseños malos. Event-carried state transfer es el default
   sensato.
4. La consistencia eventual es una decisión de negocio, no solo técnica. Necesita
   reconciliación.
5. La pregunta de oro: *¿el emisor necesita saber qué pasó después?* Si sí, no es un
   evento.
6. Sin observabilidad, EDA es una caja negra. No adoptes lo primero sin lo segundo.

---

[← Índice](README.md) · [Siguiente: Qué es Kafka →](02-que-es-kafka.md)
