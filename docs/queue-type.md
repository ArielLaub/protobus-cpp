# Queue Type (classic / quorum)

`queueType` sets the RabbitMQ queue type of every durable queue protobus
declares for a service. Added in 2.1.0, as TypeScript protobus 2.7's
`queueType`. Opt-in: left unset, nothing changes.

## Why it exists

RabbitMQ fixes a queue's type when the queue is created. Every later declare is
compared with the existing queue, and a declare that sends **no**
`x-queue-type` is compared with the **vhost's default queue type** (`classic`
unless the vhost says otherwise). So a queue that was created quorum (by an
operator, a policy-era migration, or another client) cannot be redeclared by a
service that names no type:

```
406 PRECONDITION_FAILED - inequivalent arg 'x-queue-type' for queue 'User.Service'
in vhost '/': received 'classic' but current is 'quorum'
```

The service fails to start, on every restart, on any version. Naming the type
removes the dependency on the vhost default.

## Usage

Per service:

<!-- doc-check: compile proto=examples/calculator/proto -->
```cpp
#include "Calculator.protobus.h"

class CalculatorService : public Calculator::ServiceBase {
 public:
  using ServiceBase::ServiceBase;
};

std::shared_ptr<CalculatorService> quorumService(protobus::Context& context) {
  protobus::MessageServiceOptions options;
  options.queueType = protobus::QueueType::Quorum;
  return std::make_shared<CalculatorService>(context, options);
}
```

Or once for every service in the process, through the environment:

```bash
PROTOBUS_QUEUE_TYPE=quorum   # or classic; unset / empty / off = no x-queue-type
```

A service's own `queueType` wins over the environment. Any other value
(`PROTOBUS_QUEUE_TYPE=quorom`) throws `protobus::InvalidQueueTypeError` when the
service is constructed, before any broker I/O. A queue type read from your own
configuration can be parsed with `protobus::parseQueueType("quorum")`, which
refuses anything but `quorum` and `classic` with the same exception.

## What it applies to

| Queue | Declared with `x-queue-type` |
|---|---|
| `<Service>` (requests) | yes |
| `<Service>.Retry`, `<Service>.DLQ` (request retry ladder, when `retry.maxRetries > 0`) | yes |
| `<Service>.Events` | yes |
| `<Service>.Events.Retry`, `<Service>.Events.DLQ` (when `eventRetry` is on) | yes |
| Anonymous queues: RPC reply queue, stream-cancel queue, anonymous event listeners | **never**: they are exclusive and auto-delete, which a quorum queue cannot be |

All of them, or none: a service whose request queue is quorum but whose
`.Retry` queue is declared without a type restarts into the same 406. The
redeclares after a reconnection carry the type too. `MessageListener` and
`EventListener` constructed directly take it as their last constructor
argument.

## Quorum and priority

A quorum queue does not accept `x-max-priority` (the broker answers
`invalid arg 'x-max-priority' ... of queue type rabbit_quorum_queue`), so
`queueType = QueueType::Quorum` together with `maxPriority` throws
`InvalidQueueTypeError` at construction.

Quorum queues have two built-in priority levels instead: a message whose
priority is **5 or more** is high, anything below is normal.
`Config::PRIORITY_HIGH` (1) and `Config::PRIORITY_CONTROL` (2) are therefore
both *normal* on a quorum queue: per-call priority has no effect there unless
the caller sends 5 or more.

## Retry and DLQ on quorum

The retry ladder works unchanged: `.Retry` carries `x-message-ttl` and
`x-dead-letter-exchange`, both supported by quorum queues (RabbitMQ 3.10+), and
protobus retries by republishing to the retry exchange and acking the original
(never by `nack` with requeue).

One quorum-only behaviour to know: RabbitMQ 4.x gives every quorum queue a
default **delivery limit of 20**. A message *returned* to the queue more than
that (its consumer's channel closed while it was unacked, e.g. a process
crashing on it every time) is dropped, or dead-lettered if the queue has a
dead-letter exchange. On a classic queue the same message would be redelivered
forever. Set a `delivery-limit` policy if you need a different bound.

## Switching an existing queue's type

The type cannot be changed in place. Switching a live service:

1. Deploy the version that sets `queueType` (or `PROTOBUS_QUEUE_TYPE`).
2. Per service: drain or accept losing what is queued, delete `<Service>`,
   `<Service>.Events`, and their `.Retry` / `.DLQ`, then restart the service:
   it redeclares them with the new type, and its bindings with them.

Until step 2 runs for a service, its restarts fail with the 406 above, because
the existing queues still have the old type. Do the two for one service at a
time.

## Testing

`protobus::testing::MemoryBroker` compares queue types as RabbitMQ does, so the
406 reproduces in memory: a declare without `x-queue-type` means the vhost's
default type (`setDefaultQueueType()`, classic unless set), and
`queueType(name)` reports the type a queue was created with.
