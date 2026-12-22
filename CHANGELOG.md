# Changelog

## 2.1.0 (unreleased)

### Added

- **`MessageServiceOptions::queueType` (`protobus::QueueType::Quorum` /
  `Classic`) for a service's queues**, or process-wide through
  `PROTOBUS_QUEUE_TYPE` (the option wins). Set, every durable named queue the
  service declares (`<Service>`, `<Service>.Events`, and the `.Retry` /
  `.DLQ` of each, including the redeclares after a reconnection) is declared
  with that `x-queue-type`. Without it, a service could not restart against
  quorum queues on a vhost whose default type is classic: RabbitMQ compares a
  type-less declare with the vhost default and refuses it with 406
  "inequivalent arg 'x-queue-type'". Anonymous (exclusive) queues never carry
  it. Unset, the declarations are byte-identical to 2.0.0. `queueType` quorum
  together with `maxPriority` throws the new `protobus::InvalidQueueTypeError`
  at construction (quorum queues have no `x-max-priority`; their built-in high
  level is priority >= 5), as does an unknown `PROTOBUS_QUEUE_TYPE` or an
  unknown string given to `protobus::parseQueueType`. `MessageListener` and
  `EventListener` take it as a new, defaulted last constructor argument. See
  [Queue Type](docs/queue-type.md). Mirrors TypeScript protobus 2.7.0.
- `testing::MemoryBroker` compares `x-queue-type` as RabbitMQ does: a declare
  without it means the vhost's default type (`setDefaultQueueType()`, classic
  unless set), a different type is a 406 "inequivalent arg 'x-queue-type'",
  and a quorum queue refuses `x-max-priority`, exclusivity and
  non-durability. `queueType(name)` and `queueNames()` report what was
  declared.

### Fixed

- `testing::MemoryBroker`: closing a connection that owned an exclusive queue
  read the queue's name after freeing it, while removing its bindings (a
  heap use-after-free AddressSanitizer reports).

### Security

- A dependency audit in CI (`scripts/check-dependency-versions.sh`, on the
  Linux and macOS jobs) fails the build when the installed rabbitmq-c,
  protobuf or abseil predates its security fixes. rabbitmq-c must be 0.17.0
  or later, or a distribution package with the fixes backported (Ubuntu 24.04:
  0.11.0-1ubuntu0.2): CVE-2026-44235 and CVE-2026-44236 (heap overflow and
  size_t underflow in frame and login-handshake parsing, from a malicious
  broker), CVE-2026-59986 (bounds-check overflow on 32-bit), CVE-2026-61547
  (heap overflow in `amqp_send_frame`), CVE-2023-35789 (CLI tools only).
  abseil: CVE-2025-0838 (Ubuntu 24.04: 20220623.1-3.1ubuntu3.2, Homebrew
  20250127 or later). The protobuf C++ runtime has no open advisory: Ubuntu
  24.04's 3.21.12-8.2ubuntu0.4 (its Python, Java and PHP fixes) and
  Homebrew's current release both pass. CMake warns when it finds a
  rabbitmq-c older than 0.17.0.

## 2.0.0 (unreleased)

The first release of the C++ port of protobus, wire-compatible with
TypeScript protobus 2.5, protobus-py 2.0 and protobus-go 2.0. Its major
version follows the protocol generation the other ports share.

- The TypeScript port's design, class for class: `Context`, `Connection`,
  `MessageFactory`, the dispatchers and listeners, `MessageService`,
  `RunnableService`, `ProxiedService` and `ServiceProxy`.
- Services generated from `.proto` files: a `<Service>Base` class with a
  virtual method per rpc, and a typed `<Service>Proxy`. Server streams are
  C++20 coroutines (`protobus::Generator<T>`), consumed with range-for.
- Retries through `<Service>.Retry` and dead-lettering to `<Service>.DLQ`,
  with the metadata headers every port writes; the caller is answered once
  retries are spent, including after a processing timeout.
- Events with topic patterns, typed and dynamic subscriptions, and opt-in
  event retry.
- The custom types `bigint` (with `protobus::Uint256`) and `timestamp`, plus
  user-declared custom types.
- Publisher confirms on every publish, with ambiguous outcomes reported as
  such, a bound on publishes the broker has not answered (held through
  ambiguous timeouts, retiring a channel that stops confirming) and on those
  queued behind it, mandatory returns matched to the exact publish, and
  caller-supplied message ids.
- Unary calls bounded end to end by their deadline, confirm included; closing
  a context fails its pending calls and streams at once.
- Reconnection with coordinated restoration of every component; a channel
  lost on a live connection is rebuilt, and a consumer the broker cancels is
  restored.
- Priority queues, instance-named services, early acknowledgement, graceful
  shutdown and structured logging.
- Thread-safety guard rails: opt-in serialized handlers
  (`MessageServiceOptions::serializeHandlers`), blocking calls refused with
  `std::logic_error` on threads that must not block, and a `Context`
  destroyed under running handlers reported (and aborted on, in debug
  builds). See docs/threading.md.
- The `protobus-cpp` CLI, the `protoc-gen-protobus-cpp` plugin and
  `protobus_generate()` for CMake.
- `protobus::testing::MemoryBroker`, an in-memory broker for tests.
- Builds on the protobuf and rabbitmq-c that Debian and Ubuntu ship (3.21 and
  0.11) as well as current releases.
- Suites: unit (in-memory broker), integration (RabbitMQ 3 and 4) and
  cross-language (against the TypeScript, Python and Go ports, both
  directions), plus sanitizer builds and compiled documentation snippets.
