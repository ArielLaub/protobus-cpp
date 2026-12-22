# protobus-cpp documentation

| Start | |
|---|---|
| [Getting Started](getting-started.md) | From an empty directory to a service, a client, events and a test |
| [Services](services.md) | Implementing services: options, retries, concurrency, lifecycle |
| [Clients](clients.md) | Calling services: options, timeouts, errors, the dynamic proxy |
| [Streaming](streaming.md) | Server streaming and cancellation |
| [Events](events.md) | Publishing and subscribing, topic patterns, event retry |
| [Errors](errors.md) | The error model, retries and dead letters |
| [Queue Type](queue-type.md) | Classic or quorum queues: `queueType` and `PROTOBUS_QUEUE_TYPE` |

| Reference | |
|---|---|
| [Configuration](configuration.md) | Environment variables and reconnection |
| [Code generation](codegen.md) | The CLI, the protoc plugin, `protobus_generate()`, custom types |
| [Testing](testing.md) | The in-memory broker and the suites |
| [Compatibility](compatibility.md) | The wire contract and how the ports differ |
| [Threading and lifetimes](threading.md) | Which thread runs what, what may block, serialized handlers, lifetimes |
| [Architecture](architecture.md) | Threads, ownership and reconnection |
| [Security](security.md) | Dispatch checks, error exposure, logging |

The C++ snippets marked for it in these pages are compiled by the test suite
(`scripts/check-doc-snippets.py`), so they track the API.

## Other languages

The `.proto` files are the contract and RabbitMQ does the routing, so a port
needs only protobuf and an AMQP client.

| Language | Repo | Status |
|---|---|---|
| TypeScript | [protobus](https://github.com/ArielLaub/protobus) | stable (reference) |
| Python | [protobus-py](https://github.com/ArielLaub/protobus-py) | stable |
| Go | [protobus-go](https://github.com/ArielLaub/protobus-go) | stable |
| C++ | [protobus-cpp](https://github.com/ArielLaub/protobus-cpp) (this repository) | new |
| Java | [protobus-java](https://github.com/ArielLaub/protobus-java) | new |
| C# | [protobus-csharp](https://github.com/ArielLaub/protobus-csharp) | new |
| Rust | [protobus-rs](https://github.com/ArielLaub/protobus-rs) | new |

This port's CI runs it against the TypeScript, Python and Go ports' real
libraries, in both directions, and each port since runs its own suite against
this one; the differences that remain are listed in [Compatibility](compatibility.md).
