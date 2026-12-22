// The RabbitMQ queue type a service declares its durable queues with.
//
// RabbitMQ fixes a queue's type at declare time, and a redeclare whose
// x-queue-type differs from the existing queue's is a 406 PRECONDITION_FAILED
// ("inequivalent arg 'x-queue-type'"). A declare WITHOUT the argument is
// compared against the vhost's default queue type, so a service that never
// names a type cannot start against a quorum queue on a vhost whose default is
// classic. Naming the type removes that dependency on the vhost.
//
// Applies to every durable NAMED queue protobus declares for a service: the
// request queue <Svc>, the event queue <Svc>.Events, and the retry ladder of
// each (.Retry, .DLQ). Anonymous queues (RPC replies, stream cancels) are
// exclusive and auto-delete, which a quorum queue cannot be, so they never
// carry it.
//
// Left unset (the default), no x-queue-type argument is sent at all, which is
// byte-identical to every version before 2.1.0.
#pragma once

#include <optional>
#include <string>

namespace protobus {

enum class QueueType {
  // A replicated quorum queue. No x-max-priority: two built-in priority levels
  // instead (a message priority of 5 or more is high).
  Quorum,
  // A classic queue, RabbitMQ's default unless the vhost says otherwise.
  Classic,
};

// The value sent as x-queue-type: "quorum" or "classic".
const char* toString(QueueType type);

// "quorum" or "classic", exactly. Anything else throws InvalidQueueTypeError.
QueueType parseQueueType(const std::string& value);

// Parse PROTOBUS_QUEUE_TYPE. Null, empty and "off" mean no x-queue-type;
// "quorum" / "classic" (any case, trimmed) name the type; anything else throws
// InvalidQueueTypeError, so a typo fails the service at startup instead of
// quietly declaring the vhost's default type.
std::optional<QueueType> parseQueueTypeEnv(const char* raw);

// Quorum queues have no x-max-priority: they carry two built-in levels (a
// message priority of 5 or more is high, anything else normal). Asking for
// both throws InvalidQueueTypeError rather than being resolved silently either
// way: dropping the priority changes ordering the service asked for, and
// sending it fails the declare.
void assertQueueTypeAllowsMaxPriority(std::optional<QueueType> queueType, std::optional<int> maxPriority);

}  // namespace protobus
