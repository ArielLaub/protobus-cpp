#include "protobus/queue_type.h"

#include <algorithm>
#include <cctype>

#include "protobus/errors.h"

namespace protobus {

namespace {

QueueType parse(const std::string& value, const char* label) {
  if (value == "quorum") return QueueType::Quorum;
  if (value == "classic") return QueueType::Classic;
  throw InvalidQueueTypeError(std::string(label) + " must be one of 'quorum', 'classic' or unset, got \"" + value +
                              "\"");
}

}  // namespace

const char* toString(QueueType type) {
  switch (type) {
    case QueueType::Quorum:
      return "quorum";
    case QueueType::Classic:
      return "classic";
  }
  return "classic";
}

QueueType parseQueueType(const std::string& value) { return parse(value, "queueType"); }

std::optional<QueueType> parseQueueTypeEnv(const char* raw) {
  if (!raw) return std::nullopt;
  std::string v(raw);
  const auto notSpace = [](unsigned char c) { return !std::isspace(c); };
  v.erase(v.begin(), std::find_if(v.begin(), v.end(), notSpace));
  v.erase(std::find_if(v.rbegin(), v.rend(), notSpace).base(), v.end());
  std::transform(v.begin(), v.end(), v.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  if (v.empty() || v == "off") return std::nullopt;
  return parse(v, "PROTOBUS_QUEUE_TYPE");
}

void assertQueueTypeAllowsMaxPriority(std::optional<QueueType> queueType, std::optional<int> maxPriority) {
  if (queueType == QueueType::Quorum && maxPriority) {
    throw InvalidQueueTypeError(
        "queueType 'quorum' cannot be combined with maxPriority (" + std::to_string(*maxPriority) +
        "): a quorum queue does not accept x-max-priority. Quorum queues have two built-in priority levels "
        "(message priority >= 5 is high). Drop maxPriority, or use queueType 'classic'.");
  }
}

}  // namespace protobus
