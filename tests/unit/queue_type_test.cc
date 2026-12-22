// queueType decides the x-queue-type argument of every DURABLE NAMED queue a
// service declares: the request queue, <Svc>.Events, and the retry ladder of
// each (.Retry, .DLQ).
//
// The guarantees under test:
//  - unset, every declaration is byte-identical to 2.0.0 (no x-queue-type key
//    at all), so an upgrade alone never meets a 406 on an existing queue;
//  - set, EVERY durable named queue carries it: a service whose main queue is
//    quorum but whose .Retry is still declared without a type restarts into
//    exactly the 406 this option exists to prevent;
//  - anonymous queues never carry it: they are exclusive, and a quorum queue
//    cannot be exclusive.
#include <gtest/gtest.h>

#include "helpers.h"

namespace {

using pbtesting::CalcService;
using pbtesting::eventually;
using pbtesting::MemoryBus;
using protobus::QueueType;

const std::vector<std::string> kDurable = {
    "pbtest.Calc",        "pbtest.Calc.Retry",        "pbtest.Calc.DLQ",
    "pbtest.Calc.Events", "pbtest.Calc.Events.Retry", "pbtest.Calc.Events.DLQ",
};

class QueueTypeTest : public MemoryBus {
 protected:
  void SetUp() override {
    MemoryBus::SetUp();
    env.set("PROTOBUS_QUEUE_TYPE", "");
  }

  // Every durable queue protobus can declare: request and event retry on.
  static protobus::MessageServiceOptions everyQueue(std::optional<QueueType> queueType = std::nullopt) {
    protobus::MessageServiceOptions o;
    o.queueType = queueType;
    o.retry.retryDelayMs = 20;
    o.eventRetry.maxRetries = 2;
    o.eventRetry.retryDelayMs = 20;
    return o;
  }

  // Subscribing an event declares the event queue's ladder; serve() alone
  // declares the request queue and its ladder.
  std::shared_ptr<CalcService> serveEveryQueue(std::optional<QueueType> queueType = std::nullopt) {
    auto svc = serve(everyQueue(queueType));
    svc->subscribeEvent<pbtest::Ping>([](const pbtest::Ping&, const std::string&, const std::string&) {});
    return svc;
  }

  std::optional<std::string> typeArg(const std::string& queue) {
    auto args = broker->queueArguments(queue);
    EXPECT_TRUE(args) << queue << " was never declared";
    if (!args) return std::nullopt;
    auto it = args->find("x-queue-type");
    if (it == args->end()) return std::nullopt;
    return it->second.asString();
  }

  static std::vector<std::string> keys(const protobus::amqp::FieldTable& t) {
    std::vector<std::string> out;
    for (const auto& [k, v] : t) out.push_back(k);
    std::sort(out.begin(), out.end());
    return out;
  }

  // A declare on a channel of its own: a refused one closes its channel.
  void declare(const std::string& name, bool durable, bool exclusive, protobus::amqp::FieldTable args) {
    auto ch = ctx->connection().openChannel();
    protobus::QueueOptions q;
    q.durable = durable;
    q.exclusive = exclusive;
    q.autoDelete = exclusive;
    q.arguments = std::move(args);
    ctx->connection().declareQueue(ch, name, q);
    ctx->connection().closeChannel(ch);
  }

  static protobus::amqp::FieldTable typed(const std::string& t) {
    protobus::amqp::FieldTable args;
    args["x-queue-type"] = protobus::amqp::FieldValue::fromString(t);
    return args;
  }
};

TEST_F(QueueTypeTest, UnsetEveryDeclarationIsUnchanged) {
  serveEveryQueue();
  for (const auto* q : {"pbtest.Calc", "pbtest.Calc.DLQ", "pbtest.Calc.Events", "pbtest.Calc.Events.DLQ"}) {
    ASSERT_TRUE(broker->queueArguments(q)) << q;
    EXPECT_TRUE(broker->queueArguments(q)->empty()) << q;
  }
  auto retry = broker->queueArguments("pbtest.Calc.Retry");
  ASSERT_TRUE(retry);
  EXPECT_EQ(keys(*retry), (std::vector<std::string>{"x-dead-letter-exchange", "x-message-ttl"}));
  EXPECT_EQ(retry->at("x-message-ttl").asInt(), 20);
  EXPECT_EQ(retry->at("x-dead-letter-exchange").asString(), "proto.bus");
  auto eventsRetry = broker->queueArguments("pbtest.Calc.Events.Retry");
  ASSERT_TRUE(eventsRetry);
  EXPECT_EQ(keys(*eventsRetry), (std::vector<std::string>{"x-dead-letter-exchange", "x-message-ttl"}));
}

TEST_F(QueueTypeTest, AnEmptyOrOffEnvironmentIsUnset) {
  for (const char* raw : {"", "  ", "off", "OFF"}) {
    env.set("PROTOBUS_QUEUE_TYPE", raw);
    broker = protobus::testing::MemoryBroker::create();
    services.clear();
    ctx = newContext();
    serveEveryQueue();
    for (const auto& q : kDurable) EXPECT_EQ(typeArg(q), std::nullopt) << "'" << raw << "' " << q;
  }
}

TEST_F(QueueTypeTest, SetEveryDurableNamedQueueCarriesTheType) {
  for (auto [type, name] : {std::pair{QueueType::Quorum, "quorum"}, std::pair{QueueType::Classic, "classic"}}) {
    broker = protobus::testing::MemoryBroker::create();
    services.clear();
    ctx = newContext();
    serveEveryQueue(type);
    for (const auto& q : kDurable) EXPECT_EQ(typeArg(q), std::optional<std::string>(name)) << q;
    pbtest::AddRequest r;
    r.set_a(2);
    r.set_b(3);
    EXPECT_EQ(proxy().add(r).result(), 5);
  }
}

TEST_F(QueueTypeTest, TheOtherArgumentsOfEachQueueAreKept) {
  protobus::MessageServiceOptions o;
  o.queueType = QueueType::Quorum;
  o.retry.messageTtlMs = 60000;
  serve(o);
  auto main = broker->queueArguments("pbtest.Calc");
  ASSERT_TRUE(main);
  EXPECT_EQ(keys(*main), (std::vector<std::string>{"x-message-ttl", "x-queue-type"}));
  EXPECT_EQ(main->at("x-message-ttl").asInt(), 60000);
  EXPECT_EQ(main->at("x-queue-type").asString(), "quorum");
  auto retry = broker->queueArguments("pbtest.Calc.Retry");
  ASSERT_TRUE(retry);
  EXPECT_EQ(keys(*retry), (std::vector<std::string>{"x-dead-letter-exchange", "x-message-ttl", "x-queue-type"}));
  EXPECT_EQ(retry->at("x-message-ttl").asInt(), 5000);
}

TEST_F(QueueTypeTest, TheEnvironmentSetsTheProcessWideDefault) {
  for (auto [raw, name] : {std::pair{"QUORUM", "quorum"}, std::pair{" classic ", "classic"}}) {
    env.set("PROTOBUS_QUEUE_TYPE", raw);
    broker = protobus::testing::MemoryBroker::create();
    services.clear();
    ctx = newContext();
    serveEveryQueue();
    for (const auto& q : kDurable) EXPECT_EQ(typeArg(q), std::optional<std::string>(name)) << q;
  }
}

TEST_F(QueueTypeTest, TheServiceOptionWinsOverTheEnvironment) {
  env.set("PROTOBUS_QUEUE_TYPE", "quorum");
  serveEveryQueue(QueueType::Classic);
  for (const auto& q : kDurable) EXPECT_EQ(typeArg(q), std::optional<std::string>("classic")) << q;
}

TEST_F(QueueTypeTest, AReconnectionRedeclaresEveryQueueWithTheType) {
  serveEveryQueue(QueueType::Quorum);
  // Gone while the service is away: the restoration declares them afresh, so
  // what they carry now is what the redeclare sent.
  {
    auto ch = ctx->connection().openChannel();
    for (const auto& q : kDurable) ctx->connection().deleteQueue(ch, q);
    ctx->connection().closeChannel(ch);
  }
  broker->killConnections();
  ASSERT_TRUE(eventually([&] {
    for (const auto& q : kDurable) {
      if (!broker->queueExists(q)) return false;
    }
    return ctx->connection().isReady();
  })) << "never restored";
  for (const auto& q : kDurable) EXPECT_EQ(typeArg(q), std::optional<std::string>("quorum")) << q;
  pbtest::AddRequest r;
  r.set_a(1);
  r.set_b(1);
  EXPECT_EQ(proxy().add(r).result(), 2);
}

TEST_F(QueueTypeTest, AnAnonymousQueueNeverCarriesTheType) {
  for (auto type : {QueueType::Quorum, QueueType::Classic}) {
    broker = protobus::testing::MemoryBroker::create();
    services.clear();
    ctx = newContext();
    serveEveryQueue(type);
    proxy();  // the reply queue
    auto events = std::make_shared<protobus::EventListener>(ctx->connectionPtr(), ctx->factoryPtr(),
                                                            protobus::EventRetryOptions{}, type);
    events->init(nullptr);  // no queue name: anonymous
    std::vector<std::string> anonymous;
    for (const auto& q : broker->queueNames()) {
      if (q.rfind("amq.gen-", 0) == 0) anonymous.push_back(q);
    }
    EXPECT_GE(anonymous.size(), 3u);
    for (const auto& q : anonymous) EXPECT_EQ(typeArg(q), std::nullopt) << q;
    events->close();
  }
}

TEST_F(QueueTypeTest, QuorumWithAMaxPriorityIsRefusedBeforeAnyBrokerIo) {
  protobus::MessageServiceOptions o;
  o.queueType = QueueType::Quorum;
  o.maxPriority = 2;
  try {
    CalcService svc(*ctx, o);
    FAIL() << "expected InvalidQueueTypeError";
  } catch (const protobus::InvalidQueueTypeError& e) {
    EXPECT_EQ(e.name(), "InvalidQueueTypeError");
    const std::string m = e.what();
    EXPECT_NE(m.find("quorum"), std::string::npos) << m;
    EXPECT_NE(m.find("maxPriority"), std::string::npos) << m;
  }
  EXPECT_FALSE(broker->queueExists("pbtest.Calc"));

  // From the environment too.
  env.set("PROTOBUS_QUEUE_TYPE", "quorum");
  protobus::MessageServiceOptions fromEnv;
  fromEnv.maxPriority = 2;
  EXPECT_THROW(CalcService(*ctx, fromEnv), protobus::InvalidQueueTypeError);
  env.set("PROTOBUS_QUEUE_TYPE", "");

  // Classic keeps its priority.
  protobus::MessageServiceOptions classic;
  classic.queueType = QueueType::Classic;
  classic.maxPriority = 2;
  serve(classic);
  auto main = broker->queueArguments("pbtest.Calc");
  ASSERT_TRUE(main);
  EXPECT_EQ(main->at("x-max-priority").asInt(), 2);
  EXPECT_EQ(main->at("x-queue-type").asString(), "classic");

  // A listener built directly checks the same.
  EXPECT_THROW(protobus::MessageListener(ctx->connectionPtr(), true, 1, {}, std::nullopt, 2, QueueType::Quorum),
               protobus::InvalidQueueTypeError);
}

TEST_F(QueueTypeTest, AnUnknownQueueTypeIsRefused) {
  env.set("PROTOBUS_QUEUE_TYPE", "quorom");
  try {
    CalcService svc(*ctx, {});
    FAIL() << "expected InvalidQueueTypeError";
  } catch (const protobus::InvalidQueueTypeError& e) {
    EXPECT_NE(std::string(e.what()).find("PROTOBUS_QUEUE_TYPE"), std::string::npos) << e.what();
  }
  EXPECT_FALSE(broker->queueExists("pbtest.Calc"));
  EXPECT_THROW(protobus::Config::queueType(), protobus::InvalidQueueTypeError);

  // A configured string goes through the same check, exactly.
  EXPECT_EQ(protobus::parseQueueType("quorum"), QueueType::Quorum);
  EXPECT_EQ(protobus::parseQueueType("classic"), QueueType::Classic);
  EXPECT_STREQ(protobus::toString(QueueType::Quorum), "quorum");
  for (const char* bad : {"stream", "Quorum", " quorum", ""}) {
    EXPECT_THROW(protobus::parseQueueType(bad), protobus::InvalidQueueTypeError) << "'" << bad << "'";
  }
  // An InvalidQueueTypeError is a protobus::Error.
  EXPECT_THROW(protobus::parseQueueType("stream"), protobus::Error);
}

// The in-memory broker compares x-queue-type as RabbitMQ does: a declare
// without it means the vhost's default type.
TEST_F(QueueTypeTest, TheMemoryBrokerModelsTheQueueTypeEquivalenceCheck) {
  const protobus::amqp::FieldTable none;
  auto refused = [&](const std::string& name, bool durable, bool exclusive, protobus::amqp::FieldTable args,
                     const std::string& expect) {
    try {
      declare(name, durable, exclusive, std::move(args));
      ADD_FAILURE() << name << ": expected a 406";
    } catch (const protobus::amqp::AmqpError& e) {
      EXPECT_TRUE(e.preconditionFailed()) << e.what();
      EXPECT_NE(std::string(e.what()).find(expect), std::string::npos) << e.what();
    }
  };

  // Created quorum; a type-less redeclare is compared with the default (classic).
  declare("q.quorum", true, false, typed("quorum"));
  refused("q.quorum", true, false, none, "inequivalent arg 'x-queue-type'");
  refused("q.quorum", true, false, typed("classic"), "inequivalent arg 'x-queue-type'");
  declare("q.quorum", true, false, typed("quorum"));
  EXPECT_EQ(broker->queueType("q.quorum"), std::optional<std::string>("quorum"));

  // Created type-less: classic, and naming classic is equivalent.
  declare("q.plain", true, false, none);
  declare("q.plain", true, false, typed("classic"));
  declare("q.plain", true, false, none);
  EXPECT_EQ(broker->queueType("q.plain"), std::optional<std::string>("classic"));

  // A quorum queue has no x-max-priority, and is never exclusive or transient.
  auto prioritised = typed("quorum");
  prioritised["x-max-priority"] = protobus::amqp::FieldValue::fromInt(2);
  refused("q.prio", true, false, prioritised, "x-max-priority");
  EXPECT_FALSE(broker->queueExists("q.prio"));
  refused("", false, true, typed("quorum"), "exclusive");
  refused("q.transient", false, false, typed("quorum"), "non-durable");

  // A vhost whose default is quorum: a type-less declare means quorum, but an
  // exclusive one stays classic, as on RabbitMQ.
  broker = protobus::testing::MemoryBroker::create();
  broker->setDefaultQueueType("quorum");
  ctx = newContext();
  declare("q.default", true, false, typed("quorum"));
  declare("q.default", true, false, none);
  EXPECT_EQ(broker->queueType("q.default"), std::optional<std::string>("quorum"));
}

}  // namespace
