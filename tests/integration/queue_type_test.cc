// queueType against a real broker, in a vhost of the test's own whose default
// queue type is classic (the RabbitMQ default).
//
// The regression this pins: queues created quorum, services declaring without
// x-queue-type, and RabbitMQ refusing every restart with 406 "inequivalent arg
// 'x-queue-type'". With queueType quorum the same restart redeclares cleanly,
// and RPC, retry and events keep working on quorum queues.
#include <gtest/gtest.h>

#include "broker.h"
#include "helpers.h"

namespace {

using pbtesting::CalcService;
using pbtesting::eventually;
using protobus::QueueType;

const std::vector<std::string> kDurable = {
    "pbtest.Calc",        "pbtest.Calc.Retry",        "pbtest.Calc.DLQ",
    "pbtest.Calc.Events", "pbtest.Calc.Events.Retry", "pbtest.Calc.Events.DLQ",
};

// add() fails `failuresLeft` times first; events fail `eventFailuresLeft`
// times, then are recorded.
class FlakyCalc : public CalcService {
 public:
  using CalcService::CalcService;
  std::atomic<int> failuresLeft{0};
  std::atomic<int> addAttempts{0};
  std::atomic<int> eventFailuresLeft{0};
  std::mutex eventsMutex;
  std::vector<std::string> events;

  pbtest::AddResponse add(const pbtest::AddRequest& r, protobus::CallContext& ctx) override {
    ++addAttempts;
    int left = failuresLeft.load();
    while (left > 0 && !failuresLeft.compare_exchange_weak(left, left - 1)) {
    }
    if (left > 0) throw std::runtime_error("transient");
    return CalcService::add(r, ctx);
  }
};

class QueueTypeRabbitTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto* broker = integration::Broker::require();
    if (broker == nullptr) GTEST_SKIP() << "PROTOBUS_TEST_AMQP_URL and PROTOBUS_TEST_MGMT_URL are not both set";
    env.set("RPC_CALL_TIMEOUT_MS", "20000");
    env.set("PROTOBUS_QUEUE_TYPE", "");
    if (!std::getenv("PROTOBUS_TEST_LOG")) protobus::setLogLevel(protobus::LogLevel::Silent);
    vhost = broker->newVHost();
  }

  void TearDown() override {
    stop();
    vhost.reset();
    protobus::setLogLevel(protobus::LogLevel::Info);
  }

  // A context and a service with every durable queue protobus can declare.
  // Throws what init() throws.
  std::shared_ptr<FlakyCalc> start(std::optional<QueueType> queueType) {
    ctx = std::make_unique<protobus::Context>();
    protobus::ContextOptions co;
    co.reconnection.maxRetries = 0;
    ctx->init(vhost->url(), {}, co);
    protobus::MessageServiceOptions o;
    o.queueType = queueType;
    o.retry.maxRetries = 3;
    o.retry.retryDelayMs = 200;
    o.eventRetry.maxRetries = 2;
    o.eventRetry.retryDelayMs = 200;
    auto svc = std::make_shared<FlakyCalc>(*ctx, o);
    svc->init();
    std::weak_ptr<FlakyCalc> weak = svc;
    svc->subscribeEvent<pbtest::Ping>([weak](const pbtest::Ping& p, const std::string&, const std::string&) {
      auto self = weak.lock();
      if (!self) return;
      int left = self->eventFailuresLeft.load();
      while (left > 0 && !self->eventFailuresLeft.compare_exchange_weak(left, left - 1)) {
      }
      if (left > 0) throw std::runtime_error("event transient");
      std::lock_guard<std::mutex> lock(self->eventsMutex);
      self->events.push_back(p.id());
    });
    service = svc;
    return svc;
  }

  void stop() {
    if (service) service->close();
    service.reset();
    ctx.reset();
  }

  pbtesting::ScopedEnv env;
  std::unique_ptr<integration::VHost> vhost;
  std::unique_ptr<protobus::Context> ctx;
  std::shared_ptr<FlakyCalc> service;
};

TEST_F(QueueTypeRabbitTest, QuorumEveryDurableQueueIsQuorumAndRpcRetryAndEventsWork) {
  auto svc = start(QueueType::Quorum);
  for (const auto& q : kDurable) EXPECT_EQ(vhost->queueType(q), "quorum") << q;
  EXPECT_EQ(vhost->queueArgumentKeys("pbtest.Calc.Retry"),
            (std::vector<std::string>{"x-dead-letter-exchange", "x-message-ttl", "x-queue-type"}));

  {
    pbtest::CalcProxy calc(*ctx);
    calc.init();
    pbtest::AddRequest r;
    r.set_a(40);
    r.set_b(2);
    EXPECT_EQ(calc.add(r).result(), 42);

    // Two failures climb the .Retry ladder (TTL + dead-letter on a quorum
    // queue) and succeed.
    svc->addAttempts = 0;
    svc->failuresLeft = 2;
    EXPECT_EQ(calc.add(r).result(), 42);
    EXPECT_EQ(svc->failuresLeft.load(), 0);
    EXPECT_EQ(svc->addAttempts.load(), 3);
  }

  // One event failure climbs the event ladder, then the event lands.
  svc->eventFailuresLeft = 1;
  pbtest::Ping p;
  p.set_id("hello");
  ctx->publishEvent(p);
  ASSERT_TRUE(eventually(
      [&] {
        std::lock_guard<std::mutex> lock(svc->eventsMutex);
        return std::find(svc->events.begin(), svc->events.end(), "hello") != svc->events.end();
      },
      std::chrono::seconds(15)));
  EXPECT_EQ(svc->eventFailuresLeft.load(), 0);

  // A restart redeclares every queue without a 406.
  stop();
  start(QueueType::Quorum);
  EXPECT_EQ(vhost->queueType("pbtest.Calc"), "quorum");
}

TEST_F(QueueTypeRabbitTest, WithoutQueueTypeAQuorumQueueRefusesTheRestartAndQuorumFixesIt) {
  start(QueueType::Quorum);
  stop();
  // The vhost default is classic: a declare without x-queue-type is refused.
  try {
    start(std::nullopt);
    FAIL() << "expected the 406 to reproduce";
  } catch (const std::exception& e) {
    EXPECT_NE(std::string(e.what()).find("inequivalent arg 'x-queue-type'"), std::string::npos) << e.what();
  }
  stop();
  EXPECT_NO_THROW(start(QueueType::Quorum));
}

TEST_F(QueueTypeRabbitTest, UnsetTheQueuesAreClassicWithThePreviousArguments) {
  start(std::nullopt);
  EXPECT_EQ(vhost->queueType("pbtest.Calc"), "classic");
  // RabbitMQ 4.x records the vhost default it applied as x-queue-type on the
  // queue; everything else must be what 2.0.0 sent (nothing). What the client
  // SENDS is pinned byte for byte in tests/unit/queue_type_test.cc.
  for (const auto* q : {"pbtest.Calc", "pbtest.Calc.DLQ", "pbtest.Calc.Events", "pbtest.Calc.Events.DLQ"}) {
    for (const auto& k : vhost->queueArgumentKeys(q)) EXPECT_EQ(k, "x-queue-type") << q;
  }
}

}  // namespace
