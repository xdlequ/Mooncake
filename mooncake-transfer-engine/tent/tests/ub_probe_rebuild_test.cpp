// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// P4 tests: provider-side lane retire/rebuild, interface-7 event emission,
// quiesced completion dispatch and retired-page quarantine.

#include <gtest/gtest.h>
#include <future>
#include <atomic>

#include <memory>
#include <vector>

#include "tent/transport/ub/probe_provider_standalone.h"
#include "ub_fake_urma.h"

namespace mooncake {
namespace tent {
namespace ub {
namespace {

using namespace fake;

class StaticDirectory final : public ProbePeerDirectory {
   public:
    explicit StaticDirectory(std::vector<ProbeEdgeSupply> edges)
        : edges_(std::move(edges)) {}

    Status snapshotEdges(std::vector<ProbeEdgeSupply>& edges) override {
        edges = edges_;
        return Status::OK();
    }

   private:
    std::vector<ProbeEdgeSupply> edges_;
};

class RecordingAvailabilitySink final : public ProbeAvailabilitySink {
   public:
    Status onPoolAvailabilityChange(const ProbeEvent& event) override {
        events.push_back(event);
        if (reject_handle_replaced_ &&
            event.kind == ProbeEventKind::kProbeHandleReplaced) {
            return Status::InternalError("injected sink rejection");
        }
        return Status::OK();
    }

    std::vector<ProbeEvent> events;
    bool reject_handle_replaced_{false};
};

ProbeEdgeSupply makeEdge(Topology::NicID local_nic, SegmentID peer_id,
                         Topology::NicID remote_nic) {
    ProbeEdgeSupply edge;
    edge.version =
        PathVersion{ProbePathKey{local_nic, peer_id, remote_nic}, 1, 1};
    edge.peer = ProbePeerKey{peer_id, "peer"};
    edge.area_segment = std::make_shared<FakeRemoteSegment>(
        0xA00000, 4096, makeDescriptor(0xA00000, 4096));
    edge.area_address = 0xA00000;
    edge.area_length = 1;
    edge.area_epoch = 1;
    edge.remote_jetty = RemoteJettyInfo{"eid", 401, 501, 0xACFE};
    edge.node_gate_ok = true;
    edge.port_gate_ok = true;
    edge.profile_gate_ok = true;
    return edge;
}

ProbeParams makeProbeParams() {
    ProbeParams params;
    params.enabled = true;
    params.jfc_depth = 64;
    return params;
}

struct Fixture {
    std::shared_ptr<FakeUrmaAdapter> adapter =
        std::make_shared<FakeUrmaAdapter>(fakeDevice());
    ContextPtr context;
    StaticDirectory directory;

    Fixture() : directory({makeEdge(0, 42, 0)}) {}

    bool initialize() {
        if (!adapter->initialize().ok()) return false;
        return adapter->openContext(fakeDevice(), context).ok();
    }
};

TEST(UbProbeRebuildTest,
     RetiredLimitBackpressuresAndResumesAfterReferenceRelease) {
    Fixture fixture;
    ASSERT_TRUE(fixture.initialize());
    auto params = makeProbeParams();
    params.peer_budget = 8;
    params.max_retired_generations_per_port = 1;
    StandaloneProbeResourceProvider provider(
        fixture.adapter, params,
        {ProbeLocalPortConfig{0, fixture.context, nullptr, 1}},
        &fixture.directory);
    ProbeGraph graph;
    ASSERT_TRUE(provider.snapshot(graph).ok());
    RecordingAvailabilitySink sink;
    provider.setAvailabilitySink(&sink);
    provider.setCompletionSink([](const Completion&) { return Status::OK(); });
    auto view = provider.portViews()[0];
    provider.retireProbeLane(LaneKey{0, view.native_jetty_id, 1},
                             view.generation, 1, graph.edges[0].version,
                             Status::InternalError("retain old reference"));
    ASSERT_TRUE(provider.waitForRebuilds(2000));
    ASSERT_EQ(provider.retiredPageCount(), 1U);
    view = provider.portViews()[0];
    const auto generation = view.generation;
    provider.retireProbeLane(LaneKey{0, view.native_jetty_id, 1}, generation, 2,
                             graph.edges[0].version,
                             Status::InternalError("capacity wait"));
    EXPECT_FALSE(provider.waitForRebuilds(120));
    EXPECT_EQ(provider.portViews()[0].generation, generation);
    EXPECT_EQ(fixture.adapter->liveJettyCount(), 2U);
    graph.ports[0].probe_jetty.reset();
    ASSERT_TRUE(provider.waitForRebuilds(2000));
    EXPECT_EQ(provider.portViews()[0].generation, generation + 1);
    // The recording sink also pins the generation it accepted.
    sink.events[0].port->probe_jetty.reset();
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (provider.retiredPageCount() &&
           std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(provider.retiredPageCount(), 0U);
    EXPECT_EQ(fixture.adapter->liveJettyCount(), 1U);
    ASSERT_TRUE(provider.shutdown().ok());
}

TEST(UbProbeRebuildTest, UnknownDeleteIsNeverAutomaticallyRetried) {
    Fixture fixture;
    ASSERT_TRUE(fixture.initialize());
    StandaloneProbeResourceProvider provider(
        fixture.adapter, makeProbeParams(),
        {ProbeLocalPortConfig{0, fixture.context, nullptr, 1}},
        &fixture.directory);
    ProbeGraph graph;
    ASSERT_TRUE(provider.snapshot(graph).ok());
    auto view = provider.portViews()[0];
    graph.ports[0].probe_jetty.reset();
    RecordingAvailabilitySink sink;
    provider.setAvailabilitySink(&sink);
    provider.setCompletionSink([](const Completion&) { return Status::OK(); });
    fixture.adapter->queueDeleteOutcome(DeleteOutcome::Kind::kUnknown);
    provider.retireProbeLane(LaneKey{0, view.native_jetty_id, 1},
                             view.generation, 1, graph.edges[0].version,
                             Status::InternalError("unknown delete"));
    ASSERT_TRUE(provider.waitForRebuilds(2000));
    fixture.adapter->queueDeleteOutcome(DeleteOutcome::Kind::kConsumed);
    std::this_thread::sleep_for(std::chrono::milliseconds(160));
    EXPECT_EQ(provider.retiredPageCount(), 1U);
    EXPECT_EQ(fixture.adapter->liveJettyCount(), 2U);
    // Explicit close also refuses to infer validity/destruction from Unknown.
    EXPECT_FALSE(provider.shutdown().ok());
    EXPECT_EQ(provider.retiredPageCount(), 1U);
}

TEST(UbProbeRebuildTest,
     SnapshotDuringBlockedQuiesceIsVersionedAndNonblocking) {
    Fixture fixture;
    ASSERT_TRUE(fixture.initialize());
    StandaloneProbeResourceProvider provider(
        fixture.adapter, makeProbeParams(),
        {ProbeLocalPortConfig{0, fixture.context, nullptr, 1}},
        &fixture.directory);
    ProbeGraph graph;
    ASSERT_TRUE(provider.snapshot(graph).ok());
    const auto before = provider.publication();
    const auto view = provider.portViews()[0];
    graph.ports[0].probe_jetty.reset();
    RecordingAvailabilitySink sink;
    provider.setAvailabilitySink(&sink);
    provider.setCompletionSink([](const Completion&) { return Status::OK(); });
    std::promise<void> entered, release;
    auto released = release.get_future().share();
    auto started = entered.get_future();
    std::atomic<bool> once{false};
    fixture.adapter->setQuiesceGate([&] {
        if (!once.exchange(true)) {
            entered.set_value();
            released.wait();
        }
    });
    provider.retireProbeLane(LaneKey{0, view.native_jetty_id, 1},
                             view.generation, 7, graph.edges[0].version,
                             Status::InternalError("test"));
    const bool running =
        started.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
    EXPECT_TRUE(running);
    const auto start = std::chrono::steady_clock::now();
    const auto during = provider.publication();
    const auto views = provider.portViews();
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::milliseconds(100));
    EXPECT_GT(during.publication_epoch, before.publication_epoch);
    EXPECT_FALSE(during.ports.empty());
    if (!during.ports.empty()) {
        EXPECT_FALSE(during.ports[0].port_gate_ok);
    }
    EXPECT_FALSE(views.empty());
    release.set_value();
    fixture.adapter->setQuiesceGate({});
    ASSERT_TRUE(provider.waitForRebuilds(2000));
    EXPECT_GT(provider.publication().publication_epoch,
              during.publication_epoch);
    EXPECT_TRUE(provider.publication().ports[0].port_gate_ok);
    ASSERT_TRUE(provider.shutdown().ok());
}

TEST(UbProbeRebuildTest, RebuildsLaneAndEmitsHandleReplaced) {
    Fixture fixture;
    ASSERT_TRUE(fixture.initialize());
    StandaloneProbeResourceProvider provider(
        fixture.adapter, makeProbeParams(),
        {ProbeLocalPortConfig{0, fixture.context, nullptr, 1}},
        &fixture.directory);

    ProbeGraph graph;
    ASSERT_TRUE(provider.snapshot(graph).ok());
    ASSERT_EQ(provider.portViews().size(), 1U);
    const uint32_t old_jetty_id = provider.portViews()[0].native_jetty_id;
    const uint64_t old_generation = provider.portViews()[0].generation;

    RecordingAvailabilitySink sink;
    provider.setAvailabilitySink(&sink);
    std::vector<Completion> completions;
    provider.setCompletionSink([&](const Completion& completion) {
        completions.push_back(completion);
        return Status::OK();
    });

    const uint64_t token = makeProbeToken(3);
    fixture.adapter->pushPendingCompletion(graph.ports[0].probe_jetty, token);
    graph.ports[0].probe_jetty.reset();
    provider.retireProbeLane(LaneKey{0, old_jetty_id, 1}, old_generation, 7,
                             graph.edges[0].version,
                             Status::InternalError("injected lane error"));
    ASSERT_TRUE(provider.waitForRebuilds(2000));

    ASSERT_EQ(provider.portViews().size(), 1U);
    EXPECT_EQ(provider.portViews()[0].generation, old_generation + 1);
    EXPECT_NE(provider.portViews()[0].native_jetty_id, old_jetty_id);
    EXPECT_EQ(fixture.adapter->liveJettyCount(), 1U);
    EXPECT_EQ(fixture.adapter->liveJfcCount(), 1U);
    // Current source+area pages only. The old Jetty was proven destroyed
    // (reset -> delete succeeded), so its retired source page was released
    // right away instead of parking until shutdown (M7). The area page and
    // probe Jetty identity stay stable across the rebuild.
    EXPECT_EQ(fixture.adapter->liveLocalSegmentCount(), 2U);
    EXPECT_EQ(provider.retiredPageCount(), 0U);
    EXPECT_EQ(provider.localAreaViews()[0].epoch, old_generation);

    ASSERT_EQ(completions.size(), 1U);
    EXPECT_EQ(completions[0].token, token);
    ASSERT_EQ(sink.events.size(), 1U);
    const auto& event = sink.events[0];
    EXPECT_EQ(event.kind, ProbeEventKind::kProbeHandleReplaced);
    EXPECT_EQ(event.local_nic, 0);
    EXPECT_EQ(event.graph_epoch, 1U);
    EXPECT_EQ(event.event_seq, 1U);
    ASSERT_TRUE(event.port.has_value());
    EXPECT_EQ(event.port->jetty_generation, old_generation + 1);
    EXPECT_EQ(event.port->probe_jetty->id(),
              provider.portViews()[0].native_jetty_id);
    EXPECT_EQ(event.port->source_generation, old_generation + 1);

    // A repeated report for the old generation is stale and must not rebuild
    // again.
    provider.retireProbeLane(LaneKey{0, old_jetty_id, 1}, old_generation, 7,
                             graph.edges[0].version,
                             Status::InternalError("duplicate"));
    ASSERT_TRUE(provider.waitForRebuilds(2000));
    EXPECT_EQ(sink.events.size(), 1U);
    EXPECT_EQ(provider.portViews()[0].generation, old_generation + 1);

    // A handoff record for the old generation is quarantined; it does not
    // resurrect a page that was already released with its proven-destroyed
    // Jetty.
    ProbeHandoff handoff;
    handoff.token = token;
    handoff.lane = LaneKey{0, old_jetty_id, 1};
    handoff.key.version = graph.edges[0].version;
    handoff.orphan_reason = OrphanReason::kTimeout;
    handoff.source = graph.ports[0].source_segment;
    handoff.area = graph.edges[0].area_segment;
    provider.handoffUnproven(handoff);
    EXPECT_EQ(provider.quarantineCount(), 1U);
    EXPECT_EQ(provider.retiredPageCount(), 0U);
    EXPECT_EQ(fixture.adapter->liveLocalSegmentCount(), 2U);

    ASSERT_TRUE(provider.shutdown().ok());
    EXPECT_EQ(provider.quarantineCount(), 0U);
    EXPECT_EQ(provider.retiredPageCount(), 0U);
    EXPECT_EQ(fixture.adapter->liveJfcCount(), 0U);
    EXPECT_EQ(fixture.adapter->liveJettyCount(), 0U);
    EXPECT_EQ(fixture.adapter->liveLocalSegmentCount(), 0U);
    EXPECT_TRUE(fixture.adapter->closeContext(fixture.context).ok());
    EXPECT_TRUE(fixture.adapter->shutdown().ok());
}

TEST(UbProbeRebuildTest, RetriesAfterQuiesceFailure) {
    Fixture fixture;
    ASSERT_TRUE(fixture.initialize());
    StandaloneProbeResourceProvider provider(
        fixture.adapter, makeProbeParams(),
        {ProbeLocalPortConfig{0, fixture.context, nullptr, 1}},
        &fixture.directory);
    ProbeGraph graph;
    ASSERT_TRUE(provider.snapshot(graph).ok());
    const uint32_t old_jetty_id = provider.portViews()[0].native_jetty_id;
    const uint64_t old_generation = provider.portViews()[0].generation;

    RecordingAvailabilitySink sink;
    provider.setAvailabilitySink(&sink);
    provider.setCompletionSink([](const Completion&) { return Status::OK(); });

    graph.ports[0].probe_jetty.reset();
    fixture.adapter->failNextQuiesce();
    provider.retireProbeLane(LaneKey{0, old_jetty_id, 1}, old_generation, 7,
                             graph.edges[0].version,
                             Status::InternalError("first attempt"));
    ASSERT_TRUE(provider.waitForRebuilds(2000));
    EXPECT_EQ(provider.portViews()[0].generation, old_generation);
    EXPECT_TRUE(sink.events.empty());
    EXPECT_EQ(fixture.adapter->liveJettyCount(), 1U);
    EXPECT_EQ(provider.retiredPageCount(), 0U);

    provider.retireProbeLane(LaneKey{0, old_jetty_id, 1}, old_generation, 7,
                             graph.edges[0].version,
                             Status::InternalError("retry"));
    ASSERT_TRUE(provider.waitForRebuilds(2000));
    EXPECT_EQ(provider.portViews()[0].generation, old_generation + 1);
    ASSERT_EQ(sink.events.size(), 1U);
    EXPECT_EQ(fixture.adapter->liveJettyCount(), 1U);
    // The old Jetty was proven destroyed on the retry, so its page is gone.
    EXPECT_EQ(provider.retiredPageCount(), 0U);

    ASSERT_TRUE(provider.shutdown().ok());
    EXPECT_TRUE(fixture.adapter->closeContext(fixture.context).ok());
    EXPECT_TRUE(fixture.adapter->shutdown().ok());
}

TEST(UbProbeRebuildTest, RefusesRebuildWithoutSinks) {
    Fixture fixture;
    ASSERT_TRUE(fixture.initialize());
    StandaloneProbeResourceProvider provider(
        fixture.adapter, makeProbeParams(),
        {ProbeLocalPortConfig{0, fixture.context, nullptr, 1}},
        &fixture.directory);
    ProbeGraph graph;
    ASSERT_TRUE(provider.snapshot(graph).ok());
    const uint32_t old_jetty_id = provider.portViews()[0].native_jetty_id;
    const uint64_t old_generation = provider.portViews()[0].generation;

    provider.retireProbeLane(LaneKey{0, old_jetty_id, 1}, old_generation, 7,
                             graph.edges[0].version,
                             Status::InternalError("no sinks"));
    ASSERT_TRUE(provider.waitForRebuilds(2000));
    EXPECT_EQ(provider.retireCalls(), 1U);
    EXPECT_EQ(provider.portViews()[0].generation, old_generation);
    EXPECT_EQ(provider.retiredPageCount(), 0U);
    EXPECT_EQ(fixture.adapter->liveJettyCount(), 1U);

    ASSERT_TRUE(provider.shutdown().ok());
    EXPECT_TRUE(fixture.adapter->closeContext(fixture.context).ok());
    EXPECT_TRUE(fixture.adapter->shutdown().ok());
}

// Rejection preserves the old handle and generation, but the native ERROR
// transition is irreversible: publication stays closed until a retry commits
// a new, usable generation.
TEST(UbProbeRebuildTest, RejectedHandleReplacementClosesPublicationUntilRetry) {
    Fixture fixture;
    ASSERT_TRUE(fixture.initialize());
    StandaloneProbeResourceProvider provider(
        fixture.adapter, makeProbeParams(),
        {ProbeLocalPortConfig{0, fixture.context, nullptr, 1}},
        &fixture.directory);
    ProbeGraph graph;
    ASSERT_TRUE(provider.snapshot(graph).ok());
    const uint32_t old_jetty_id = provider.portViews()[0].native_jetty_id;
    const uint64_t old_generation = provider.portViews()[0].generation;
    JettyPtr old_jetty = graph.ports[0].probe_jetty;

    RecordingAvailabilitySink sink;
    sink.reject_handle_replaced_ = true;
    provider.setAvailabilitySink(&sink);
    provider.setCompletionSink([](const Completion&) { return Status::OK(); });

    provider.retireProbeLane(LaneKey{0, old_jetty_id, 1}, old_generation, 7,
                             graph.edges[0].version,
                             Status::InternalError("sink will reject"));
    ASSERT_TRUE(provider.waitForRebuilds(2000));

    // The publication was rejected: generation and Jetty are unchanged, the
    // old handle is retained, and publication must not advertise it as usable.
    ASSERT_EQ(sink.events.size(), 1U);
    EXPECT_EQ(provider.portViews()[0].generation, old_generation);
    EXPECT_EQ(provider.portViews()[0].native_jetty_id, old_jetty_id);
    EXPECT_TRUE(old_jetty->valid());
    // The rejecting sink still owns the replacement handle it observed.
    // Its deletion must remain Retained until that reference is released.
    EXPECT_EQ(fixture.adapter->liveJettyCount(), 2U);
    sink.events[0].port->probe_jetty.reset();
    const auto reclaimed =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (provider.retiredPageCount() != 0 &&
           std::chrono::steady_clock::now() < reclaimed)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    EXPECT_EQ(provider.retiredPageCount(), 0U);
    EXPECT_EQ(fixture.adapter->liveJettyCount(), 1U);
    EXPECT_EQ(fixture.adapter->liveLocalSegmentCount(), 2U);

    const auto failed_publication = provider.publication();
    ASSERT_FALSE(failed_publication.ports.empty());
    EXPECT_FALSE(failed_publication.ports[0].port_gate_ok);
    old_jetty.reset();
    graph.ports[0].probe_jetty.reset();
    // The retry succeeds once the sink accepts, and it still names the same
    // old_generation as the replaced one.
    sink.reject_handle_replaced_ = false;
    provider.retireProbeLane(LaneKey{0, old_jetty_id, 1}, old_generation, 7,
                             graph.edges[0].version,
                             Status::InternalError("retry"));
    ASSERT_TRUE(provider.waitForRebuilds(2000));
    ASSERT_EQ(sink.events.size(), 2U);
    EXPECT_EQ(sink.events[1].port->jetty_generation, old_generation + 1);
    EXPECT_EQ(sink.events[1].port->previous_generation, old_generation);
    EXPECT_TRUE(sink.events[1].port->previous_drained);
    EXPECT_EQ(provider.portViews()[0].generation, old_generation + 1);
    EXPECT_GT(provider.publication().publication_epoch,
              failed_publication.publication_epoch);
    EXPECT_TRUE(provider.publication().ports[0].port_gate_ok);
    EXPECT_EQ(fixture.adapter->liveJettyCount(), 1U);

    ASSERT_TRUE(provider.shutdown().ok());
    ASSERT_TRUE(fixture.adapter->closeContext(fixture.context).ok());
    ASSERT_TRUE(fixture.adapter->shutdown().ok());
}

// P2-7 fail-closed half: a rebuild whose old Jetty cannot be proven destroyed
// still publishes the new generation (the replacement is independent of the
// old handle's fate) but keeps the old Jetty and its page parked, because an
// unproven Jetty could still DMA into freed memory.
TEST(UbProbeRebuildTest, UnprovenOldJettyKeepsItsPageUntilShutdown) {
    Fixture fixture;
    ASSERT_TRUE(fixture.initialize());
    StandaloneProbeResourceProvider provider(
        fixture.adapter, makeProbeParams(),
        {ProbeLocalPortConfig{0, fixture.context, nullptr, 1}},
        &fixture.directory);
    ProbeGraph graph;
    ASSERT_TRUE(provider.snapshot(graph).ok());
    const uint32_t old_jetty_id = provider.portViews()[0].native_jetty_id;
    const uint64_t old_generation = provider.portViews()[0].generation;

    RecordingAvailabilitySink sink;
    provider.setAvailabilitySink(&sink);
    provider.setCompletionSink([](const Completion&) { return Status::OK(); });

    graph.ports[0].probe_jetty.reset();
    // Every reset fails from here on, so the old Jetty can never be deleted.
    fixture.adapter->failResets();
    provider.retireProbeLane(LaneKey{0, old_jetty_id, 1}, old_generation, 7,
                             graph.edges[0].version,
                             Status::InternalError("reset will fail"));
    ASSERT_TRUE(provider.waitForRebuilds(2000));

    // The new generation is live and published.
    ASSERT_EQ(sink.events.size(), 1U);
    EXPECT_EQ(provider.portViews()[0].generation, old_generation + 1);
    EXPECT_NE(provider.portViews()[0].native_jetty_id, old_jetty_id);
    EXPECT_EQ(fixture.adapter->liveJettyCount(), 2U);
    // The old page is parked, not released.
    EXPECT_EQ(provider.retiredPageCount(), 1U);
    EXPECT_EQ(fixture.adapter->liveLocalSegmentCount(), 3U);

    // Shutdown retries the retained old Jetty once resets succeed again and
    // then releases everything.
    fixture.adapter->allowResets();
    ASSERT_TRUE(provider.shutdown().ok());
    EXPECT_EQ(provider.retiredPageCount(), 0U);
    EXPECT_EQ(fixture.adapter->liveJettyCount(), 0U);
    EXPECT_EQ(fixture.adapter->liveLocalSegmentCount(), 0U);
    ASSERT_TRUE(fixture.adapter->closeContext(fixture.context).ok());
    ASSERT_TRUE(fixture.adapter->shutdown().ok());
}

}  // namespace
}  // namespace ub
}  // namespace tent
}  // namespace mooncake
