#include <array>
#include <atomic>

#include <nq/adapter_host.hpp>

#include <KeyValues.h>
#include <PipelineTable.h>
#include <Session.h>
#include <SymbolTable.h>

#include "support.hpp"

using namespace nqtest;

struct HistoryRow {
    double bars, close, volume;
};

static bool RowIs(const nq::RowBuffer& rows, std::size_t i, std::int64_t ts, const HistoryRow& want) {
    return RowIs(rows, i, ts, std::array{want.bars, want.close, want.volume});
}

static int TestWarmupReachesFeaturesWithoutSampling() {
    nq::FeatureCatalog catalog;
    catalog.LoadPlugin(NQ_WARMUP_FEATURES_PATH, "w");
    catalog.AddSampler(nq::SamplerSpec::Events("each", 1));
    catalog.AddSampler(nq::SamplerSpec::Time("1s", kSec, true));

    nq::SymbolTable symbols;
    const std::uint32_t aaa = symbols.ToIndex("AAA");
    const std::uint32_t bbb = symbols.ToIndex("BBB");
    nq::PipelineTable<nq_mbo> table(catalog, symbols);
    table.Warmup(Ohlcv(Sec(-7200), aaa, 100, 102, 99, 101, 5));
    table.Warmup(Ohlcv(Sec(-7200), bbb, 50, 51, 49, 50.5, 8));
    table.Warmup(Ohlcv(Sec(-3600), aaa, 101, 104, 100, 103, 7));
    table.FinishWarmup();

    CHECK(table.Stats().warmup_bars == 3 && table.Stats().events == 0 && table.SymbolCount() == 2);
    const nq::RowBuffer& each = table.Find(aaa)->Engine().GetSampler(0).Rows();
    const nq::RowBuffer& seconds = table.Find(aaa)->Engine().GetSampler(1).Rows();
    CHECK(each.Empty() && seconds.Empty());

    table.Apply(Add(Sec(0.1), aaa, 1, NQ_ASK, P(100.7), Q(3)));
    table.Apply(Trade(Sec(0.5), aaa, 1, NQ_ASK, P(100.7), Q(2)));
    table.Apply(Add(Sec(1.2), bbb, 2, NQ_BID, P(50), Q(1)));
    table.Close();

    CHECK(each.RowCount() == 2);
    CHECK(RowIs(each, 0, Sec(0.1), {.bars = 2, .close = 103, .volume = 0}));
    CHECK(RowIs(each, 1, Sec(0.5), {.bars = 2, .close = 103, .volume = 2}));
    CHECK(seconds.RowCount() == 2 && RowIs(seconds, 0, Sec(1), {.bars = 2, .close = 103, .volume = 2}));
    CHECK(RowIs(table.Find(bbb)->Engine().GetSampler(0).Rows(), 0, Sec(1.2), {.bars = 1, .close = 50.5, .volume = 0}));
    CHECK(table.Stats().events == 3 && table.Stats().first_ts == Sec(0.1));
    return 0;
}

static int TestSessionWarmsUpBeforeTheFeed() {
    nq::FeatureCatalog catalog;
    catalog.LoadPlugin(NQ_WARMUP_FEATURES_PATH, "w");
    catalog.AddSampler(nq::SamplerSpec::Events("each", 1));

    nq::host::AdapterPlugin adapter(NQ_SYNTHETIC_ADAPTER_PATH);
    nq::ParamsBuilder pb = nq::ScaledParams({{"count", "4"}, {"symbols", "2"}, {"warmup", "3"}});
    nq::Session<nq_mbo> session(catalog, adapter, *pb.Build(), nullptr, 8);
    std::atomic<bool> stop{false};
    const nq::RunResult result = session.Run(stop);

    CHECK(result.consumed == 4 && result.adapter_status == 0 && !result.interrupted);
    CHECK(session.Pipelines().Stats().warmup_bars == 3 && session.Pipelines().Stats().events == 4);
    const nq::RowBuffer& first = session.Pipelines().Find(0)->Engine().GetSampler(0).Rows();
    const nq::RowBuffer& second = session.Pipelines().Find(1)->Engine().GetSampler(0).Rows();
    CHECK(first.RowCount() == 2 && RowIs(first, 0, 1, {.bars = 2, .close = 103, .volume = 0}));
    CHECK(second.RowCount() == 2 && RowIs(second, 0, 2, {.bars = 1, .close = 102, .volume = 0}));
    return 0;
}

static int TestWarmupErrorEndsTheRun() {
    nq::FeatureCatalog catalog;
    nq::host::AdapterPlugin adapter(NQ_FLAKY_WARMUP_ADAPTER_PATH);
    nq::ParamsBuilder pb;
    nq::Session<nq_mbo> session(catalog, adapter, *pb.Build(), nullptr, 8);
    std::atomic<bool> stop{false};
    const nq::RunResult result = session.Run(stop);

    CHECK(result.adapter_status == NQ_NEXT_ERROR && result.consumed == 0 && !result.interrupted);
    CHECK(session.Pipelines().Stats().warmup_bars == 1);
    CHECK(session.Pipelines().Find(0)->Engine().Symbol() == "FLAKY");
    return 0;
}

static int TestStopInterruptsStalledWarmup() {
    nq::FeatureCatalog catalog;
    nq::host::AdapterPlugin adapter(NQ_FLAKY_WARMUP_ADAPTER_PATH);
    nq::ParamsBuilder pb;
    pb.Set("stall", "true");
    nq::Session<nq_mbo> session(catalog, adapter, *pb.Build(), nullptr, 8);
    std::atomic<bool> stop{true};
    const nq::RunResult result = session.Run(stop);

    CHECK(result.consumed == 0 && session.Pipelines().Stats().warmup_bars == 0);
    return 0;
}

int main() {
    if (int r = TestWarmupReachesFeaturesWithoutSampling()) return r;
    if (int r = TestSessionWarmsUpBeforeTheFeed()) return r;
    if (int r = TestWarmupErrorEndsTheRun()) return r;
    if (int r = TestStopInterruptsStalledWarmup()) return r;
    std::printf("ok\n");
    return 0;
}
