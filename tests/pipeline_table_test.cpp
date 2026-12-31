#include <atomic>
#include <chrono>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <nq/adapter.hpp>
#include <nq/adapter_host.hpp>
#include <nq/params.hpp>

#include <Adapter/AdapterEngine.h>
#include <PipelineTable.h>
#include <Session.h>
#include <SymbolTable.h>
#include <Writer/CsvWriter.h>
#include <Writer/ParquetWriter.h>
#include <Writer/WriterEngine.h>

#include "parquet_support.hpp"
#include "support.hpp"

namespace fs = std::filesystem;
using namespace nqtest;

static int TestSymbolTable() {
    nq::SymbolTable symbols;
    CHECK(symbols.Size() == 0 && !symbols.Symbol(0).has_value());
    CHECK(symbols.ToIndex("") == NQ_INVALID_INDEX);
    CHECK(symbols.ToIndex("AAA") == 0);
    CHECK(symbols.ToIndex("BBB") == 1);
    CHECK(symbols.ToIndex("AAA") == 0);
    CHECK(symbols.Size() == 2 && symbols.Symbol(0) == "AAA" && symbols.Symbol(1) == "BBB" && !symbols.Symbol(2));

    const nq_symbol_index raw = symbols.View();
    const nq::SymbolIndex view(&raw);
    CHECK(view.ToIndex("CCC") == 2 && view.ToIndex("BBB") == 1);
    CHECK(view.ToIndex("") == NQ_INVALID_INDEX && view.ToIndex(nullptr) == NQ_INVALID_INDEX);
    CHECK(symbols.Size() == 3 && symbols.Symbol(2) == "CCC");
    return 0;
}

static int TestMarket() {
    nq::FeatureCatalog catalog;
    catalog.LoadPlugin(NQ_MBO_TEST_FEATURES_PATH, "test");
    catalog.AddSampler(nq::SamplerSpec::Time("1s", kSec));
    catalog.AddSampler(nq::SamplerSpec::Trades("t", 1).Columns({"test.trades"}));

    nq::SymbolTable symbols;
    const std::uint32_t aaa = symbols.ToIndex("AAA");
    const std::uint32_t bbb = symbols.ToIndex("BBB");
    nq::PipelineTable<nq_mbo> table(catalog, symbols, {.expected_orders = 16});
    CHECK(table.SymbolCount() == 0 && table.Find(9) == nullptr);

    table.Apply(Add(Sec(0.1), aaa, 1, NQ_BID, P(100.50), Q(7)));
    table.Apply(Add(Sec(0.2), bbb, 1, NQ_BID, P(50.00), Q(3)));
    table.Apply(Add(Sec(0.3), aaa, 2, NQ_ASK, P(100.70), Q(3)));
    table.Apply(Add(Sec(0.4), bbb, 2, NQ_ASK, P(50.10), Q(3)));
    CHECK(table.SymbolCount() == 2);
    CHECK(table.FindSlot(aaa) == nq::Slot{0} && table.FindSlot(bbb) == nq::Slot{1} && !table.FindSlot(9));
    CHECK(table.Find(aaa)->Engine().Symbol() == "AAA" && table.Find(bbb)->Engine().Symbol() == "BBB");
    CHECK(table.Find(aaa)->Book().OrderCount() == 2 && table.Find(bbb)->Book().OrderCount() == 2);
    CHECK(table.Find(aaa)->Book().FindOrder(1)->price == P(100.50));
    CHECK(table.Find(bbb)->Book().FindOrder(1)->price == P(50.00));

    table.Apply(Trade(Sec(0.5), aaa, 2, NQ_ASK, P(100.70), Q(2)));
    table.Apply(Add(Sec(1.2), aaa, 3, NQ_BID, P(100.40), Q(1)));
    table.Apply(Add(Sec(1.3), bbb, 3, NQ_BID, P(49.90), Q(1)));

    const nq::RowBuffer& a = table.Find(aaa)->Engine().GetSampler(0).Rows();
    const nq::RowBuffer& b = table.Find(bbb)->Engine().GetSampler(0).Rows();
    CHECK(a.RowCount() == 1 && a.Ts(0) == kSec && Near(a.At(0, 0), 0.20) && Near(a.At(0, 2), 2.0) && Near(a.At(0, 4), 1));
    CHECK(b.RowCount() == 1 && b.Ts(0) == kSec && Near(b.At(0, 0), 0.10) && Near(b.At(0, 2), 0.0) && Near(b.At(0, 4), 0));
    CHECK(table.Find(aaa)->Engine().GetSampler(1).Rows().RowCount() == 1);
    CHECK(table.Find(bbb)->Engine().GetSampler(1).Rows().RowCount() == 0);

    table.Apply(Clear(Sec(1.4), aaa));
    CHECK(table.Find(aaa)->Book().OrderCount() == 0 && table.Find(bbb)->Book().OrderCount() == 3);

    CHECK(Throws<std::runtime_error>([&] { table.Apply(Add(Sec(1.0), 999, 9, NQ_BID, P(1.0), Q(1))); }));
    CHECK(Throws<std::runtime_error>([&] { table.Warmup(Ohlcv(Sec(1.0), 999, 1, 1, 1, 1, 1)); }));
    CHECK(Throws<std::runtime_error>([&] { table.Apply(Add(Sec(1.0), NQ_INVALID_INDEX, 9, NQ_BID, P(1.0), Q(1))); }));
    CHECK(table.SymbolCount() == 2 && table.Find(999) == nullptr);

    table.Apply(Add(Sec(1.0), bbb, 9, NQ_BID, P(49.80), Q(1)));
    CHECK(table.Stats().events == 9 && table.Stats().ts_regressions == 1);
    CHECK(table.SlotAt(nq::Slot{0}).stats.events == 5 && table.SlotAt(nq::Slot{0}).stats.ts_regressions == 0);
    CHECK(table.SlotAt(nq::Slot{1}).stats.events == 4 && table.SlotAt(nq::Slot{1}).stats.ts_regressions == 1);
    CHECK(table.Stats().first_ts == Sec(0.1) && table.Stats().last_ts == kSec);

    table.Apply(Add(Sec(2.5), aaa, 7, NQ_BID, P(100.00), Q(1)));
    CHECK(a.RowCount() == 2 && a.Ts(1) == 2 * kSec && std::isnan(a.At(1, 0)));
    CHECK(b.RowCount() == 2 && b.Ts(1) == 2 * kSec && Near(b.At(1, 0), 0.10) && Near(b.At(1, 4), 0));

    table.Close();
    CHECK(a.RowCount() == 3 && a.Ts(2) == 3 * kSec && std::isnan(a.At(2, 0)));
    CHECK(b.RowCount() == 2);
    return 0;
}

static int TestSkippedSymbolsKeepCompactSlots(const fs::path& tmp) {
    nq::SymbolTable symbols;
    const std::uint32_t unused = symbols.ToIndex("UNUSED");
    const std::uint32_t meta = symbols.ToIndex("META");
    const std::uint32_t goog = symbols.ToIndex("GOOG");
    CHECK(unused == 0 && meta == 1 && goog == 2);

    nq::FeatureCatalog catalog;
    catalog.LoadPlugin(NQ_OHLCV_TEST_FEATURES_PATH, "test");
    catalog.AddSampler(nq::SamplerSpec::Events("each", 1));

    const fs::path pq_dir = tmp / "compact_pq";
    {
        nq::WriterEngine writer(std::make_unique<nq::ParquetWriter>(catalog, pq_dir), 16);
        nq::PipelineTable<nq_ohlcv> table(catalog, symbols, {}, &writer);
        table.Apply(Ohlcv(kSec, goog, 500, 510, 495, 505, 30));
        table.Apply(Ohlcv(2 * kSec, meta, 195, 200, 193, 198, 20));
        table.Close();

        CHECK(table.SymbolCount() == 2);
        CHECK(!table.FindSlot(unused).has_value());
        CHECK(table.FindSlot(goog) == nq::Slot{0});
        CHECK(table.FindSlot(meta) == nq::Slot{1});
        CHECK(table.SlotAt(nq::Slot{0}).pipeline->Engine().Symbol() == "GOOG");
        CHECK(table.SlotAt(nq::Slot{1}).pipeline->Engine().Symbol() == "META");
        CHECK(writer.Finish().empty());
    }

    const ParquetFile pq = ReadParquet(pq_dir / "each.parquet");
    CHECK(pq.table->num_rows() == 2 && pq.table->num_columns() == 7);
    CHECK(pq.table->schema()->field(0)->name() == "symbol");
    CHECK(StringAt(*pq.table, "symbol", 0) == "GOOG" && StringAt(*pq.table, "symbol", 1) == "META");

    const fs::path csv_dir = tmp / "compact_csv";
    nq::PipelineTable<nq_ohlcv> csv_table(catalog, symbols);
    csv_table.Apply(Ohlcv(kSec, goog, 500, 510, 495, 505, 30));
    csv_table.Apply(Ohlcv(2 * kSec, meta, 195, 200, 193, 198, 20));
    csv_table.Close();
    const auto csv_files = nq::WriteCsv(csv_table, csv_dir);
    CHECK(csv_files.size() == 1);
    std::ifstream in(csv_files[0]);
    std::vector<std::string> lines;
    for (std::string line; std::getline(in, line);) lines.push_back(line);
    CHECK(lines.size() == 3);
    CHECK(lines[0] == "symbol,ts,test.close,test.range,test.volume,test.count");
    CHECK(lines[1].rfind("GOOG,", 0) == 0 && lines[2].rfind("META,", 0) == 0);
    return 0;
}

static int TestIdleBars() {
    nq::FeatureCatalog catalog;
    catalog.LoadPlugin(NQ_MBO_TEST_FEATURES_PATH, "test");
    catalog.AddSampler(nq::SamplerSpec::Time("1s", kSec));
    catalog.AddSampler(nq::SamplerSpec::Time("1s_fill", kSec, true));

    nq::SymbolTable symbols;
    const std::uint32_t aaa = symbols.ToIndex("AAA");
    const std::uint32_t bbb = symbols.ToIndex("BBB");
    nq::PipelineTable<nq_mbo> table(catalog, symbols, {.expected_orders = 16});
    table.Apply(Add(Sec(0.5), bbb, 1, NQ_BID, P(50.00), Q(1)));
    table.Apply(Add(Sec(0.6), aaa, 1, NQ_BID, P(100.00), Q(1)));
    table.Apply(Add(Sec(1.5), aaa, 2, NQ_BID, P(100.00), Q(1)));
    table.Apply(Add(Sec(2.5), aaa, 3, NQ_BID, P(100.00), Q(1)));
    table.Apply(Add(Sec(3.5), aaa, 4, NQ_BID, P(100.00), Q(1)));
    table.Apply(Add(Sec(3.7), bbb, 2, NQ_BID, P(50.00), Q(1)));
    table.Apply(Add(Sec(4.5), aaa, 5, NQ_BID, P(100.00), Q(1)));
    table.Close();

    const nq::RowBuffer& a = table.Find(aaa)->Engine().GetSampler(0).Rows();
    const nq::RowBuffer& b = table.Find(bbb)->Engine().GetSampler(0).Rows();
    const nq::RowBuffer& b_fill = table.Find(bbb)->Engine().GetSampler(1).Rows();
    CHECK(a.RowCount() == 5 && a.Ts(0) == kSec && a.Ts(4) == 5 * kSec);
    CHECK(b.RowCount() == 2 && b.Ts(0) == kSec && b.Ts(1) == 4 * kSec);
    CHECK(b_fill.RowCount() == 5 && b_fill.Ts(1) == 2 * kSec && b_fill.Ts(4) == 5 * kSec);
    return 0;
}

static int TestQueueDrain() {
    nq::FeatureCatalog catalog;
    catalog.LoadPlugin(NQ_MBO_TEST_FEATURES_PATH, "test");
    catalog.AddSampler(nq::SamplerSpec::Time("1s", kSec));
    nq::SymbolTable symbols;
    const std::uint32_t aaa = symbols.ToIndex("AAA");
    nq::PipelineTable<nq_mbo> table(catalog, symbols, {.expected_orders = 16});

    nlib::single_queue<nq_mbo> q(64);
    CHECK(q.try_push(Add(Sec(0.1), aaa, 1, NQ_BID, P(10), Q(1))));
    CHECK(q.try_push(Add(Sec(0.2), aaa, 2, NQ_ASK, P(11), Q(1))));
    CHECK(q.try_push(Trade(Sec(1.1), aaa, 2, NQ_ASK, P(11), Q(1))));
    CHECK(table.Consume(q) == 3 && q.empty());
    const nq::Pipeline<nq_mbo>& pipe = *table.Find(aaa);
    const nq::RowBuffer& bars = pipe.Engine().GetSampler(0).Rows();
    CHECK(bars.RowCount() == 1 && RowIs(bars, 0, Sec(1.0), {.spread = 1.0, .mid = 10.5}));
    CHECK(pipe.Book().BestAsk() == nullptr);
    table.Close();
    CHECK(bars.RowCount() == 2 && RowIs(bars, 1, Sec(2.0), {.spread = NAN, .mid = NAN, .buy_vol = 1, .trades = 1}));
    return 0;
}

static int TestSession() {
    nq::FeatureCatalog catalog;
    catalog.LoadPlugin(NQ_MBO_TEST_FEATURES_PATH, "test");
    catalog.AddSampler(nq::SamplerSpec::Events("e", 10));

    nq::host::AdapterPlugin adapter(NQ_SYNTHETIC_ADAPTER_PATH);
    nq::ParamsBuilder pb;
    pb.Set("count", "1000").Set("symbols", "3");
    nq::Session<nq_mbo> session(catalog, adapter, *pb.Build(), nullptr, 8);
    std::atomic<bool> stop{false};
    const nq::RunResult r = session.Run(stop);
    CHECK(!r.interrupted && r.adapter_status == 0 && r.consumed == 1000);
    const nq::PipelineTable<nq_mbo>& m = session.Pipelines();
    CHECK(m.SymbolCount() == 3 && m.Stats().events == 1000);
    CHECK(m.Find(0)->Engine().Symbol() == "SYN1" && m.Find(2)->Engine().Symbol() == "SYN3");
    CHECK(m.Find(0)->Book().OrderCount() == 334 && m.Find(1)->Book().OrderCount() == 333);
    CHECK(m.Find(0)->Engine().GetSampler(0).Rows().RowCount() == 34);
    CHECK(m.Find(1)->Engine().GetSampler(0).Rows().RowCount() == 34 && m.Find(2)->Engine().GetSampler(0).Rows().RowCount() == 34);
    CHECK(m.SlotAt(*m.FindSlot(1)).stats.events == 333);

    nq::ParamsBuilder endless;
    endless.Set("count", "1").Set("endless", "true");
    nq::Session<nq_mbo> forever(catalog, adapter, *endless.Build(), nullptr, 8);
    std::atomic<bool> stop2{false};
    std::thread stopper([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        stop2 = true;
    });
    const nq::RunResult r2 = forever.Run(stop2);
    stopper.join();
    CHECK(r2.interrupted && r2.consumed > 0 && r2.adapter_status == 0);
    return 0;
}

int main() {
    const fs::path tmp = fs::temp_directory_path() / "nqhpc_pipeline_table_test";
    fs::remove_all(tmp);
    fs::create_directories(tmp);
    if (int r = TestSymbolTable()) return r;
    if (int r = TestMarket()) return r;
    if (int r = TestSkippedSymbolsKeepCompactSlots(tmp)) return r;
    if (int r = TestIdleBars()) return r;
    if (int r = TestQueueDrain()) return r;
    if (int r = TestSession()) return r;
    fs::remove_all(tmp);
    std::printf("ok\n");
    return 0;
}
