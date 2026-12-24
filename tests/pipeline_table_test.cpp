#include <atomic>
#include <chrono>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <nq/adapter_host.hpp>
#include <nq/params.hpp>

#include <Adapter/AdapterEngine.h>
#include <PipelineTable.h>
#include <Session.h>
#include <Writer/CsvWriter.h>
#include <Writer/ParquetWriter.h>
#include <Writer/WriterEngine.h>

#include "parquet_support.hpp"
#include "support.hpp"
#include "test_secmaster.hpp"

namespace fs = std::filesystem;
using namespace nqtest;

static int TestSecMaster(const fs::path& tmp) {
    TestSecMasterBuilder b("XNAS");
    const auto us_tick = b.AddTickRule("US", 10'000'000);
    const auto tiny_tick = b.AddTickRule("TINY", 1);
    const auto huge_tick = b.AddTickRule("HUGE", std::numeric_limits<std::int64_t>::max());
    b.AddInstrument("AAPL", Day(2020, 1, 1), 42, us_tick, 100 * nq::db::nanos_per_unit);
    b.AddInstrument("TINY", Day(2020, 1, 1), 43, tiny_tick, 1);
    b.AddInstrument("HUGE", Day(2020, 1, 1), 44, huge_tick, nq::db::nanos_per_unit);
    b.AddInstrument("EPOCH", kEpochDay, 45, us_tick, nq::db::nanos_per_unit);
    b.AddInstrument("PRE", Day(1969, 12, 31), 46, us_tick, nq::db::nanos_per_unit);

    const fs::path db_file = tmp / "unit_sec.db";
    b.WriteToFile(db_file);

    const nq::SecMaster sm = nq::SecMaster::Open(
        db_file, "XNAS", nq::db::day_range{Day(2024, 1, 1), Day(2024, 2, 1)});
    CHECK(sm.Venue() == "XNAS" && sm.Size() == 5);
    CHECK(sm.FindInstrument(nullptr, DayNs(2024, 1, 15)) == 0);
    CHECK(sm.FindInstrument("", DayNs(2024, 1, 15)) == 0);
    CHECK(sm.FindInstrument("AAPL", DayNs(2024, 1, 1) - 1) == 0);
    CHECK(sm.FindInstrument("AAPL", DayNs(2024, 1, 15)) == 42);
    CHECK(sm.FindInstrument("AAPL", DayNs(2024, 1, 31) + 86400 * kSec - 1) == 42);
    CHECK(sm.FindInstrument("AAPL", DayNs(2024, 2, 1)) == 0);

    const nq::SecMaster unbounded = nq::SecMaster::Open(db_file, "XNAS");
    CHECK(unbounded.FindInstrument("EPOCH", -1) == 0);
    CHECK(unbounded.FindInstrument("EPOCH", 0) == 45);
    CHECK(unbounded.FindInstrument("PRE", -86400 * kSec - 1) == 0);
    CHECK(unbounded.FindInstrument("PRE", -86400 * kSec) == 46);
    CHECK(unbounded.FindInstrument("PRE", -1) == 46);

    const auto aapl = sm.Describe(42);
    CHECK(aapl && aapl->id == 42 && aapl->symbol == "AAPL" &&
          aapl->tick_size == 100'000'000 && aapl->lot_size == 10'000'000'000);
    const auto tiny = sm.Describe(43);
    CHECK(tiny && tiny->tick_size == 10 && tiny->lot_size == 1);
    const auto huge = sm.Describe(44);
    CHECK(huge && huge->tick_size == (std::numeric_limits<std::int64_t>::max() / 10) * 10);
    CHECK(!sm.Describe(999).has_value());
    return 0;
}

static int TestMarket() {
    nq::FeatureCatalog catalog;
    catalog.LoadPlugin(NQ_MBO_TEST_FEATURES_PATH, "test");
    catalog.AddSampler(nq::SamplerSpec::Time("1s", kSec));
    catalog.AddSampler(nq::SamplerSpec::Trades("t", 1).Columns({"test.trades"}));

    const nq::SecMaster sec_master = MakeTwoInstruments();
    nq::PipelineTable<nq_mbo> table(catalog, sec_master, {.expected_orders = 16});
    CHECK(table.InstrumentCount() == 0 && table.Find(9) == nullptr);

    table.Apply(Add(Sec(0.1), 1, 1, NQ_BID, P(100.50), Q(7)));
    table.Apply(Add(Sec(0.2), 2, 1, NQ_BID, P(50.00), Q(3)));
    table.Apply(Add(Sec(0.3), 1, 2, NQ_ASK, P(100.70), Q(3)));
    table.Apply(Add(Sec(0.4), 2, 2, NQ_ASK, P(50.10), Q(3)));
    CHECK(table.InstrumentCount() == 2);
    CHECK(table.FindSlot(1) == nq::Slot{0} && table.FindSlot(2) == nq::Slot{1} && !table.FindSlot(9));
    CHECK(table.Find(1)->Engine().GetInstrument().symbol == "AAA" &&
          table.Find(1)->Engine().GetInstrument().tick_size == 10 &&
          table.Find(1)->Engine().GetInstrument().lot_size == 1);
    CHECK(table.Find(2)->Engine().GetInstrument().symbol == "BBB" &&
          table.Find(2)->Engine().GetInstrument().tick_size == 20 &&
          table.Find(2)->Engine().GetInstrument().lot_size == 100);
    CHECK(table.Find(1)->Book().OrderCount() == 2 && table.Find(2)->Book().OrderCount() == 2);
    CHECK(table.Find(1)->Book().FindOrder(1)->price == P(100.50));
    CHECK(table.Find(2)->Book().FindOrder(1)->price == P(50.00));

    table.Apply(Trade(Sec(0.5), 1, 2, NQ_ASK, P(100.70), Q(2)));
    table.Apply(Add(Sec(1.2), 1, 3, NQ_BID, P(100.40), Q(1)));
    table.Apply(Add(Sec(1.3), 2, 3, NQ_BID, P(49.90), Q(1)));

    const nq::RowBuffer& a = table.Find(1)->Engine().GetSampler(0).Rows();
    const nq::RowBuffer& b = table.Find(2)->Engine().GetSampler(0).Rows();
    CHECK(a.RowCount() == 1 && a.Ts(0) == kSec && Near(a.At(0, 0), 0.20) && Near(a.At(0, 2), 2.0) && Near(a.At(0, 4), 1));
    CHECK(b.RowCount() == 1 && b.Ts(0) == kSec && Near(b.At(0, 0), 0.10) && Near(b.At(0, 2), 0.0) && Near(b.At(0, 4), 0));
    CHECK(table.Find(1)->Engine().GetSampler(1).Rows().RowCount() == 1);
    CHECK(table.Find(2)->Engine().GetSampler(1).Rows().RowCount() == 0);

    table.Apply(Clear(Sec(1.4), 1));
    CHECK(table.Find(1)->Book().OrderCount() == 0 && table.Find(2)->Book().OrderCount() == 3);

    CHECK(Throws<std::runtime_error>([&] { table.Apply(Add(Sec(1.0), 999, 9, NQ_BID, P(1.0), Q(1))); }));
    CHECK(Throws<std::runtime_error>([&] { table.Warmup(Ohlcv(Sec(1.0), 999, 1, 1, 1, 1, 1)); }));
    CHECK(table.InstrumentCount() == 2 && table.Find(999) == nullptr);

    table.Apply(Add(Sec(1.0), 2, 9, NQ_BID, P(49.80), Q(1)));
    CHECK(table.Stats().events == 9 && table.Stats().ts_regressions == 1);
    CHECK(table.SlotAt(nq::Slot{0}).stats.events == 5 && table.SlotAt(nq::Slot{0}).stats.ts_regressions == 0);
    CHECK(table.SlotAt(nq::Slot{1}).stats.events == 4 && table.SlotAt(nq::Slot{1}).stats.ts_regressions == 1);
    CHECK(table.Stats().first_ts == Sec(0.1) && table.Stats().last_ts == kSec);

    table.Apply(Add(Sec(2.5), 1, 7, NQ_BID, P(100.00), Q(1)));
    CHECK(a.RowCount() == 2 && a.Ts(1) == 2 * kSec && std::isnan(a.At(1, 0)));
    CHECK(b.RowCount() == 2 && b.Ts(1) == 2 * kSec && Near(b.At(1, 0), 0.10) && Near(b.At(1, 4), 0));

    table.Close();
    CHECK(a.RowCount() == 3 && a.Ts(2) == 3 * kSec && std::isnan(a.At(2, 0)));
    CHECK(b.RowCount() == 2);
    return 0;
}

static int TestLargeSparseIdsAllocateDenseSlots() {
    constexpr std::int64_t kIdA = 1'000'000'000'001LL;
    constexpr std::int64_t kIdB = 9'000'000'000'002LL;

    TestSecMasterBuilder b;
    b.AddInstrument("HUGE1", kEpochDay, kIdA);
    b.AddInstrument("HUGE2", kEpochDay, kIdB);
    const nq::SecMaster sec_master = b.Build();

    nq::FeatureCatalog catalog;
    catalog.LoadPlugin(NQ_OHLCV_TEST_FEATURES_PATH, "test");
    catalog.AddSampler(nq::SamplerSpec::Events("each", 1));

    nq::PipelineTable<nq_ohlcv> table(catalog, sec_master);
    table.Apply(Ohlcv(kSec, kIdA, 10, 12, 9, 11, 5));
    table.Apply(Ohlcv(kSec, kIdB, 20, 22, 19, 21, 7));

    CHECK(table.InstrumentCount() == 2);
    CHECK(table.FindSlot(kIdA) == nq::Slot{0});
    CHECK(table.FindSlot(kIdB) == nq::Slot{1});
    CHECK(table.SlotAt(nq::Slot{0}).pipeline->Engine().GetInstrument().id == kIdA);
    CHECK(table.SlotAt(nq::Slot{0}).pipeline->Engine().GetInstrument().symbol == "HUGE1");
    CHECK(table.SlotAt(nq::Slot{1}).pipeline->Engine().GetInstrument().id == kIdB);
    CHECK(table.SlotAt(nq::Slot{1}).pipeline->Engine().GetInstrument().symbol == "HUGE2");
    return 0;
}

static int TestPointInTimeRenameAndReuse(const fs::path& tmp) {
    TestSecMasterBuilder b("XNAS");
    const auto meta = b.AddInstrument("FB", Day(2012, 5, 18), 100'000'000'001LL);
    b.Rename(meta.listing, "META", Day(2022, 6, 9));

    const auto goog_a = b.AddInstrument("GOOG", Day(2004, 8, 19), 200'000'000'001LL);
    b.Rename(goog_a.listing, "GOOGL", Day(2014, 4, 3));
    const auto goog_c = b.AddInstrument("GOOG", Day(2014, 4, 3), 200'000'000'002LL);

    const nq::SecMaster sec_master = b.Build();

    const std::int64_t fb_ts = DayNs(2022, 6, 8);
    const std::int64_t meta_ts = DayNs(2022, 6, 9);
    const std::int64_t fb_id = sec_master.FindInstrument("FB", fb_ts);
    const std::int64_t meta_id = sec_master.FindInstrument("META", meta_ts);
    CHECK(fb_id == meta.instrument_id && meta_id == meta.instrument_id);
    CHECK(sec_master.FindInstrument("FB", meta_ts) == 0);
    CHECK(sec_master.FindInstrument("META", fb_ts) == 0);

    const std::int64_t goog_before_ts = DayNs(2014, 4, 2);
    const std::int64_t goog_after_ts = DayNs(2014, 4, 3);
    const std::int64_t goog_before_id = sec_master.FindInstrument("GOOG", goog_before_ts);
    const std::int64_t goog_after_id = sec_master.FindInstrument("GOOG", goog_after_ts);
    CHECK(goog_before_id == goog_a.instrument_id && goog_after_id == goog_c.instrument_id);
    CHECK(goog_before_id != goog_after_id);

    nq::FeatureCatalog catalog;
    catalog.LoadPlugin(NQ_OHLCV_TEST_FEATURES_PATH, "test");
    catalog.AddSampler(nq::SamplerSpec::Events("each", 1));

    const fs::path pq_dir = tmp / "pit_pq";
    {
        nq::WriterEngine writer(std::make_unique<nq::ParquetWriter>(catalog, pq_dir), 16);
        nq::PipelineTable<nq_ohlcv> table(catalog, sec_master, {}, &writer);
        table.Apply(Ohlcv(fb_ts, fb_id, 190, 195, 189, 194, 10));
        table.Apply(Ohlcv(meta_ts, meta_id, 195, 200, 193, 198, 20));
        table.Apply(Ohlcv(goog_before_ts, goog_before_id, 500, 510, 495, 505, 30));
        table.Apply(Ohlcv(goog_after_ts, goog_after_id, 506, 515, 502, 512, 40));
        table.Close();

        CHECK(table.InstrumentCount() == 3);
        CHECK(table.FindSlot(fb_id) == nq::Slot{0});
        CHECK(table.FindSlot(meta_id) == nq::Slot{0});
        CHECK(table.FindSlot(goog_before_id) == nq::Slot{1});
        CHECK(table.FindSlot(goog_after_id) == nq::Slot{2});
        CHECK(writer.Finish().empty());
    }

    const ParquetFile pq = ReadParquet(pq_dir / "each.parquet");
    CHECK(pq.table->num_rows() == 4);
    CHECK(ValueAt<arrow::Int64Scalar>(*pq.table, "instrument_id", 0) == meta.instrument_id);
    CHECK(ValueAt<arrow::Int64Scalar>(*pq.table, "instrument_id", 1) == meta.instrument_id);
    CHECK(StringAt(*pq.table, "symbol", 0) == "META" && StringAt(*pq.table, "symbol", 1) == "META");
    CHECK(ValueAt<arrow::Int64Scalar>(*pq.table, "instrument_id", 2) == goog_a.instrument_id);
    CHECK(StringAt(*pq.table, "symbol", 2) == "GOOGL");
    CHECK(ValueAt<arrow::Int64Scalar>(*pq.table, "instrument_id", 3) == goog_c.instrument_id);
    CHECK(StringAt(*pq.table, "symbol", 3) == "GOOG");

    const fs::path csv_dir = tmp / "pit_csv";
    nq::PipelineTable<nq_ohlcv> csv_table(catalog, sec_master);
    csv_table.Apply(Ohlcv(fb_ts, fb_id, 190, 195, 189, 194, 10));
    csv_table.Apply(Ohlcv(meta_ts, meta_id, 195, 200, 193, 198, 20));
    csv_table.Close();
    const auto csv_files = nq::WriteCsv(csv_table, csv_dir);
    CHECK(csv_files.size() == 1);
    std::ifstream in(csv_files[0]);
    std::vector<std::string> lines;
    for (std::string line; std::getline(in, line);) lines.push_back(line);
    CHECK(lines.size() == 3);
    CHECK(lines[0] == "instrument_id,symbol,ts,test.close,test.range,test.volume,test.count");
    CHECK(lines[1].rfind(std::to_string(meta.instrument_id) + ",META,", 0) == 0);
    CHECK(lines[2].rfind(std::to_string(meta.instrument_id) + ",META,", 0) == 0);
    return 0;
}

static int TestIdleBars() {
    nq::FeatureCatalog catalog;
    catalog.LoadPlugin(NQ_MBO_TEST_FEATURES_PATH, "test");
    catalog.AddSampler(nq::SamplerSpec::Time("1s", kSec));
    catalog.AddSampler(nq::SamplerSpec::Time("1s_fill", kSec, true));

    const nq::SecMaster sec_master = MakeTwoInstruments();
    nq::PipelineTable<nq_mbo> table(catalog, sec_master, {.expected_orders = 16});
    table.Apply(Add(Sec(0.5), 2, 1, NQ_BID, P(50.00), Q(1)));
    table.Apply(Add(Sec(0.6), 1, 1, NQ_BID, P(100.00), Q(1)));
    table.Apply(Add(Sec(1.5), 1, 2, NQ_BID, P(100.00), Q(1)));
    table.Apply(Add(Sec(2.5), 1, 3, NQ_BID, P(100.00), Q(1)));
    table.Apply(Add(Sec(3.5), 1, 4, NQ_BID, P(100.00), Q(1)));
    table.Apply(Add(Sec(3.7), 2, 2, NQ_BID, P(50.00), Q(1)));
    table.Apply(Add(Sec(4.5), 1, 5, NQ_BID, P(100.00), Q(1)));
    table.Close();

    const nq::RowBuffer& a = table.Find(1)->Engine().GetSampler(0).Rows();
    const nq::RowBuffer& b = table.Find(2)->Engine().GetSampler(0).Rows();
    const nq::RowBuffer& b_fill = table.Find(2)->Engine().GetSampler(1).Rows();
    CHECK(a.RowCount() == 5 && a.Ts(0) == kSec && a.Ts(4) == 5 * kSec);
    CHECK(b.RowCount() == 2 && b.Ts(0) == kSec && b.Ts(1) == 4 * kSec);
    CHECK(b_fill.RowCount() == 5 && b_fill.Ts(1) == 2 * kSec && b_fill.Ts(4) == 5 * kSec);
    return 0;
}

static int TestQueueDrain() {
    nq::FeatureCatalog catalog;
    catalog.LoadPlugin(NQ_MBO_TEST_FEATURES_PATH, "test");
    catalog.AddSampler(nq::SamplerSpec::Time("1s", kSec));
    const nq::SecMaster sec_master = MakeTwoInstruments();
    nq::PipelineTable<nq_mbo> table(catalog, sec_master, {.expected_orders = 16});

    nlib::single_queue<nq_mbo> q(64);
    CHECK(q.try_push(Add(Sec(0.1), 1, 1, NQ_BID, P(10), Q(1))));
    CHECK(q.try_push(Add(Sec(0.2), 1, 2, NQ_ASK, P(11), Q(1))));
    CHECK(q.try_push(Trade(Sec(1.1), 1, 2, NQ_ASK, P(11), Q(1))));
    CHECK(table.Consume(q) == 3 && q.empty());
    const nq::Pipeline<nq_mbo>& pipe = *table.Find(1);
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

    const nq::SecMaster sec_master = MakeSyntheticSecMaster(3);
    nq::host::AdapterPlugin adapter(NQ_SYNTHETIC_ADAPTER_PATH);
    nq::ParamsBuilder pb;
    pb.Set("count", "1000").Set("instruments", "3");
    nq::Session<nq_mbo> session(catalog, sec_master, adapter, *pb.Build(), nullptr, 8);
    std::atomic<bool> stop{false};
    const nq::RunResult r = session.Run(stop);
    CHECK(!r.interrupted && r.adapter_status == 0 && r.consumed == 1000);
    const nq::PipelineTable<nq_mbo>& m = session.Pipelines();
    CHECK(m.InstrumentCount() == 3 && m.Stats().events == 1000);
    CHECK(m.Find(1)->Engine().GetInstrument().symbol == "SYN1" && m.Find(3)->Engine().GetInstrument().symbol == "SYN3");
    CHECK(m.Find(1)->Book().OrderCount() == 334 && m.Find(2)->Book().OrderCount() == 333);
    CHECK(m.Find(1)->Engine().GetSampler(0).Rows().RowCount() == 34);
    CHECK(m.Find(2)->Engine().GetSampler(0).Rows().RowCount() == 34 && m.Find(3)->Engine().GetSampler(0).Rows().RowCount() == 34);
    CHECK(m.SlotAt(*m.FindSlot(2)).stats.events == 333);

    nq::ParamsBuilder endless;
    endless.Set("count", "1").Set("endless", "true");
    nq::Session<nq_mbo> forever(catalog, sec_master, adapter, *endless.Build(), nullptr, 8);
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
    if (int r = TestSecMaster(tmp)) return r;
    if (int r = TestMarket()) return r;
    if (int r = TestLargeSparseIdsAllocateDenseSlots()) return r;
    if (int r = TestPointInTimeRenameAndReuse(tmp)) return r;
    if (int r = TestIdleBars()) return r;
    if (int r = TestQueueDrain()) return r;
    if (int r = TestSession()) return r;
    fs::remove_all(tmp);
    std::printf("ok\n");
    return 0;
}
