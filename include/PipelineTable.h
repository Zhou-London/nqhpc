#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <vector>

#include <nlib/single_queue.h>
#include <nlib/typed_vector.h>

#include <Clock/TimerWheel.h>
#include <Feature/CrossStage.h>
#include <Feature/FeatureCatalog.h>
#include <Pipeline.h>
#include <Slot.h>
#include <SymbolTable.h>

namespace nq {

struct EventStats {
    std::uint64_t events = 0;
    std::uint64_t ts_regressions = 0;
    std::int64_t first_ts = 0;
    std::int64_t last_ts = 0;

    void Observe(std::int64_t ts) noexcept {
        if (events == 0) first_ts = ts;
        else if (ts < last_ts) ++ts_regressions;
        last_ts = ts;
        ++events;
    }
};

struct FeedStats : EventStats {
    std::uint64_t warmup_bars = 0;
};

template <class Record>
class PipelineTable {
public:
    struct Entry {
        std::unique_ptr<Pipeline<Record>> pipeline;
        EventStats stats;
    };

    PipelineTable(const FeatureCatalog& catalog, const SymbolTable& symbols,
                  PipelineOptions<Record> options = {}, RowSink* sink = nullptr);

    PipelineTable(const PipelineTable&) = delete;
    PipelineTable& operator=(const PipelineTable&) = delete;

    void Warmup(const nq_ohlcv& bar);
    void FinishWarmup();
    void Apply(const Record& record);
    std::size_t Consume(nlib::single_queue<Record>& q, std::size_t max = std::numeric_limits<std::size_t>::max());
    void Close();

    std::optional<Slot> FindSlot(std::uint32_t symbol_index) const noexcept;
    Pipeline<Record>* Find(std::uint32_t symbol_index) noexcept;
    const Pipeline<Record>* Find(std::uint32_t symbol_index) const noexcept;
    const Entry& SlotAt(Slot slot) const noexcept { return slots_[slot]; }

    template <class Visit>
    void ForEachSymbol(Visit&& visit) const {
        for (const Entry& entry : slots_) visit(entry);
    }

    const std::vector<CrossStage>& Crosses() const noexcept { return crosses_; }
    std::size_t SymbolCount() const noexcept { return slots_.size(); }
    const FeatureCatalog& Catalog() const noexcept { return *catalog_; }
    const FeedStats& Stats() const noexcept { return stats_; }

private:
    static constexpr Slot kUnassigned{NQ_INVALID_INDEX};

    Slot Resolve(std::uint32_t symbol_index);

    const FeatureCatalog* catalog_;
    const SymbolTable* symbols_;
    PipelineOptions<Record> options_;
    RowSink* sink_;
    std::vector<Slot> index_to_slot_;
    nlib::typed_vector<Slot, Entry> slots_;
    std::vector<FeatureEngine*> engines_;
    std::vector<CrossStage> crosses_;
    std::uint64_t cross_epoch_ = 0;
    TimerWheel timers_;
    FeedStats stats_;
};

}  // namespace nq
