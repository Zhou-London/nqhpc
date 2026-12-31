#include <PipelineTable.h>

#include <stdexcept>
#include <string>
#include <utility>

namespace nq {

template <class Record>
PipelineTable<Record>::PipelineTable(const FeatureCatalog& catalog, const SymbolTable& symbols,
                                     PipelineOptions<Record> options, RowSink* sink)
    : catalog_(&catalog), symbols_(&symbols), options_(options), sink_(sink) {
    crosses_.reserve(catalog.Crosses().size());
    for (std::size_t i = 0; i < catalog.Crosses().size(); ++i) {
        crosses_.emplace_back(catalog.Crosses()[i], catalog.CrossTable(i), sink, cross_epoch_);
    }
}

template <class Record>
Slot PipelineTable<Record>::Resolve(std::uint32_t symbol_index) {
    if (symbol_index < index_to_slot_.size() && index_to_slot_[symbol_index] != kUnassigned) {
        return index_to_slot_[symbol_index];
    }

    std::optional<std::string> symbol = symbols_->Symbol(symbol_index);
    if (!symbol) {
        throw std::runtime_error("unknown symbol_index " + std::to_string(symbol_index));
    }

    const Slot slot{static_cast<std::uint32_t>(slots_.size())};
    auto pipeline = std::make_unique<Pipeline<Record>>(*catalog_, slot, std::move(*symbol), options_, sink_);
    FeatureEngine* engine = &pipeline->Engine();
    engine->WatchCross(cross_epoch_);
    const Slot inserted = slots_.emplace_back(Entry{std::move(pipeline), {}});
    if (symbol_index >= index_to_slot_.size()) {
        index_to_slot_.resize(static_cast<std::size_t>(symbol_index) + 1, kUnassigned);
    }
    index_to_slot_[symbol_index] = inserted;
    engines_.push_back(engine);
    for (CrossStage& c : crosses_) c.Attach(inserted, engines_);
    return inserted;
}

template <class Record>
void PipelineTable<Record>::Warmup(const nq_ohlcv& bar) {
    const Slot slot = Resolve(bar.symbol_index);
    slots_[slot].pipeline->Engine().OnWarmup(bar);
    ++stats_.warmup_bars;
}

template <class Record>
void PipelineTable<Record>::FinishWarmup() {
    for (FeatureEngine* engine : engines_) engine->FinishWarmup();
}

template <class Record>
void PipelineTable<Record>::Apply(const Record& record) {
    const Slot slot = Resolve(record.symbol_index);
    Entry& e = slots_[slot];

    stats_.Observe(record.ts);
    e.stats.Observe(record.ts);

    for (CrossStage& c : crosses_) c.Advance(record.ts, engines_);
    timers_.AdvanceTo(record.ts, [&](std::uint32_t key) {
        FeatureEngine& woken = *engines_[key];
        woken.Advance(record.ts);
        timers_.WakeBy(key, woken.Due());
    });
    FeatureEngine& engine = e.pipeline->Engine();
    engine.Advance(record.ts);
    e.pipeline->Apply(record);
    timers_.WakeBy(slot.value(), engine.Due());
    for (CrossStage& c : crosses_) c.Touch(slot);
}

template <class Record>
void PipelineTable<Record>::Close() {
    for (CrossStage& c : crosses_) c.Close(engines_);
    for (FeatureEngine* engine : engines_) engine->Close();
}

template <class Record>
std::size_t PipelineTable<Record>::Consume(nlib::single_queue<Record>& q, std::size_t max) {
    std::size_t n = 0;
    while (n < max) {
        auto record = q.try_pop();
        if (!record) break;
        Apply(*record);
        ++n;
    }
    return n;
}

template <class Record>
std::optional<Slot> PipelineTable<Record>::FindSlot(std::uint32_t symbol_index) const noexcept {
    if (symbol_index >= index_to_slot_.size() || index_to_slot_[symbol_index] == kUnassigned) {
        return std::nullopt;
    }
    return index_to_slot_[symbol_index];
}

template <class Record>
Pipeline<Record>* PipelineTable<Record>::Find(std::uint32_t symbol_index) noexcept {
    const auto slot = FindSlot(symbol_index);
    return slot ? slots_[*slot].pipeline.get() : nullptr;
}

template <class Record>
const Pipeline<Record>* PipelineTable<Record>::Find(std::uint32_t symbol_index) const noexcept {
    const auto slot = FindSlot(symbol_index);
    return slot ? slots_[*slot].pipeline.get() : nullptr;
}

template class PipelineTable<nq_mbo>;
template class PipelineTable<nq_ohlcv>;

}  // namespace nq
