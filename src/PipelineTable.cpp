#include <PipelineTable.h>

#include <stdexcept>
#include <string>
#include <utility>

namespace nq {

template <class Record>
PipelineTable<Record>::PipelineTable(const FeatureCatalog& catalog, const SecMaster& sec_master,
                                     PipelineOptions<Record> options, RowSink* sink)
    : catalog_(&catalog), sec_master_(&sec_master), options_(options), sink_(sink) {
    crosses_.reserve(catalog.Crosses().size());
    for (std::size_t i = 0; i < catalog.Crosses().size(); ++i) {
        crosses_.emplace_back(catalog.Crosses()[i], catalog.CrossTable(i), sink, cross_epoch_);
    }
}

template <class Record>
Slot PipelineTable<Record>::Resolve(std::int64_t instrument_id) {
    if (const auto it = id_to_slot_.find(instrument_id); it != id_to_slot_.end()) {
        return it->second;
    }

    std::optional<Instrument> spec = sec_master_->Describe(instrument_id);
    if (!spec) {
        throw std::runtime_error("unknown instrument_id " + std::to_string(instrument_id) + " for venue " +
                                 std::string(sec_master_->Venue()));
    }

    const Slot slot{static_cast<std::uint32_t>(slots_.size())};
    auto pipeline = std::make_unique<Pipeline<Record>>(*catalog_, slot, std::move(*spec), options_, sink_);
    FeatureEngine* engine = &pipeline->Engine();
    engine->WatchCross(cross_epoch_);
    const Slot inserted = slots_.emplace_back(Entry{std::move(pipeline), {}});
    id_to_slot_.try_emplace(std::int64_t{instrument_id}, inserted);
    engines_.push_back(engine);
    for (CrossStage& c : crosses_) c.Attach(inserted, engines_);
    return inserted;
}

template <class Record>
void PipelineTable<Record>::Warmup(const nq_ohlcv& bar) {
    const Slot slot = Resolve(bar.instrument);
    slots_[slot].pipeline->Engine().OnWarmup(bar);
    ++stats_.warmup_bars;
}

template <class Record>
void PipelineTable<Record>::FinishWarmup() {
    for (FeatureEngine* engine : engines_) engine->FinishWarmup();
}

template <class Record>
void PipelineTable<Record>::Apply(const Record& record) {
    const Slot slot = Resolve(record.instrument);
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
std::optional<Slot> PipelineTable<Record>::FindSlot(std::int64_t instrument_id) const noexcept {
    const auto it = id_to_slot_.find(instrument_id);
    return it == id_to_slot_.end() ? std::nullopt : std::optional{it->second};
}

template <class Record>
Pipeline<Record>* PipelineTable<Record>::Find(std::int64_t instrument_id) noexcept {
    const auto slot = FindSlot(instrument_id);
    return slot ? slots_[*slot].pipeline.get() : nullptr;
}

template <class Record>
const Pipeline<Record>* PipelineTable<Record>::Find(std::int64_t instrument_id) const noexcept {
    const auto slot = FindSlot(instrument_id);
    return slot ? slots_[*slot].pipeline.get() : nullptr;
}

template class PipelineTable<nq_mbo>;
template class PipelineTable<nq_ohlcv>;

}  // namespace nq
