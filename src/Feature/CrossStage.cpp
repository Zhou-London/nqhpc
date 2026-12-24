#include <Feature/CrossStage.h>

#include <utility>

namespace nq {

namespace {

double* Gather(double* dst, const double* column, std::span<const std::uint32_t> rows) noexcept {
    for (const std::uint32_t row : rows) *dst++ = column[row];
    return dst;
}

}  // namespace

CrossStage::CrossStage(const CrossTemplate& cross, std::uint32_t table, RowSink* sink, std::uint64_t& epoch)
    : cross_(&cross),
      op_(cross.spec.make()),
      panel_(cross.inputs.size(), cross.spec.outputs.size()),
      sink_(sink),
      table_(table),
      clock_(cross.spec.bars),
      epoch_(&epoch) {}

void CrossStage::Attach(Slot slot, Engines engines) {
    const std::uint32_t bound_rows = panel_.RowCount();
    const std::uint32_t bound_stride = panel_.Stride();
    panel_.Ensure(slot.value() + 1);
    if (cross_->plugin) Bind(panel_.Stride() == bound_stride ? bound_rows : 0, engines);
}

void CrossStage::Bind(std::uint32_t first, Engines engines) {
    const double* out = panel_.Out(0);
    for (std::uint32_t row = first; row < panel_.RowCount(); ++row) {
        engines[row]->BindCross(*cross_->plugin, out + row, panel_.Stride());
    }
}

void CrossStage::Fire(std::int64_t at, Engines engines) {
    const std::vector<std::size_t>& inputs = cross_->inputs;
    for (const std::uint32_t row : panel_.Changed()) {
        const std::span<const double> values = engines[row]->ReadAll();
        for (std::size_t c = 0; c < inputs.size(); ++c) panel_.In(c)[row] = values[inputs[c]];
        panel_.MarkValid(row);
    }
    const nq_cross_panel panel = panel_.View(at);
    op_->Apply(CrossView(&panel));
    if (cross_->plugin) ++*epoch_;
    Emit(at);
    panel_.ClearChanged();
    ++fires_;
}

void CrossStage::Emit(std::int64_t at) {
    const std::span<const std::uint32_t> rows = clock_.FillsGaps() ? panel_.ValidRows() : panel_.Changed();
    if (rows.empty()) return;

    FeatureBlock block = sink_ ? sink_->Acquire(table_) : FeatureBlock{};
    block.table = table_;
    block.ts = at;
    block.slots.resize(rows.size());
    block.values.resize(rows.size() * Ncol());
    for (std::size_t r = 0; r < rows.size(); ++r) block.slots[r] = Slot{rows[r]};

    double* dst = block.values.data();
    for (std::size_t c = 0; c < panel_.Nin(); ++c) dst = Gather(dst, panel_.In(c), rows);
    for (std::size_t c = 0; c < panel_.Nout(); ++c) dst = Gather(dst, panel_.Out(c), rows);

    if (sink_) sink_->Push(std::move(block));
    else blocks_.push_back(std::move(block));
}

}  // namespace nq
