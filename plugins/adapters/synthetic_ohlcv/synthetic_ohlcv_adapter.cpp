#include <cstdint>
#include <cstdio>
#include <stdexcept>
#include <string>
#include <vector>

#include <nq/adapter.hpp>

namespace nq_synthetic {

class SyntheticOhlcv : public nq::AdapterBase {
public:
    static constexpr const char* kName = "synthetic_ohlcv";
    static constexpr std::int64_t kMinuteNs = 60'000'000'000;

    explicit SyntheticOhlcv(const nq::Params& p, nq::SymbolIndex symbols)
        : count_(p.RequireInt("count")),
          period_ns_(p.GetInt("period_ns", kMinuteNs)),
          warmup_bars_(p.GetInt("warmup", 0)),
          start_ts_(p.GetInt("start_ts", 0)),
          price_scale_(p.PriceScale()) {
        if (!symbols) Fail("symbol index is required");
        const std::int64_t requested = p.GetInt("symbols", 1);
        if (requested < 1) Fail("symbols must be at least 1");
        indices_.reserve(static_cast<std::size_t>(requested));
        for (std::int64_t i = 0; i < requested; ++i) {
            const std::string sym = "SYN" + std::to_string(i + 1);
            const std::uint32_t index = symbols.ToIndex(sym.c_str());
            if (index == NQ_INVALID_INDEX) Fail("failed to index symbol " + sym);
            indices_.push_back(index);
        }
    }

    nq::Next Warmup(nq::Ohlcv& out) { return next_ < warmup_bars_ ? Emit(out) : nq::Next::End; }

    nq::Next Next(nq::Ohlcv& out) { return next_ < count_ ? Emit(out) : nq::Next::End; }

private:
    [[noreturn]] static void Fail(const std::string& reason) {
        std::fprintf(stderr, "%s: %s\n", kName, reason.c_str());
        throw std::runtime_error(reason);
    }

    nq::Next Emit(nq::Ohlcv& out) noexcept {
        const std::int64_t i = next_++;
        const auto count = static_cast<std::int64_t>(indices_.size());
        const std::int64_t period_index = i / count;
        const std::int64_t offset = i % count;
        out.ts = start_ts_ + period_index * period_ns_;
        out.open = (100 + period_index) * price_scale_;
        out.high = out.open + 2 * price_scale_;
        out.low = out.open - price_scale_;
        out.close = out.open + price_scale_;
        out.volume = 1.0 + static_cast<double>(offset);
        out.symbol_index = indices_[static_cast<std::size_t>(offset)];
        return nq::Next::Event;
    }

    std::int64_t count_;
    std::int64_t period_ns_;
    std::int64_t warmup_bars_;
    std::int64_t start_ts_;
    std::int64_t price_scale_;
    std::int64_t next_ = 0;
    std::vector<std::uint32_t> indices_;
};

}  // namespace nq_synthetic

NQ_OHLCV_ADAPTER(nq_synthetic::SyntheticOhlcv)
