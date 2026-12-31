#include <cstdint>
#include <cstdio>
#include <limits>
#include <stdexcept>
#include <string>
#include <vector>

#include <nq/adapter.hpp>

namespace nq_synthetic {

class Synthetic : public nq::AdapterBase {
public:
    static constexpr const char* kName = "synthetic";
    static constexpr nq::Provides kProvides = nq::Provides::MBO;
    static constexpr std::int64_t kNever = std::numeric_limits<std::int64_t>::max();

    explicit Synthetic(const nq::Params& p, nq::SymbolIndex symbols)
        : end_after_(p.GetBool("endless", false) ? kNever : p.RequireInt("count")),
          again_every_(p.GetInt("again_every", 0)),
          fail_after_(p.GetInt("fail_after", kNever)),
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

    nq::Next Next(nq::Mbo& m) {
        if (next_ >= fail_after_) return nq::Next::Error;
        if (next_ >= end_after_) return nq::Next::End;
        if (again_every_ > 0 && ++calls_ % again_every_ == 0) return nq::Next::Again;
        const std::int64_t i = next_++;
        m.ts = start_ts_ + i + 1;
        m.id = static_cast<std::uint64_t>(i + 1);
        m.price = 1000 + i;
        m.qty = 1;
        m.symbol_index = indices_[static_cast<std::size_t>(i) % indices_.size()];
        m.side = i % 2 ? nq::Side::Ask : nq::Side::Bid;
        m.action = nq::Action::Add;
        return nq::Next::Event;
    }

    nq::Next Warmup(nq::Ohlcv& out) {
        if (warmed_ >= warmup_bars_) return nq::Next::End;
        const std::int64_t i = warmed_++;
        out.ts = start_ts_ + i - warmup_bars_;
        out.open = (100 + i) * price_scale_;
        out.high = out.open + 2 * price_scale_;
        out.low = out.open - price_scale_;
        out.close = out.open + price_scale_;
        out.volume = 1.0;
        out.symbol_index = indices_[static_cast<std::size_t>(i) % indices_.size()];
        return nq::Next::Event;
    }

private:
    [[noreturn]] static void Fail(const std::string& reason) {
        std::fprintf(stderr, "%s: %s\n", kName, reason.c_str());
        throw std::runtime_error(reason);
    }

    std::int64_t end_after_;
    std::int64_t again_every_;
    std::int64_t fail_after_;
    std::int64_t warmup_bars_;
    std::int64_t start_ts_;
    std::int64_t price_scale_;
    std::int64_t warmed_ = 0;
    std::int64_t next_ = 0;
    std::int64_t calls_ = 0;
    std::vector<std::uint32_t> indices_;
};

}  // namespace nq_synthetic

NQ_ADAPTER(nq_synthetic::Synthetic)
