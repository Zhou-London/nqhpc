#include <cstdint>
#include <stdexcept>

#include <nq/adapter.hpp>

namespace nqtest {

class FlakyWarmup : public nq::AdapterBase {
public:
    static constexpr const char* kName = "flaky_warmup";

    explicit FlakyWarmup(const nq::Params& p, nq::SymbolIndex symbols)
        : stalls_(p.GetBool("stall", false)), symbol_index_(symbols.ToIndex("FLAKY")) {
        if (symbol_index_ == NQ_INVALID_INDEX) throw std::runtime_error("flaky_warmup: symbol index is required");
    }

    nq::Next Warmup(nq::Ohlcv& out) {
        if (stalls_) return nq::Next::Again;
        switch (calls_++) {
            case 0: return nq::Next::Again;
            case 1:
                out = nq::Ohlcv{-1, 100, 102, 99, 101, 1.0, symbol_index_};
                return nq::Next::Event;
            default: return nq::Next::Error;
        }
    }

    nq::Next Next(nq::Mbo&) { return nq::Next::End; }

private:
    bool stalls_;
    std::uint32_t symbol_index_;
    int calls_ = 0;
};

}  // namespace nqtest

NQ_ADAPTER(nqtest::FlakyWarmup)
