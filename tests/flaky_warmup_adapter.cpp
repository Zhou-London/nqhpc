#include <cstdint>
#include <stdexcept>

#include <nq/adapter.hpp>

namespace nqtest {

class FlakyWarmup : public nq::AdapterBase {
public:
    static constexpr const char* kName = "flaky_warmup";

    explicit FlakyWarmup(const nq::Params& p, nq::InstrumentLookup lookup)
        : stalls_(p.GetBool("stall", false)), id_(lookup.Find("FLAKY", 0)) {
        if (id_ == 0) throw std::runtime_error("flaky_warmup: FLAKY not found in security master");
    }

    nq::Next Warmup(nq::Ohlcv& out) {
        if (stalls_) return nq::Next::Again;
        switch (calls_++) {
            case 0: return nq::Next::Again;
            case 1:
                out = nq::Ohlcv{-1, 100, 102, 99, 101, 1.0, id_};
                return nq::Next::Event;
            default: return nq::Next::Error;
        }
    }

    nq::Next Next(nq::Mbo&) { return nq::Next::End; }

private:
    bool stalls_;
    std::int64_t id_;
    int calls_ = 0;
};

}  // namespace nqtest

NQ_ADAPTER(nqtest::FlakyWarmup)
