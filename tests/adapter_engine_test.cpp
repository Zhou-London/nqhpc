#include <set>
#include <thread>

#include <nq/adapter_host.hpp>
#include <nq/params.hpp>

#include <Adapter/AdapterEngine.h>

#include "support.hpp"
#include "test_secmaster.hpp"

using namespace nqtest;

static int TestAdapterEngine() {
    const nq::SecMaster sec_master = MakeSyntheticSecMaster(3);
    const nq_instrument_lookup lookup = sec_master.LookupView();

    nq::host::AdapterPlugin plugin(NQ_SYNTHETIC_ADAPTER_PATH);
    nq::ParamsBuilder pb;
    pb.Set("count", "100").Set("instruments", "3").Set("again_every", "7");
    nq::AdapterEngine<nq_mbo> engine(plugin.Create(*pb.Build(), &lookup), 4);
    CHECK(engine.Queue().capacity() == 4);

    engine.Start();
    while (engine.Stalls() == 0) std::this_thread::yield();
    CHECK(engine.Queue().size() == 4);

    std::uint64_t got = 0;
    std::uint64_t last = 0;
    std::set<std::int64_t> seen_ids;
    bool ok = true;
    for (;;) {
        auto m = engine.Queue().try_pop();
        if (m) {
            ++got;
            ok = ok && m->id == last + 1 && m->action == NQ_ADD;
            last = m->id;
            seen_ids.insert(m->instrument);
            continue;
        }
        if (engine.Ended() && engine.Queue().empty()) break;
        std::this_thread::yield();
    }
    CHECK(ok && got == 100 && engine.Stalls() >= 1 && engine.Status() == 0);
    CHECK((seen_ids == std::set<std::int64_t>{1, 2, 3}));
    engine.Stop();

    nq::ParamsBuilder endless;
    endless.Set("count", "1").Set("endless", "true");
    nq::AdapterEngine<nq_mbo> blocked(plugin.Create(*endless.Build(), &lookup), 1);
    blocked.Start();
    while (blocked.Stalls() == 0) std::this_thread::yield();
    CHECK(blocked.Queue().size() == 1 && !blocked.Ended());
    blocked.Stop();
    CHECK(blocked.Queue().size() == 1 && !blocked.Ended());

    const nq::SecMaster empty = TestSecMasterBuilder("EMPTY").Build();
    const nq_instrument_lookup empty_lookup = empty.LookupView();
    CHECK(Throws<nq::host::PluginInitError>([&] { plugin.Create(*pb.Build(), &empty_lookup); }));
    return 0;
}

int main() {
    if (int r = TestAdapterEngine()) return r;
    std::printf("ok\n");
    return 0;
}
