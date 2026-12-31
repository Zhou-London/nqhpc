#include <set>
#include <thread>

#include <nq/adapter_host.hpp>
#include <nq/params.hpp>

#include <Adapter/AdapterEngine.h>
#include <SymbolTable.h>

#include "support.hpp"

using namespace nqtest;

static int TestAdapterEngine() {
    nq::SymbolTable symbols;
    const nq_symbol_index view = symbols.View();

    nq::host::AdapterPlugin plugin(NQ_SYNTHETIC_ADAPTER_PATH);
    nq::ParamsBuilder pb;
    pb.Set("count", "100").Set("symbols", "3").Set("again_every", "7");
    nq::AdapterEngine<nq_mbo> engine(plugin.Create(*pb.Build(), &view), 4);
    CHECK(engine.Queue().capacity() == 4);

    engine.Start();
    while (engine.Stalls() == 0) std::this_thread::yield();
    CHECK(engine.Queue().size() == 4);

    std::uint64_t got = 0;
    std::uint64_t last = 0;
    std::set<std::uint32_t> seen_indices;
    bool ok = true;
    for (;;) {
        auto m = engine.Queue().try_pop();
        if (m) {
            ++got;
            ok = ok && m->id == last + 1 && m->action == NQ_ADD;
            last = m->id;
            seen_indices.insert(m->symbol_index);
            continue;
        }
        if (engine.Ended() && engine.Queue().empty()) break;
        std::this_thread::yield();
    }
    CHECK(ok && got == 100 && engine.Stalls() >= 1 && engine.Status() == 0);
    CHECK((seen_indices == std::set<std::uint32_t>{0, 1, 2}));
    CHECK(symbols.Size() == 3 && symbols.Symbol(0) == "SYN1" && symbols.Symbol(2) == "SYN3");
    engine.Stop();

    nq::ParamsBuilder endless;
    endless.Set("count", "1").Set("endless", "true");
    nq::AdapterEngine<nq_mbo> blocked(plugin.Create(*endless.Build(), &view), 1);
    blocked.Start();
    while (blocked.Stalls() == 0) std::this_thread::yield();
    CHECK(blocked.Queue().size() == 1 && !blocked.Ended());
    blocked.Stop();
    CHECK(blocked.Queue().size() == 1 && !blocked.Ended());

    CHECK(Throws<nq::host::PluginInitError>([&] { plugin.Create(*pb.Build(), nullptr); }));
    return 0;
}

int main() {
    if (int r = TestAdapterEngine()) return r;
    std::printf("ok\n");
    return 0;
}
