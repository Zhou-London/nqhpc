#include <SecMaster.h>

#include <algorithm>
#include <chrono>
#include <limits>
#include <utility>

#include <nq/abi.h>
#include <nq/db.h>

namespace nq {

namespace {

constexpr std::int64_t kPriceScaleRatio = NQ_PRICE_SCALE / db::nanos_per_unit;
constexpr std::int64_t kQtyScaleDivisor = db::nanos_per_unit / NQ_QTY_SCALE;
constexpr std::int64_t kMaxRawTick = std::numeric_limits<std::int64_t>::max() / kPriceScaleRatio;
static_assert(NQ_PRICE_SCALE % db::nanos_per_unit == 0);
static_assert(db::nanos_per_unit % NQ_QTY_SCALE == 0);

}  // namespace

SecMaster::SecMaster(db::secmaster::venue_instruments instruments) noexcept : instruments_(std::move(instruments)) {}

SecMaster SecMaster::Open(const std::filesystem::path& path, std::string_view venue,
                          std::optional<db::secmaster::day_range> days, std::string_view symbol_source) {
    return SecMaster(db::open_venue_instruments(path, venue, days, symbol_source));
}

SecMaster SecMaster::Load(db::sqlite::database& database, std::string_view venue,
                          std::optional<db::secmaster::day_range> days, std::string_view symbol_source) {
    return SecMaster(db::secmaster::venue_instruments::load(database, venue, days, symbol_source));
}

std::int64_t SecMaster::FindInstrument(const char* symbol, std::int64_t ts_ns) const noexcept {
    if (!symbol || *symbol == '\0') return 0;
    const auto day = std::chrono::floor<std::chrono::days>(
        std::chrono::sys_time<std::chrono::nanoseconds>(std::chrono::nanoseconds{ts_ns}));
    const std::optional<db::instrument_id> id = instruments_.find_instrument(symbol, day);
    return id ? id->value() : 0;
}

std::int64_t SecMaster::FindThunk(const void* ctx, const char* symbol, std::int64_t ts_ns) noexcept {
    return static_cast<const SecMaster*>(ctx)->FindInstrument(symbol, ts_ns);
}

nq_instrument_lookup SecMaster::LookupView() const noexcept {
    return nq_instrument_lookup{this, &FindThunk};
}

std::optional<Instrument> SecMaster::Describe(std::int64_t instrument_id) const {
    const db::venue_instrument* info = instruments_.find(db::instrument_id{instrument_id});
    if (!info) return std::nullopt;
    const std::int64_t raw_tick = std::clamp<std::int64_t>(info->tick_size.value(), 0, kMaxRawTick);
    const std::int64_t tick_size = std::max<std::int64_t>(1, raw_tick * kPriceScaleRatio);
    const std::int64_t lot_size = std::max<std::int64_t>(1, info->lot_size.value() / kQtyScaleDivisor);
    return Instrument{info->id.value(), info->symbol, tick_size, lot_size};
}

}  // namespace nq
