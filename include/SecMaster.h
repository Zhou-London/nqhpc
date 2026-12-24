#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string_view>

#include <nq/adapter_abi.h>
#include <nq/db/secmaster/instruments.h>
#include <nq/instrument.hpp>

namespace nq {

class SecMaster {
public:
    static SecMaster Open(const std::filesystem::path& path, std::string_view venue,
                          std::optional<db::secmaster::day_range> days = std::nullopt,
                          std::string_view symbol_source = db::secmaster::venue_symbol_source);

    static SecMaster Load(db::sqlite::database& database, std::string_view venue,
                          std::optional<db::secmaster::day_range> days = std::nullopt,
                          std::string_view symbol_source = db::secmaster::venue_symbol_source);

    std::string_view Venue() const noexcept { return instruments_.venue_code(); }
    std::size_t Size() const noexcept { return instruments_.size(); }

    std::int64_t FindInstrument(const char* symbol, std::int64_t ts_ns) const noexcept;
    nq_instrument_lookup LookupView() const noexcept;
    std::optional<Instrument> Describe(std::int64_t instrument_id) const;

private:
    explicit SecMaster(db::secmaster::venue_instruments instruments) noexcept;
    static std::int64_t FindThunk(const void* ctx, const char* symbol, std::int64_t ts_ns) noexcept;

    db::secmaster::venue_instruments instruments_;
};

}  // namespace nq
