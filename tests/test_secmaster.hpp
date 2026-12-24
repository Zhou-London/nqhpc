#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>

#include <nq/db.h>
#include <nq/db/secmaster/writer.h>

#include <SecMaster.h>

namespace nqtest {

inline constexpr std::chrono::sys_days kEpochDay{std::chrono::year{1970} / std::chrono::January / 1};

inline std::chrono::sys_days Day(int year, unsigned month, unsigned day) {
    return std::chrono::sys_days{std::chrono::year{year} / std::chrono::month{month} / std::chrono::day{day}};
}

inline std::int64_t DayNs(int year, unsigned month, unsigned day) {
    using namespace std::chrono;
    return duration_cast<nanoseconds>(Day(year, month, day).time_since_epoch()).count();
}

class TestSecMasterBuilder {
public:
    struct Added {
        std::int64_t instrument_id;
        nq::db::listing_id listing;
    };

    explicit TestSecMasterBuilder(std::string_view default_venue = "XTST")
        : db_(nq::db::sqlite::database::in_memory()), default_venue_code_(default_venue) {
        nq::db::secmaster::create_schema(db_);
        default_venue_ = AddVenue(default_venue_code_);
        default_tick_rule_ = AddTickRule("PENNY", 10'000'000);
    }

    nq::db::secmaster::venue_id AddVenue(std::string_view code) {
        return nq::db::secmaster::add_venue(
            db_, {.code = std::string(code), .name = std::string(code), .timezone = "UTC"});
    }

    nq::db::secmaster::tick_rule_id AddTickRule(std::string_view name, std::int64_t tick_nanos) {
        const nq::db::tick_band bands[] = {{nq::db::price_nanos{0}, nq::db::price_nanos{tick_nanos}}};
        return nq::db::secmaster::add_tick_rule(db_, name, bands);
    }

    Added AddInstrument(std::string_view symbol, std::chrono::sys_days listed_on = kEpochDay,
                        std::optional<std::int64_t> explicit_id = std::nullopt,
                        std::optional<nq::db::secmaster::tick_rule_id> tick_rule = std::nullopt,
                        std::int64_t lot_nanos = nq::db::nanos_per_unit,
                        std::optional<nq::db::secmaster::venue_id> venue = std::nullopt) {
        nq::db::instrument_id id{};
        if (explicit_id) {
            db_.prepare("INSERT INTO instrument (instrument_id, asset_class, name) VALUES (?1, 'EQUITY', ?2)")
                .bind(1, *explicit_id)
                .bind(2, std::string(symbol))
                .run();
            id = nq::db::instrument_id{*explicit_id};
        } else {
            id = nq::db::secmaster::add_instrument(
                db_, {.asset_class = nq::db::asset_class::equity, .name = std::string(symbol)});
        }
        const nq::db::listing_id listing = nq::db::secmaster::add_listing(
            db_, {.instrument = id,
                  .venue = venue.value_or(default_venue_),
                  .currency = "USD",
                  .is_primary = true,
                  .listed_on = listed_on,
                  .symbol = std::string(symbol),
                  .spec = {.lot_size = nq::db::quantity_nanos{lot_nanos},
                           .tick_rule = tick_rule.value_or(default_tick_rule_)}});
        return Added{id.value(), listing};
    }

    void Rename(nq::db::listing_id listing, std::string_view new_symbol, std::chrono::sys_days valid_from) {
        nq::db::secmaster::assign_symbol(db_, listing, new_symbol, valid_from);
    }

    void Delist(nq::db::listing_id listing, std::chrono::sys_days delisted_on) {
        nq::db::secmaster::delist(db_, listing, delisted_on);
    }

    nq::SecMaster Build(std::optional<std::string_view> venue = std::nullopt,
                        std::optional<nq::db::day_range> days = std::nullopt) {
        return nq::SecMaster::Load(db_, venue.value_or(default_venue_code_), days);
    }

    void WriteToFile(const std::filesystem::path& file) {
        if (std::filesystem::exists(file)) std::filesystem::remove(file);
        db_.copy_to(file);
    }

    nq::db::sqlite::database& Db() noexcept { return db_; }

private:
    nq::db::sqlite::database db_;
    std::string default_venue_code_;
    nq::db::secmaster::venue_id default_venue_{};
    nq::db::secmaster::tick_rule_id default_tick_rule_{};
};

inline nq::SecMaster MakeTwoInstruments() {
    TestSecMasterBuilder b;
    const auto tick1 = b.AddTickRule("T1", 1);
    const auto tick2 = b.AddTickRule("T2", 2);
    b.AddInstrument("AAA", kEpochDay, 1, tick1, 10);
    b.AddInstrument("BBB", kEpochDay, 2, tick2, 1000);
    return b.Build();
}

inline nq::SecMaster MakeSequentialSecMaster(std::int64_t count, std::string_view prefix = "SYM",
                                             std::int64_t first_id = 1, std::string_view venue = "XTST") {
    TestSecMasterBuilder b(venue);
    const std::string listed = nq::db::secmaster::iso_date(kEpochDay);
    {
        nq::db::sqlite::transaction tx(b.Db());
        auto ins_inst = b.Db().prepare("INSERT INTO instrument (instrument_id, asset_class, name) VALUES (?1, 'EQUITY', ?2)");
        auto ins_list = b.Db().prepare(
            "INSERT INTO listing (listing_id, instrument_id, venue_id, currency, is_primary, listed_on) "
            "VALUES (?1, ?2, 1, 'USD', 1, ?3)");
        auto ins_sym = b.Db().prepare(
            "INSERT INTO listing_symbol (listing_id, source, symbol, valid_from) VALUES (?1, 'VENUE', ?2, ?3)");
        auto ins_spec = b.Db().prepare(
            "INSERT INTO listing_spec (listing_id, valid_from, lot_size_nanos, tick_rule_id) VALUES (?1, ?2, 10, 1)");
        for (std::int64_t i = 0; i < count; ++i) {
            const std::int64_t id = first_id + i;
            const std::int64_t listing_id = i + 1;
            const std::string sym = std::string(prefix) + std::to_string(i + 1);
            ins_inst.rewind();
            ins_inst.bind(1, id).bind(2, sym).run();
            ins_list.rewind();
            ins_list.bind(1, listing_id).bind(2, id).bind(3, listed).run();
            ins_sym.rewind();
            ins_sym.bind(1, listing_id).bind(2, sym).bind(3, listed).run();
            ins_spec.rewind();
            ins_spec.bind(1, listing_id).bind(2, listed).run();
        }
        tx.commit();
    }
    return b.Build(venue);
}

inline nq::SecMaster MakeSyntheticSecMaster(std::int64_t count, std::string_view venue = "SYN") {
    return MakeSequentialSecMaster(count, "SYN", 1, venue);
}

inline void WriteSyntheticDb(const std::filesystem::path& file, std::int64_t count,
                             std::string_view venue = "SYN") {
    TestSecMasterBuilder b(venue);
    const auto tick = b.AddTickRule("SYN_TICK", 1);
    for (std::int64_t i = 1; i <= count; ++i) {
        b.AddInstrument("SYN" + std::to_string(i), kEpochDay, i, tick, 10);
    }
    b.WriteToFile(file);
}

}  // namespace nqtest
