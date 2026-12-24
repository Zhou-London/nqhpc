#pragma once

#include <cstdint>
#include <filesystem>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <nq/db/secmaster/records.h>

#include <Feature/Sampler.h>
#include <KeyValues.h>

namespace nq {

struct PluginFile {
    std::filesystem::path path;
    std::string name;
    KeyValues params;
};

struct CrossArg {
    std::string name;
    std::string plugin;
    std::int64_t every = 0;
};

std::int64_t ParseDuration(std::string_view text);
std::optional<db::secmaster::day_range> ParseDayRange(std::string_view from, std::string_view until);
SamplerSpec ParseSamplerSpec(std::string_view text, bool fill_gaps = false);
CrossArg ParseCrossArg(std::string_view text);

PluginFile DescribePluginFile(const std::filesystem::path& so);
std::vector<PluginFile> ScanPluginDir(const std::filesystem::path& dir);
KeyValues AdapterParams(const std::filesystem::path& adapter, std::span<const std::string> overrides);

}  // namespace nq
