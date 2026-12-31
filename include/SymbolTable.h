#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <nq/adapter_abi.h>

namespace nq {

class SymbolTable {
public:
    SymbolTable() = default;

    SymbolTable(const SymbolTable&) = delete;
    SymbolTable& operator=(const SymbolTable&) = delete;

    std::uint32_t ToIndex(std::string_view symbol);
    std::optional<std::string> Symbol(std::uint32_t index) const;
    std::size_t Size() const noexcept;
    nq_symbol_index View() noexcept;

private:
    struct StringHash {
        using is_transparent = void;
        std::size_t operator()(std::string_view s) const noexcept { return std::hash<std::string_view>{}(s); }
    };

    static std::uint32_t ToIndexThunk(void* ctx, const char* symbol) noexcept;

    mutable std::mutex mu_;
    std::unordered_map<std::string, std::uint32_t, StringHash, std::equal_to<>> by_symbol_;
    std::vector<std::string> by_index_;
};

}  // namespace nq
