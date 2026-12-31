#include <SymbolTable.h>

namespace nq {

std::uint32_t SymbolTable::ToIndex(std::string_view symbol) {
    if (symbol.empty()) return NQ_INVALID_INDEX;
    std::scoped_lock lock(mu_);
    if (const auto it = by_symbol_.find(symbol); it != by_symbol_.end()) return it->second;
    if (by_index_.size() >= NQ_INVALID_INDEX) return NQ_INVALID_INDEX;
    const auto index = static_cast<std::uint32_t>(by_index_.size());
    by_index_.emplace_back(symbol);
    by_symbol_.emplace(by_index_.back(), index);
    return index;
}

std::optional<std::string> SymbolTable::Symbol(std::uint32_t index) const {
    std::scoped_lock lock(mu_);
    if (index >= by_index_.size()) return std::nullopt;
    return by_index_[index];
}

std::size_t SymbolTable::Size() const noexcept {
    std::scoped_lock lock(mu_);
    return by_index_.size();
}

std::uint32_t SymbolTable::ToIndexThunk(void* ctx, const char* symbol) noexcept {
    if (!symbol) return NQ_INVALID_INDEX;
    try {
        return static_cast<SymbolTable*>(ctx)->ToIndex(symbol);
    } catch (...) {
        return NQ_INVALID_INDEX;
    }
}

nq_symbol_index SymbolTable::View() noexcept {
    return nq_symbol_index{this, &ToIndexThunk};
}

}  // namespace nq
