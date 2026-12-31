#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include <Slot.h>

namespace nq {

struct FeatureBlock {
    std::uint32_t table = 0;
    std::int64_t ts = 0;
    std::vector<Slot> slots;
    std::vector<double> values;
};

class RowSink {
public:
    virtual ~RowSink() = default;
    virtual void Register(Slot slot, std::string symbol) = 0;
    virtual void Push(FeatureBlock block) = 0;
    virtual FeatureBlock Acquire(std::uint32_t) { return {}; }
};

}  // namespace nq
