#pragma once

#include <cstdint>

#include <nlib/strong_int.h>

namespace nq {

struct SlotTag {};
using Slot = nlib::strong_int<SlotTag, std::uint32_t>;

}  // namespace nq
