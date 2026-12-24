#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <stop_token>
#include <thread>

#include <nlib/single_queue.h>
#include <nq/adapter_host.hpp>

namespace nq {

template <class Record>
class AdapterEngine {
public:
    AdapterEngine(host::AdapterInstance adapter, std::size_t queue_capacity);

    AdapterEngine(const AdapterEngine&) = delete;
    AdapterEngine& operator=(const AdapterEngine&) = delete;

    void Warmup(const std::atomic<bool>& stop, const std::function<void(const nq_ohlcv&)>& on_bar);
    void Start();
    void Stop() noexcept;

    nlib::single_queue<Record>& Queue() noexcept { return queue_; }
    bool Ended() const noexcept { return ended_.load(std::memory_order_acquire); }
    int Status() const noexcept { return status_.load(std::memory_order_acquire); }
    std::uint64_t Stalls() const noexcept { return stalls_.load(std::memory_order_relaxed); }

private:
    void Run(std::stop_token st);
    void End(int rc) noexcept;
    bool Push(Record record, const std::stop_token& st) noexcept;

    host::AdapterInstance adapter_;
    nlib::single_queue<Record> queue_;
    std::atomic<bool> ended_{false};
    std::atomic<int> status_{0};
    std::atomic<std::uint64_t> stalls_{0};
    std::jthread thread_;
};

}  // namespace nq
