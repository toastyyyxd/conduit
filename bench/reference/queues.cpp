// Reference benchmark: same methodology as bench/bench.zig, but for
// third-party lock-free queues.
//
//   boost::lockfree::spsc_queue  (SPSC, non-blocking)
//   boost::lockfree::queue       (bounded MPMC, non-blocking)
//   rigtorp::SPSCQueue           (SPSC, try_push/front/pop)
//   rigtorp::MPMCQueue           (Vyukov ticket queue, try_push/try_pop)
//   moodycamel::ConcurrentQueue  (MPMC, producer/consumer tokens, bulk API)
//
// Both this file and the Conduit benchmark are built for baseline x86-64
// (`-mcpu=x86_64` here, the project's default target there) so the copy paths
// match. See bench/reference/README.md for the measured results.
//
// Fetch deps from the repo root. Boost comes from the project's pinned nixpkgs.
//   BOOST=$(nix build --no-link --print-out-paths --inputs-from . 'nixpkgs#boost.dev')/include
//   git clone https://github.com/cameron314/concurrentqueue /tmp/concurrentqueue
//   git -C /tmp/concurrentqueue checkout f8ea55c7e889fe9ba009eee166283ea24a531001
//   git clone https://github.com/rigtorp/SPSCQueue /tmp/SPSCQueue
//   git -C /tmp/SPSCQueue checkout cd49c7cb430fbb298d981c1793c0d46348c4c9d5
//   git clone https://github.com/rigtorp/MPMCQueue /tmp/MPMCQueue
//   git -C /tmp/MPMCQueue checkout 62f249d170330c7f66557c4b4539fb98c78ad1ab
//
// Build and run:
//   nix develop -c zig c++ -O3 -std=c++20 -DNDEBUG -mcpu=x86_64 \
//     -I "$BOOST" -I /tmp/concurrentqueue -I /tmp/SPSCQueue/include -I /tmp/MPMCQueue/include \
//     bench/reference/queues.cpp -o /tmp/conduit_reference -lpthread
//   /tmp/conduit_reference

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <thread>
#include <vector>

#include <sched.h>
#include <time.h>

#include <boost/lockfree/queue.hpp>
#include <boost/lockfree/spsc_queue.hpp>
#include <rigtorp/MPMCQueue.h>
#include <rigtorp/SPSCQueue.h>
#include "concurrentqueue.h"

static constexpr size_t CAP = 4096;
static constexpr int REPS = 3;
static constexpr size_t TOTAL_ONE = 2'000'000;
static constexpr size_t TOTAL_BULK = 8'000'000;
static constexpr size_t LAT_MEASURED = 200'000;
static constexpr size_t LAT_WARMUP = 10'000;

static inline void cpu_pause() { asm volatile("pause" ::: "memory"); }

static uint64_t now_ns() {
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return uint64_t(ts.tv_sec) * 1'000'000'000ull + uint64_t(ts.tv_nsec);
}

static void pin_to(int cpu) {
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu, &set);
    if (sched_setaffinity(0, sizeof(set), &set) != 0) {
        std::perror("sched_setaffinity");
    }
}

struct Timing {
    uint64_t med, lo, hi;
};

// ---------------------------------------------------------------------------
// Adapters. Each exposes make_push()/push(ctx, v) and make_pop()/pop(ctx, v).
// ---------------------------------------------------------------------------

struct BoostSpscQ {
    boost::lockfree::spsc_queue<uint64_t, boost::lockfree::capacity<CAP>> q;
    struct Ctx {};
    Ctx make_push() { return {}; }
    Ctx make_pop() { return {}; }
    bool push(Ctx&, uint64_t v) { return q.push(v); }
    bool pop(Ctx&, uint64_t& v) { return q.pop(v); }
};

struct BoostMpmcQ {
    boost::lockfree::queue<uint64_t, boost::lockfree::capacity<CAP>> q;
    struct Ctx {};
    Ctx make_push() { return {}; }
    Ctx make_pop() { return {}; }
    bool push(Ctx&, uint64_t v) { return q.push(v); }
    bool pop(Ctx&, uint64_t& v) { return q.pop(v); }
};

struct RigtorpQ {
    explicit RigtorpQ(size_t n) : q(n) {}
    rigtorp::SPSCQueue<uint64_t> q;
    struct Ctx {};
    Ctx make_push() { return {}; }
    Ctx make_pop() { return {}; }
    bool push(Ctx&, uint64_t v) { return q.try_push(v); }
    bool pop(Ctx&, uint64_t& v) {
        uint64_t* front = q.front();
        if (!front) return false;
        v = *front;
        q.pop();
        return true;
    }
};

struct RigtorpMpmcQ {
    explicit RigtorpMpmcQ(size_t n) : q(n) {}
    rigtorp::MPMCQueue<uint64_t> q;
    struct Ctx {};
    Ctx make_push() { return {}; }
    Ctx make_pop() { return {}; }
    bool push(Ctx&, uint64_t v) { return q.try_push(v); }
    bool pop(Ctx&, uint64_t& v) { return q.try_pop(v); }
};

struct MoodyQ {
    MoodyQ() : q(CAP) {}
    moodycamel::ConcurrentQueue<uint64_t> q;
    using PushCtx = moodycamel::ProducerToken;
    using PopCtx = moodycamel::ConsumerToken;
    PushCtx make_push() { return PushCtx(q); }
    PopCtx make_pop() { return PopCtx(q); }
    bool push(PushCtx& c, uint64_t v) { return q.enqueue(c, v); }
    bool pop(PopCtx& c, uint64_t& v) { return q.try_dequeue(c, v); }
};

// ---------------------------------------------------------------------------
// Throughput, single-item API.
// ---------------------------------------------------------------------------

template <typename Q>
static void producer_fn(Q* q, std::atomic<bool>* go, size_t per, uint64_t base, int cpu) {
    pin_to(cpu);
    auto ctx = q->make_push();
    while (!go->load(std::memory_order_acquire)) cpu_pause();
    size_t sent = 0;
    uint64_t next = base;
    while (sent < per) {
        if (q->push(ctx, next)) {
            ++sent;
            ++next;
        } else {
            cpu_pause();
        }
    }
}

template <typename Q>
static void consumer_fn(Q* q, std::atomic<bool>* go, std::atomic<size_t>* consumed, size_t total, int cpu,
                        std::atomic<uint64_t>* sink) {
    pin_to(cpu);
    auto ctx = q->make_pop();
    while (!go->load(std::memory_order_acquire)) cpu_pause();
    uint64_t sum = 0;
    while (consumed->load(std::memory_order_relaxed) < total) {
        uint64_t v;
        if (q->pop(ctx, v)) {
            sum += v;
            consumed->fetch_add(1, std::memory_order_relaxed);
        } else {
            cpu_pause();
        }
    }
    sink->fetch_add(sum, std::memory_order_relaxed);
}

template <typename Q>
static Timing throughput(Q& q, int producers, int consumers, size_t total, size_t warmup_total) {
    auto one = [&](size_t n) -> uint64_t {
        std::atomic<bool> go{false};
        std::atomic<size_t> consumed{0};
        std::atomic<uint64_t> sink{0};
        size_t per = n / size_t(producers);
        std::vector<std::thread> threads;
        for (int i = 0; i < producers; ++i)
            threads.emplace_back(producer_fn<Q>, &q, &go, per, uint64_t(i) * n, i);
        for (int i = 0; i < consumers; ++i)
            threads.emplace_back(consumer_fn<Q>, &q, &go, &consumed, n, producers + i, &sink);
        uint64_t start = now_ns();
        go.store(true);
        for (auto& t : threads) t.join();
        return now_ns() - start;
    };

    (void)one(warmup_total);
    std::vector<uint64_t> samples;
    for (int r = 0; r < REPS; ++r) samples.push_back(one(total));
    std::sort(samples.begin(), samples.end());
    return {samples[REPS / 2], samples[0], samples[REPS - 1]};
}

static void report(const char* mode, const char* batch, size_t total, Timing t) {
    double ops = double(total) * 1e9 / double(t.med);
    double spread = double(t.hi - t.lo) / double(t.med) * 100.0;
    std::printf("%-22s b%-4s %12.3f %8.2f %7.1f%%\n", mode, batch, ops / 1e6,
                double(t.med) / double(total), spread);
}

// ---------------------------------------------------------------------------
// moodycamel bulk API.
// ---------------------------------------------------------------------------

struct MoodyBulk {
    MoodyBulk() : q(TOTAL_BULK) {}
    moodycamel::ConcurrentQueue<uint64_t> q;
};

template <size_t BATCH>
static Timing moody_bulk(size_t total) {
    MoodyBulk b;
    auto one = [&](size_t n) -> uint64_t {
        std::atomic<bool> go{false};
        std::atomic<size_t> consumed{0};
        std::atomic<uint64_t> sink{0};
        size_t per = n / 2;
        std::vector<std::thread> threads;
        for (int i = 0; i < 2; ++i) {
            threads.emplace_back([&, i] {
                pin_to(i);
                moodycamel::ProducerToken tok(b.q);
                while (!go.load(std::memory_order_acquire)) cpu_pause();
                uint64_t buf[BATCH];
                size_t sent = 0;
                uint64_t next = uint64_t(i) * n;
                while (sent < per) {
                    size_t m = std::min(BATCH, per - sent);
                    for (size_t k = 0; k < m; ++k) buf[k] = next + k;
                    if (b.q.enqueue_bulk(tok, buf, m)) {
                        sent += m;
                        next += m;
                    } else {
                        cpu_pause();
                    }
                }
            });
        }
        for (int i = 0; i < 2; ++i) {
            threads.emplace_back([&, i] {
                pin_to(2 + i);
                moodycamel::ConsumerToken tok(b.q);
                while (!go.load(std::memory_order_acquire)) cpu_pause();
                uint64_t sum = 0;
                uint64_t buf[BATCH];
                while (consumed.load(std::memory_order_relaxed) < n) {
                    size_t m = b.q.try_dequeue_bulk(tok, buf, BATCH);
                    if (m == 0) {
                        cpu_pause();
                        continue;
                    }
                    for (size_t k = 0; k < m; ++k) sum += buf[k];
                    consumed.fetch_add(m, std::memory_order_relaxed);
                }
                sink.fetch_add(sum, std::memory_order_relaxed);
            });
        }
        uint64_t start = now_ns();
        go.store(true);
        for (auto& t : threads) t.join();
        return now_ns() - start;
    };

    (void)one(total / 8);
    std::vector<uint64_t> samples;
    for (int r = 0; r < REPS; ++r) samples.push_back(one(total));
    std::sort(samples.begin(), samples.end());
    return {samples[REPS / 2], samples[0], samples[REPS - 1]};
}

// ---------------------------------------------------------------------------
// Ping-pong handoff latency.
// ---------------------------------------------------------------------------

template <typename QFactory>
static void latency(const char* name, QFactory make) {
    auto req = make();
    auto resp = make();
    const size_t total = LAT_WARMUP + LAT_MEASURED;
    std::vector<uint64_t> samples(LAT_MEASURED);

    std::thread echo([&] {
        pin_to(1);
        auto pc = resp->make_push();
        auto cc = req->make_pop();
        size_t done = 0;
        while (done < total) {
            uint64_t v;
            if (req->pop(cc, v)) {
                while (!resp->push(pc, v)) cpu_pause();
                ++done;
            } else {
                cpu_pause();
            }
        }
    });

    pin_to(0);
    auto pc = req->make_push();
    auto cc = resp->make_pop();
    for (size_t i = 0; i < total; ++i) {
        uint64_t v = now_ns();
        while (!req->push(pc, v)) cpu_pause();
        uint64_t out;
        while (!resp->pop(cc, out)) cpu_pause();
        if (i >= LAT_WARMUP) samples[i - LAT_WARMUP] = now_ns() - v;
    }
    echo.join();

    std::sort(samples.begin(), samples.end());
    auto pct = [&](int p) { return samples[(samples.size() - 1) * size_t(p) / 100] / 1000.0; };
    std::printf("%-22s %8.3f %8.3f %8.3f %8.3f\n", name, pct(50), pct(90), pct(99),
                samples.back() / 1000.0);
}

// ---------------------------------------------------------------------------

int main() {
    pin_to(4);

    std::printf("Reference throughput, AoS 8 B items, ring %zu slots, %d reps (median)\n", CAP, REPS);
    std::printf("%-26s %-5s %12s %8s %8s\n", "queue / topology", "batch", "M items/s", "ns/item", "spread");

    {
        BoostSpscQ q;
        report("boost spsc_queue 1P1C", "1", TOTAL_ONE, throughput(q, 1, 1, TOTAL_ONE, TOTAL_ONE / 8));
    }
    {
        RigtorpQ q(CAP);
        report("rigtorp SPSCQueue 1P1C", "1", TOTAL_ONE, throughput(q, 1, 1, TOTAL_ONE, TOTAL_ONE / 8));
    }
    {
        BoostMpmcQ q;
        report("boost queue 2P2C", "1", TOTAL_ONE, throughput(q, 2, 2, TOTAL_ONE, TOTAL_ONE / 8));
    }
    {
        BoostMpmcQ q;
        report("boost queue 2P1C", "1", TOTAL_ONE, throughput(q, 2, 1, TOTAL_ONE, TOTAL_ONE / 8));
    }
    {
        BoostMpmcQ q;
    {
        RigtorpMpmcQ q(CAP);
        report("rigtorp MPMCQueue 2P2C", "1", TOTAL_ONE, throughput(q, 2, 2, TOTAL_ONE, TOTAL_ONE / 8));
        report("rigtorp MPMCQueue 2P1C", "1", TOTAL_ONE, throughput(q, 2, 1, TOTAL_ONE, TOTAL_ONE / 8));
        report("rigtorp MPMCQueue 1P2C", "1", TOTAL_ONE, throughput(q, 1, 2, TOTAL_ONE, TOTAL_ONE / 8));
    }

        report("boost queue 1P2C", "1", TOTAL_ONE, throughput(q, 1, 2, TOTAL_ONE, TOTAL_ONE / 8));
    }
    {
        MoodyQ q;
        report("moodycamel CQ 2P2C", "1", TOTAL_ONE, throughput(q, 2, 2, TOTAL_ONE, TOTAL_ONE / 8));
    }
    {
        MoodyQ q;
        report("moodycamel CQ 2P1C", "1", TOTAL_ONE, throughput(q, 2, 1, TOTAL_ONE, TOTAL_ONE / 8));
    }
    {
        MoodyQ q;
        report("moodycamel CQ 1P2C", "1", TOTAL_ONE, throughput(q, 1, 2, TOTAL_ONE, TOTAL_ONE / 8));
    }
    {
        report("moodycamel bulk 2P2C", "64", TOTAL_BULK, moody_bulk<64>(TOTAL_BULK));
    }
    {
        report("moodycamel bulk 2P2C", "256", TOTAL_BULK, moody_bulk<256>(TOTAL_BULK));
    }

    std::printf("\nPing-pong handoff latency, 2 rings, 1 item in flight\n");
    std::printf("%-26s %8s %8s %8s %8s\n", "queue", "p50 us", "p90 us", "p99 us", "max us");
    latency("boost spsc_queue", [] { return new BoostSpscQ(); });
    latency("rigtorp SPSCQueue", [] { return new RigtorpQ(CAP); });
    return 0;
}
