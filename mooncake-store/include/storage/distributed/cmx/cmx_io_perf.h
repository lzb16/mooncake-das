// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <ostream>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

namespace mooncake::cmx_perf {

inline int Level() {
    static const int level = [] {
        const char* enable = std::getenv("MOONCAKE_CMX_PERF_ENABLE");
        if (!enable || std::strcmp(enable, "1") != 0) return 0;
        const char* detail = std::getenv("MOONCAKE_CMX_PERF_LEVEL");
        return detail && std::strcmp(detail, "2") == 0 ? 2 : 1;
    }();
    return level;
}

inline uint64_t Now() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch()).count();
}

inline uint64_t CpuNow() {
    timespec t{};
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t) != 0) return 0;
    return t.tv_sec * 1000000000ULL + t.tv_nsec;
}

inline long Tid() { return syscall(SYS_gettid); }
inline uint64_t NextId() {
    static std::atomic<uint64_t> seq{0};
    return seq.fetch_add(1, std::memory_order_relaxed) + 1;
}

// Only synchronous L4 -> Driver calls inherit this context. Never guess FG
// for direct SDK calls or verification reads originating outside L4.
struct Context {
    uint64_t trace = 0, restore = 0;
    const char* type = "unknown";
    uint64_t adapter_ns = 0, objects = 0;
};
inline thread_local Context caller;
struct AdapterScope {
    Context saved = caller;
    AdapterScope(uint64_t started, uint64_t count) {
        if (started) {
            caller.adapter_ns = Now() - started;
            caller.objects = count;
        }
    }
    ~AdapterScope() { caller = saved; }
};
struct ReadScope {
    Context saved;
    ReadScope(uint64_t trace, uint64_t restore, bool prefetch) : saved(caller) {
        caller = {trace, restore, prefetch ? "pf" : "fg"};
    }
    ~ReadScope() { caller = saved; }
};

// One record per chunk. The caller reads it only after future.get().
struct Chunk {
    uint64_t direct_objects = 0, direct_bytes = 0;
    uint64_t window_splits = 0, capacity_splits = 0, path_splits = 0;
    uint64_t queued = 0, start = 0, end = 0, resumed = 0, cpu = 0;
    uint64_t ahead = 0, ops = 0, bytes = 0, span = 0;
    uint64_t attempts = 0, busy = 0, busy_wait = 0, submit = 0, polls = 0, empty = 0;
    uint64_t poll_time = 0, sleeps = 0, slept = 0, copies = 0, copy_time = 0;
    uint64_t copied = 0, accepted = 0, completed = 0, errors = 0;
    uint64_t first_submit = 0, last_submit = 0, first = 0, half = 0, p90 = 0, last = 0;
    uint64_t previous = 0, active = 0, peak = 0, area = 0, low = 0;
    uint64_t depth = 0;
    bool more = false;
    bool dispatch = true, promoted = false, yielded = false;
    uint64_t descriptors = 0, fallbacks = 0, harvested = 0;
    uint64_t object_active = 0, object_peak = 0, object_area = 0;

    void Advance(uint64_t now) {
        const auto dt = now - previous;
        area += dt * active;
        object_area += dt * object_active;
        if ((more || descriptors < ops) && object_active * 2 < depth) low += dt;
        previous = now;
    }
    void Submitted(uint64_t now, size_t count = 1) {
        Advance(now);
        descriptors += count;
        object_active += count;
        object_peak = std::max(object_peak, object_active);
        ++accepted;
        ++active;
        peak = std::max(peak, active);
    }
    void Completed(uint64_t now, size_t count = 1) {
        Advance(now);
        if (active) --active;
        ++completed;
        harvested += count;
        object_active -= std::min<uint64_t>(object_active, count);
        if (!first) first = now;
        if (!half && harvested * 2 >= ops) half = now;
        if (!p90 && harvested * 10 >= ops * 9) p90 = now;
        last = now;
    }
};

inline thread_local Chunk* current = nullptr;
struct OwnerScope {
    Chunk* c;
    Chunk* saved;
    uint64_t cpu_start;
    explicit OwnerScope(Chunk* task) : c(task), saved(current), cpu_start(0) {
        current = c;
        if (!c) return;
        c->start = c->previous = Now();
        cpu_start = CpuNow();
    }
    ~OwnerScope() {
        current = saved;
        if (!c) return;
        const auto cpu_end = CpuNow();
        c->cpu = cpu_start && cpu_end >= cpu_start ? cpu_end - cpu_start : 0;
        c->end = Now();
        c->Advance(c->end);
    }
};

struct Totals {
    uint64_t direct_objects = 0, direct_bytes = 0;
    uint64_t window_splits = 0, capacity_splits = 0, path_splits = 0;
    uint64_t dispatches = 0, promoted = 0, yielded = 0, fallbacks = 0;
    uint64_t descriptors = 0, harvested = 0, object_peak = 0, object_area = 0;
    uint64_t chunks = 0, wait = 0, execute = 0, resume = 0, cpu = 0, ahead = 0;
    uint64_t ops = 0, bytes = 0, attempts = 0, busy = 0, busy_wait = 0, submit = 0;
    uint64_t polls = 0, empty = 0, poll_time = 0, sleeps = 0, slept = 0;
    uint64_t copies = 0, copied = 0, copy_time = 0, peak = 0, area = 0, low = 0;
    uint64_t accepted = 0, completed = 0, errors = 0, tail = 0;
    void Add(const Chunk& c) {
        ++chunks;
        direct_objects += c.direct_objects;
        direct_bytes += c.direct_bytes;
        window_splits += c.window_splits;
        capacity_splits += c.capacity_splits;
        path_splits += c.path_splits;
        dispatches += c.dispatch;
        promoted += c.promoted;
        yielded += c.yielded;
        fallbacks += c.fallbacks;
        descriptors += c.descriptors;
        harvested += c.harvested;
        object_peak = std::max(object_peak, c.object_peak);
        object_area += c.object_area;
        wait += c.start - c.queued;
        execute += c.end - c.start;
        resume += c.resumed - c.end;
        cpu += c.cpu;
        ahead = std::max(ahead, c.ahead);
        ops += c.ops;
        bytes += c.bytes;
        attempts += c.attempts;
        busy += c.busy;
        busy_wait += c.busy_wait;
        submit += c.submit;
        polls += c.polls;
        empty += c.empty;
        poll_time += c.poll_time;
        sleeps += c.sleeps;
        slept += c.slept;
        copies += c.copies;
        copied += c.copied;
        copy_time += c.copy_time;
        peak = std::max(peak, c.peak);
        area += c.area;
        low += c.low;
        accepted += c.accepted;
        completed += c.completed;
        errors += c.errors;
        if (c.p90 && c.harvested == c.ops) tail += c.last - c.p90;
    }
};

inline std::ostream& operator<<(std::ostream& os, const Totals& t) {
    return os << " chunks=" << t.chunks << " ops=" << t.ops << " bytes=" << t.bytes
              << " wait_ns=" << t.wait << " exec_ns=" << t.execute
              << " resume_ns=" << t.resume << " cpu_ns=" << t.cpu
              << " max_ahead=" << t.ahead << " attempts=" << t.attempts
              << " busy_wait_ns=" << t.busy_wait << " busy=" << t.busy << " submit_ns=" << t.submit
              << " polls=" << t.polls << " empty=" << t.empty
              << " poll_ns=" << t.poll_time << " sleeps=" << t.sleeps
              << " sleep_ns=" << t.slept << " copies=" << t.copies
              << " window_splits=" << t.window_splits
              << " capacity_splits=" << t.capacity_splits
              << " path_splits=" << t.path_splits
              << " direct_objects=" << t.direct_objects << " direct_bytes=" << t.direct_bytes
              << " copied=" << t.copied << " copy_ns=" << t.copy_time
              << " peak=" << t.peak << " area_ns=" << t.area
              << " low_ns=" << t.low << " tail_ns=" << t.tail
              << " accepted=" << t.accepted << " completed=" << t.completed
              << " dispatches=" << t.dispatches << " promoted=" << t.promoted
              << " yielded=" << t.yielded << " fallbacks=" << t.fallbacks
              << " descriptors=" << t.descriptors << " harvested=" << t.harvested
              << " object_peak=" << t.object_peak << " object_area_ns=" << t.object_area
              << " errors=" << t.errors;
}

}  // namespace mooncake::cmx_perf
