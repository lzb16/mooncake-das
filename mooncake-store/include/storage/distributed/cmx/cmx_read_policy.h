// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>

namespace mooncake { class BufferHandle; }

namespace mooncake::cmx {

enum class ReadClass { Other, Foreground, Prefetch };

// L4 and the adapter call BatchGet synchronously. Capture this before crossing
// the Owner queue; direct calls and writes are ordering barriers by default.
// Borrowed during the synchronous backend call on each worker. The allocator owns the
// backing allocation; the view owners separately prevent suballocation reuse.
struct UnifiedIoTarget {
    std::shared_ptr<void> pool;
    uintptr_t base = 0;
    size_t bytes = 0;
    std::span<const std::shared_ptr<BufferHandle>> views{};

    bool Contains(const void* ptr, size_t length) const {
        const auto addr = reinterpret_cast<uintptr_t>(ptr);
        return pool && base && addr >= base && length && length <= bytes &&
               addr - base <= bytes - length;
    }
};
inline thread_local const UnifiedIoTarget* unified_target = nullptr;
inline thread_local const UnifiedIoTarget* unified_source = nullptr;
struct WriteScope {
    const UnifiedIoTarget* previous = unified_source;
    UnifiedIoTarget source;
    template <class Pool>
    WriteScope(const std::shared_ptr<Pool>& pool,
               std::span<const std::shared_ptr<BufferHandle>> handles) {
        unified_source = nullptr;
        if (pool && !handles.empty()) {
            source = {pool, reinterpret_cast<uintptr_t>(pool->getBase()),
                      pool->size(), handles};
            unified_source = &source;
        }
    }
    ~WriteScope() { unified_source = previous; }
    WriteScope(const WriteScope&) = delete;
    WriteScope& operator=(const WriteScope&) = delete;
};
inline thread_local ReadClass read_class = ReadClass::Other;
struct ReadClassScope {
    ReadClass saved = read_class;
    const UnifiedIoTarget* previous = unified_target;
    explicit ReadClassScope(bool prefetch, const UnifiedIoTarget* target = nullptr) {
        unified_target = target;
        read_class = prefetch ? ReadClass::Prefetch : ReadClass::Foreground;
    }
    ~ReadClassScope() {
        unified_target = previous;
        read_class = saved;
    }
};

// Advance only after a full chunk has drained. A yielded round resumes at
// the first unexecuted chunk, without repeating a successful read.
template <class Run, class Yield>
bool RunRound(std::size_t& next, std::size_t limit, Run run, Yield yield) {
    for (std::size_t i = 0; i < limit; ++i) {
        run(next);
        ++next;
        if (i + 1 < limit && yield()) return true;
    }
    return false;
}

// Called with the queue locked. Only reorder the leading run of reads.
class ReadPolicy {
   public:
    explicit ReadPolicy(uint32_t limit = 0) : limit_(limit) {}

    template <class Iterator>
    Iterator Select(Iterator first, Iterator end) {
        if (!limit_ || first == end) return first;
        const auto wanted = consecutive_ < limit_ ? ReadClass::Foreground
                                                  : ReadClass::Prefetch;
        auto next = first;
        for (auto it = first; it != end && it->kind != ReadClass::Other; ++it) {
            if (it->kind == wanted) {
                next = it;
                break;
            }
        }
        if (next->kind == ReadClass::Foreground) {
            if (consecutive_ < limit_) ++consecutive_;
        } else {
            consecutive_ = 0;
        }
        return next;
    }

   private:
    uint32_t limit_;
    uint32_t consecutive_ = 0;
};

}  // namespace mooncake::cmx
