// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstddef>
#include <cstdint>

namespace mooncake::cmx {

enum class ReadClass { Other, Foreground, Prefetch };

// L4 and the adapter call BatchGet synchronously. Capture this before crossing
// the Owner queue; direct calls and writes are ordering barriers by default.
inline thread_local ReadClass read_class = ReadClass::Other;
struct ReadClassScope {
    ReadClass saved = read_class;
    explicit ReadClassScope(bool prefetch) {
        read_class = prefetch ? ReadClass::Prefetch : ReadClass::Foreground;
    }
    ~ReadClassScope() { read_class = saved; }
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
