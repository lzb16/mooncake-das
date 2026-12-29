#include "master_service.h"

#include <algorithm>
#include <chrono>
#include <utility>

#include <glog/logging.h>

#include "allocator_metric.h"

namespace mooncake {
namespace {

// Route entries inspected per Sample() call. A tick checks its time budget
// between steps, so one window stays short.
constexpr size_t kSampleWork = 4096;

// The largest group a round deletes whole, matching the cap the bucket path
// uses for group membership.
constexpr size_t kMaxGroup = 256;

// Work per tick, so the round shares the eviction thread with the other
// eviction passes.
constexpr auto kRoundBudget = std::chrono::milliseconds(4);

// How often the process RSS is sampled, in a round or not.
constexpr auto kRssInterval = std::chrono::seconds(5);

// Backoff after a round that met its target and moved the RSS.
constexpr auto kHealthyInterval = std::chrono::seconds(5);
// Backoff after a round that left work for the next one.
constexpr auto kSlowInterval = std::chrono::seconds(30);
// Backoff after a round that deleted nothing and did not move the RSS, and
// after a round whose verdict is unknown.
constexpr auto kNoProgressInterval = std::chrono::seconds(60);
// Backoff once the no-progress streak is long enough to stop retrying often.
constexpr auto kBlockedInterval = std::chrono::seconds(300);
constexpr uint64_t kBlockedStreak = 3;

// A round that deletes objects without lowering the RSS is not progress: the
// bucket tombstones and key strings only go back to the OS once a whole bucket
// is reclaimed. Two such rounds in a row pause the strategy, and each further
// one doubles the pause up to the cap, so a deployment whose RSS this strategy
// cannot move is not emptied of keys.
constexpr uint64_t kIneffectiveRounds = 2;
constexpr auto kPauseInterval = std::chrono::minutes(5);
constexpr auto kMaxPauseInterval = std::chrono::minutes(60);

// Keys one cursor may queue before it stops sampling its namespace. Bounding
// this bounds the round's own memory; the rest of a very large namespace is
// left for the next round.
constexpr size_t kSampledKeysLimit = 4096;

// Key bytes one sampling window may queue. A bound in bytes, not only in
// entries, keeps a round's own memory small for long key names, which the
// client allows up to 1 MiB.
constexpr size_t kWindowByteBudget = 4 << 20;

// A run of rounds that began when the RSS crossed the threshold deletes at
// most half of the keys present at its start. Deleting frees slots but does
// not lower the RSS, so without a cap a run would go on until the route
// table is empty.
constexpr uint64_t kRunCapDivisor = 2;

// A new round starts once the RSS has grown past the level recorded after
// the last round that met its target by this share: until then the freed
// slots are not used up and another round would delete keys for nothing.
constexpr uint64_t kRearmGrowthPercent = 2;

}  // namespace

bool MasterService::KeyPressureEviction::ReadRss(uint64_t& rss) const {
    return read_rss != nullptr ? read_rss(rss) : ReadProcessRssBytes(rss);
}

bool MasterService::KeyPressureEviction::ReadAllocated(uint64_t& bytes)
    const {
    return read_allocated != nullptr ? read_allocated(bytes)
                                     : ReadJemallocAllocatedBytes(bytes);
}

bool MasterService::KeyPressureEviction::Start(MasterService& service) {
    const auto keys = service.GetKeyCount();
    if (keys == 0) return false;
    const auto keys_target = service.key_pressure_config_.Target(keys);
    if (keys_target == 0) return false;

    // The cap counts from the first round of the run, not from the keys
    // left now, so repeated rounds cannot walk the ratio down the table.
    if (run_start_keys == 0) run_start_keys = keys;
    // Rounded up, so a run that begins with a single key may delete it.
    const uint64_t run_cap =
        (run_start_keys + kRunCapDivisor - 1) / kRunCapDivisor;
    if (run_deleted >= run_cap) {
        if (!capped_logged) {
            capped_logged = true;
            LOG(WARNING) << "action=key_pressure_capped round=" << round
                         << " run_start_keys=" << run_start_keys
                         << " run_deleted=" << run_deleted
                         << " rss_bytes=" << rss_bytes
                         << " threshold_bytes="
                         << service.key_pressure_config_.threshold_bytes;
        }
        return false;
    }
    target = std::min(keys_target, run_cap - run_deleted);
    remaining = target;
    deleted = 0;
    rss_before = rss_valid ? rss_bytes : 0;
    round_rss_ok = rss_valid;
    uint64_t allocated = 0;
    allocated_before = ReadAllocated(allocated) ? allocated : 0;
    freed_bytes = 0;
    started = Clock::now();
    pass = Pass::Normal;
    tenant = 0;
    skipped = {};
    group_blocked = false;
    deleted_in_pass = 0;
    normal_retried = false;
    // no_effect is deliberately not cleared here: it must survive the rounds
    // that start in the middle of a run of ineffective deletions. It is reset
    // when the RSS drops noticeably or falls back under the threshold.
    ResetCursor(/*next_tenant=*/true);
    tenants.clear();
    service.VisitNamespaces([this](const TenantId& id, metadata::Namespace&) {
        tenants.push_back(id);
    });
    ++round;
    LOG(INFO) << "action=key_pressure_start round=" << round
              << " rss_bytes=" << rss_before
              << " threshold_bytes="
              << service.key_pressure_config_.threshold_bytes
              << " keys=" << keys << " target=" << target;
    return true;
}

bool MasterService::KeyPressureEviction::Eligible(
    MasterService& service, const metadata::ObjectView& view,
    const route::ObjectState& state) {
    const auto& metadata = view.metadata();
    auto now = std::chrono::system_clock::now();
    if (state.HasWorkInFlight()) {
        ++skipped.in_flight;
        return false;
    }
    if (!metadata.IsLeaseExpired(now)) {
        ++skipped.lease;
        return false;
    }
    if (metadata.IsHardPinned() ||
        (metadata.IsGrouped() &&
         service.weight_manager_.IsManagedGroup(metadata.GroupId()))) {
        ++skipped.pin;
        return false;
    }
    if (pass == Pass::Normal && service.IsSoftPinActive(view, now)) {
        ++skipped.pin;
        return false;
    }
    // Only a whole DFS-only object goes: one memory replica keeps the key,
    // and a replica nothing can read from is left for the sweep that owns it.
    bool memory = false;
    bool dfs = false;
    for (const auto& replica : metadata.GetAllReplicas()) {
        if (replica.is_busy() || !service.IsReplicaReadable(replica)) {
            ++skipped.unavailable;
            return false;
        }
        if (replica.is_dfs_replica()) {
            dfs = true;
        } else if (replica.is_memory_replica()) {
            memory = true;
        } else {
            ++skipped.other_medium;
            return false;
        }
    }
    if (memory) {
        if (dfs) {
            ++skipped.has_memory;
        } else {
            ++skipped.cpu_only;
        }
        return false;
    }
    if (!dfs) {
        ++skipped.other_medium;
        return false;
    }
    return true;
}

void MasterService::KeyPressureEviction::Apply(MasterService& service,
                                               metadata::Namespace& ns,
                                               const route::ObjectRef& ref) {
    auto first = ns.objects.TryWrite(ref.key);
    if (!first || first->generation() != ref.generation) {
        ++skipped.changed;
        return;
    }
    std::vector<route::WriteGuard> holds;
    holds.push_back(std::move(*first));
    const std::string group = holds.front().metadata().GroupId();
    auto reject_group = [this, &group] {
        if (!group.empty() && rejected_groups.size() < kSampleWork) {
            rejected_groups.insert(group);
        }
    };
    if (!group.empty()) {
        if (rejected_groups.contains(group)) return;
        const auto members = ns.objects.GroupMembers(group, kMaxGroup);
        if (members.empty()) {
            // Vanished, or too large to fetch whole: either way its ordinary
            // objects are not reachable from here, so the pin rules must not be
            // relaxed for this pass.
            ++skipped.group;
            group_blocked = true;
            reject_group();
            return;
        }
        for (const auto& key : members) {
            if (key == ref.key) continue;
            auto member = ns.objects.TryWrite(key);
            if (!member || member->metadata().GroupId() != group) {
                reject_group();
                return;
            }
            holds.push_back(std::move(*member));
        }
        if (holds.size() != ns.objects.GroupMembers(group, kMaxGroup).size()) {
            ++skipped.group;
            reject_group();
            return;
        }
    }

    for (const auto& hold : holds) {
        if (!Eligible(service, ns.View(hold), hold.state())) {
            reject_group();
            return;
        }
    }
    for (const auto& hold : holds) {
        service.EraseMetadata(ns, hold, EraseMode::kFull);
    }
    const auto erased = static_cast<uint64_t>(holds.size());
    deleted += erased;
    deleted_in_pass += erased;
    remaining = remaining > erased ? remaining - erased : 0;
}

void MasterService::KeyPressureEviction::Sample(MasterService& service,
                                                metadata::Namespace& ns) {
    if (sampled_keys.size() >= kSampledKeysLimit ||
        sampled_bytes >= kWindowByteBudget) {
        // Forget what this cursor queued so far and keep scanning from where it
        // is: the set only bounds this round's own memory. Treating the
        // namespace as finished here would end the pass early, hand the rest of
        // it to the Soft pass and delete soft-pinned objects while ordinary
        // ones are still unscanned. Re-queueing a key that is still pending
        // only costs one failed recheck, the cursor itself never rewinds.
        sampled_keys.clear();
        sampled_bytes = 0;
    }
    // This set only keeps one window from queueing the same group twice; it
    // must not accumulate across windows, or a namespace with many groups makes
    // the round hold one group name per group. Re-queueing a group that is
    // still pending only costs one rejected attempt.
    queued_groups.clear();
    const auto now = std::chrono::system_clock::now();
    const bool soft_pass = pass == Pass::Soft;
    size_t window_bytes = 0;
    // Runs under a stripe read lock: this only filters, Apply() takes the key
    // and rechecks against the authoritative record. Returns false to stop
    // the window on an entry without consuming it.
    auto consider = [&](const std::string& key, route::Generation generation,
                        const ObjectMetadata& metadata,
                        const route::ObjectState& state) {
        // The window is full: stop here and let the next window start from
        // this entry, so a byte-limited window never skips keys.
        if (candidates.size() >= kSampleWork ||
            window_bytes >= kWindowByteBudget) {
            return false;
        }
        if (state.HasWorkInFlight()) {
            ++skipped.in_flight;
            return true;
        }
        if (metadata.IsHardPinned() ||
            (!soft_pass && metadata.GetCommittedSoftPinTimeout() > now)) {
            ++skipped.pin;
            return true;
        }
        const auto deadline = metadata.EvictionDeadline();
        if (deadline > now) {
            ++skipped.lease;
            return true;
        }
        // Only a whole DFS-only object is a candidate here; Apply() rechecks
        // the same shape against the authoritative record.
        bool memory = false;
        bool dfs = false;
        for (const auto& replica : metadata.GetAllReplicas()) {
            if (replica.is_busy() || !service.IsReplicaReadable(replica)) {
                ++skipped.unavailable;
                return true;
            }
            if (replica.is_dfs_replica()) {
                dfs = true;
            } else if (replica.is_memory_replica()) {
                memory = true;
            } else {
                ++skipped.other_medium;
                return true;
            }
        }
        if (memory) {
            if (dfs) {
                ++skipped.has_memory;
            } else {
                ++skipped.cpu_only;
            }
            return true;
        }
        if (!dfs) {
            ++skipped.other_medium;
            return true;
        }
        const auto& group = metadata.GroupId();
        if (!group.empty()) {
            if (rejected_groups.contains(group)) return true;
            // One candidate per group per window: the first Apply deletes the
            // whole group, so queueing another member only costs a rejected
            // attempt and a changed count.
            if (queued_groups.contains(group)) {
                ++skipped.duplicate;
                return true;
            }
            const auto members = ns.objects.GroupMemberCount(group);
            // Groups are deleted whole, so let the last one overshoot the
            // target by up to kMaxGroup keys rather than stop inside it.
            // Otherwise a target that never exceeds the group size would
            // delete nothing at all, and every round would have to walk the
            // whole route table just to discover that.
            if (members == 0 || members > kMaxGroup) {
                ++skipped.group;
                // A group too large to fetch whole keeps ordinary objects
                // out of reach, so this pass must not fall through to Soft.
                if (members > kMaxGroup) group_blocked = true;
                if (rejected_groups.size() < kSampleWork) {
                    rejected_groups.insert(group);
                }
                return true;
            }
            // A weight-managed group is turned down in Apply(): that keeps the
            // weight store's mutex out of the stripe lock this visitor holds.
        }
        if (!sampled_keys.insert(key).second) {
            ++skipped.duplicate;
            return true;
        }
        sampled_bytes += key.size();
        if (!group.empty()) queued_groups.insert(group);
        candidates.push_back(Candidate{{key, generation}, deadline});
        window_bytes += key.size();
        return true;
    };
    ns.objects.Sample(position, kSampleWork, consider);
    source_done = position.stripe == route::ObjectRoute::kStripeCount;
    std::sort(candidates.rbegin(), candidates.rend());
}

bool MasterService::KeyPressureEviction::Step(MasterService& service) {
    if (tenant == tenants.size()) {
        // The pass has walked every namespace without meeting the target.
        if (pass == Pass::Soft || !service.allow_evict_soft_pinned_objects_) {
            return false;
        }
        if (group_blocked) {
            // A group too large to fetch whole keeps the ordinary objects
            // behind it out of reach. Relaxing the pin rules now would delete
            // soft-pinned objects before them; end the round short and let
            // the next round retry.
            return false;
        }
        if (deleted_in_pass > 0 && !normal_retried) {
            // Sampling resumes from the cursor, so deleting an entry can shift
            // the ones behind it in the same chain and make a window skip them.
            // Walk the pass once more before relaxing the pin rules; a second
            // walk is enough because this one only has to pick up survivors.
            normal_retried = true;
            deleted_in_pass = 0;
            tenant = 0;
            ResetCursor(/*next_tenant=*/true);
            return true;
        }
        if (normal_retried && deleted_in_pass > 0) {
            // The extra walk deleted objects too, so more may have shifted out
            // of reach behind them. Ordinary objects are still there; end the
            // round short instead of relaxing the pin rules.
            return false;
        }
        pass = Pass::Soft;
        tenant = 0;
        ResetCursor(/*next_tenant=*/false);
        return true;
    }
    auto* ns = service.namespaces_.Lookup(tenants[tenant]);
    if (ns == nullptr) {
        ++tenant;
        ResetCursor(/*next_tenant=*/true);
        return true;
    }
    if (!candidates.empty()) {
        Apply(service, *ns, candidates.back().ref);
        candidates.pop_back();
        return true;
    }
    if (source_done) {
        ++tenant;
        ResetCursor(/*next_tenant=*/true);
        return true;
    }
    Sample(service, *ns);
    return true;
}

void MasterService::KeyPressureEviction::Tick(MasterService& service) {
    // Nothing is sampled while the feature was never requested: a threshold of
    // zero or DFS not explicitly enabled keeps the eviction thread untouched.
    if (!service.key_pressure_requested_) return;

    const auto now = Clock::now();

    // ① Sample outside the lock, so a backoff never freezes the reading.
    if (now >= next_sample) {
        uint64_t rss = 0;
        if (ReadRss(rss)) {
            rss_bytes = rss;
            rss_valid = true;
        } else {
            rss_valid = false;
            if (remaining > 0) round_rss_ok = false;
            // At most once a minute: the sample interval is 5 s.
            LOG_EVERY_N(WARNING, 12)
                << "action=key_pressure_rss_unavailable";
        }
        next_sample = now + kRssInterval;
    }

    // ② Dropping back to the threshold clears the streak and the backoff
    //    before the schedule is consulted, so recovery never waits out a
    //    300 s backoff. A round in flight stops where it stands instead of
    //    deleting the rest of its target, and stopping early is not a stalled
    //    round: Finish runs first, then its verdict is discarded.
    if (rss_valid && !service.key_pressure_config_.OverRss(rss_bytes)) {
        if (remaining > 0) Finish(service);
        no_progress = 0;
        no_effect = 0;
        no_effect_rss = 0;
        // Back under the threshold ends the run: the next crossing starts
        // with a fresh cap and no re-arm baseline.
        rearm_rss = 0;
        run_start_keys = 0;
        run_deleted = 0;
        capped_logged = false;
        next_check = now + kHealthyInterval;
        return;
    }

    // ③ The backoff only bounds how often a new round may start.
    if (now < next_check) return;

    // ④ Runtime capability: enable_dfs_ and the bucket allocator only become
    //    reliable once InitDfsAllocatorFromEnvironment() has run, and that
    //    initialization is retryable, so this cannot be decided earlier.
    if (!service.enable_dfs_.load() ||
        service.bucket_allocator_.get() == nullptr) {
        return;
    }
    if (!enabled_logged) {
        enabled_logged = true;
        LOG(INFO) << "action=key_pressure_enabled threshold_bytes="
                  << service.key_pressure_config_.threshold_bytes;
    }
    std::shared_lock<std::shared_mutex> lock(service.master_state_mutex_);
    if (!service.AdmitsBusinessWorkers() ||
        service.GetRestoreLifecycleState() != RestoreLifecycleState::kServing ||
        service.dfs_root_recovery_in_progress_.load() ||
        (service.dfs_filter_mode_.load() & 1) != 0) {
        return;
    }
    if (remaining == 0) {
        if (!rss_valid || !service.key_pressure_config_.OverRss(rss_bytes)) {
            next_check = now + kHealthyInterval;
            return;
        }
        // No keys, or a ratio that rounds down to zero: nothing to delete.
        // And until the RSS has grown past the level recorded after the last
        // round that met its target, the slots that round freed are not used
        // up: deleting more now would not change the RSS, only the keys.
        if (rearm_rss != 0 &&
            static_cast<__uint128_t>(rss_bytes) * 100 <
                static_cast<__uint128_t>(rearm_rss) *
                    (100 + kRearmGrowthPercent)) {
            next_check = now + kHealthyInterval;
            return;
        }
        if (!Start(service)) {
            next_check = now + kNoProgressInterval;
            return;
        }
    }

    // Live bytes are read around this tick's deletions only: within one
    // budget the allocations of other threads are small next to what a few
    // hundred deletions free, whereas over a whole round they can exceed it.
    uint64_t allocated_before_steps = 0;
    const bool steps_sampled = ReadAllocated(allocated_before_steps);
    const uint64_t deleted_before_steps = deleted;
    const auto deadline = Clock::now() + kRoundBudget;
    bool exhausted = false;
    size_t steps = 0;
    while (remaining > 0 && steps < tick_step_limit &&
           Clock::now() < deadline) {
        ++steps;
        if (!Step(service)) {
            exhausted = true;
            break;
        }
    }
    if (steps_sampled && deleted > deleted_before_steps) {
        uint64_t allocated_after_steps = 0;
        if (ReadAllocated(allocated_after_steps) &&
            allocated_after_steps < allocated_before_steps) {
            freed_bytes += allocated_before_steps - allocated_after_steps;
        }
    }
    if (remaining > 0 && !exhausted) return;  // Keep the round for next tick.
    lock.unlock();
    Finish(service);
}

void MasterService::KeyPressureEviction::Finish(MasterService& service) {
    // Release the round's own memory before measuring it: the candidate queue
    // and the sampled-key set each hold up to 4096 key strings, and a verdict
    // taken while they are still allocated counts them as memory the
    // deletions failed to free. Nothing of the round survives this call,
    // except the stripe the next round is to start from.
    const auto last_stripe = position.stripe;
    ResetCursor(/*next_tenant=*/true);
    // The round's own allocations leave dirty pages behind, and without a
    // configured background thread they stay in the RSS until some later
    // burst of allocations happens to drive the decay.
    if (deleted > 0) PurgeJemallocArenas();

    const auto now = Clock::now();
    uint64_t after = 0;
    const bool after_ok = ReadRss(after);
    uint64_t allocated_after = 0;
    const bool allocated_ok =
        allocated_before != 0 && ReadAllocated(allocated_after);
    if (after_ok) rss_bytes = after;
    rss_valid = after_ok;
    next_sample = now + kRssInterval;

    // One verdict per round: a round that deleted nothing and did not move the
    // RSS made no progress; a sample that failed leaves the verdict unknown
    // and the streaks untouched.
    //
    // The drop is judged against two measures. The baseline of the current run
    // of rounds catches memory that is only returned after the round ended (a
    // round may report 100 -> 100 and the RSS fall to 95 twenty seconds later),
    // and the round's own start keeps a run that climbs and falls from being
    // paused: 100 -> 98 is progress, then 102 -> 99 and 103 -> 100 each fall
    // almost 3% but stay above the old baseline. Either measure reaching 1%
    // counts. The baseline is recorded on the first round of a run, so the
    // first ineffective round is what later rounds are compared against.
    const bool unknown = rss_before == 0 || !round_rss_ok || !after_ok;
    if (!unknown && no_effect_rss == 0) no_effect_rss = rss_before;
    const uint64_t baseline = no_effect_rss != 0 ? no_effect_rss : rss_before;
    const bool dropped =
        after_ok && baseline != 0 &&
        (static_cast<__uint128_t>(after) * 100 <=
             static_cast<__uint128_t>(baseline) * 99 ||
         static_cast<__uint128_t>(after) * 100 <=
             static_cast<__uint128_t>(rss_before) * 99);
    // Progress is the allocator's live bytes going down when they are
    // readable: a deleted key frees its metadata at once, while the RSS only
    // follows once a whole slab empties, which under a multi-threaded master
    // hardly ever happens for a ten percent cut. The RSS rule above serves a
    // build without the collector.
    const bool freed =
        deleted > 0 && (allocated_ok
                            ? freed_bytes > 0 ||
                                  allocated_after < allocated_before
                            : dropped);
    const char* result = "unknown";
    Clock::duration interval = kNoProgressInterval;
    if (!unknown) {
        if (freed) {
            no_progress = 0;
            no_effect = 0;
            no_effect_rss = after;
            interval = remaining == 0 ? kHealthyInterval : kSlowInterval;
        } else if (deleted == 0) {
            ++no_progress;
        } else {
            // Deleted objects but the run's RSS did not follow: hand out one
            // more attempt, then pause with a doubling interval.
            no_progress = 0;
            ++no_effect;
            if (no_effect < kIneffectiveRounds) {
                interval = kSlowInterval;
            } else {
                const auto doublings = static_cast<unsigned>(
                    std::min<uint64_t>(no_effect - kIneffectiveRounds, 4));
                interval = std::min(kPauseInterval * (1u << doublings),
                                    kMaxPauseInterval);
                LOG(WARNING)
                    << "action=key_pressure_ineffective round=" << round
                    << " streak=" << no_effect << " pause_s="
                    << std::chrono::duration_cast<std::chrono::seconds>(
                           interval)
                           .count()
                    << " deleted=" << deleted << " rss_before=" << rss_before
                    << " rss_after=" << after << " rss_baseline=" << baseline
                    << " threshold_bytes="
                    << service.key_pressure_config_.threshold_bytes
                    << " keys=" << service.GetKeyCount();
            }
        }
        result = remaining == 0 ? "done" : "shortfall";
    }
    if (deleted > 0) ++deleted_rounds;
    run_deleted += deleted;
    // A round that met its target sets the level the RSS must grow past
    // before another round is worth starting; a shortfall round clears that
    // level instead, since it did not get to delete what it meant to and
    // keeps the timed retry. A round without a final reading leaves it as it
    // was.
    if (after_ok) rearm_rss = remaining == 0 ? after : 0;
    if (!unknown && no_progress >= kBlockedStreak) {
        interval = kBlockedInterval;
        LOG(WARNING) << "action=key_pressure_blocked round=" << round
                     << " consecutive=" << no_progress
                     << " rss_bytes=" << rss_bytes << " threshold_bytes="
                     << service.key_pressure_config_.threshold_bytes
                     << " keys=" << service.GetKeyCount()
                     << " target=" << target
                     << " deleted_rounds=" << deleted_rounds;
    }
    LOG(INFO) << "action=key_pressure_finish round=" << round
              << " duration_ms="
              << std::chrono::duration_cast<std::chrono::milliseconds>(
                     now - started)
                     .count()
              << " deleted=" << deleted << " target=" << target
              << " remaining=" << remaining << " rss_before=" << rss_before
              << " rss_after=" << after << " result=" << result
              << " allocated_before=" << allocated_before
              << " allocated_after=" << allocated_after
              << " freed_bytes=" << freed_bytes
              << " run_deleted=" << run_deleted
              << " pin=" << skipped.pin << " lease=" << skipped.lease
              << " in_flight=" << skipped.in_flight
              << " unavailable=" << skipped.unavailable
              << " has_memory=" << skipped.has_memory
              << " cpu_only=" << skipped.cpu_only
              << " other_medium=" << skipped.other_medium
              << " group=" << skipped.group << " changed=" << skipped.changed
              << " duplicate=" << skipped.duplicate
              << " group_blocked=" << (group_blocked ? 1 : 0);

    next_check = now + interval;
    first_stripe =
        (first_stripe + last_stripe + 1) % route::ObjectRoute::kStripeCount;
    target = 0;
    remaining = 0;
    deleted = 0;
    rss_before = 0;
    allocated_before = 0;
    round_rss_ok = false;
    pass = Pass::Normal;
    tenant = 0;
    tenants.clear();
    ResetCursor(/*next_tenant=*/true);
}

void MasterService::RunKeyPressureRoundForTesting() {
    if (!key_pressure_.Start(*this)) return;
    {
        std::shared_lock<std::shared_mutex> lock(master_state_mutex_);
        while (key_pressure_.remaining > 0 && key_pressure_.Step(*this)) {
        }
    }
    key_pressure_.Finish(*this);
}

void MasterService::RunKeyPressureTickForTesting() {
    key_pressure_.Tick(*this);
}

void MasterService::SetKeyPressureRssForTesting(bool (*read_rss)(uint64_t&),
                                               uint64_t rss_bytes) {
    key_pressure_.read_rss = read_rss;
    // A round reads the cache, not the process, so prime it and keep the next
    // periodic sample from overwriting it straight away.
    key_pressure_.rss_bytes = rss_bytes;
    key_pressure_.rss_valid = true;
    key_pressure_.next_sample =
        KeyPressureEviction::Clock::now() + kRssInterval;
}

void MasterService::SetKeyPressureAllocatedForTesting(
    bool (*read_allocated)(uint64_t&)) {
    key_pressure_.read_allocated = read_allocated;
}

}  // namespace mooncake
