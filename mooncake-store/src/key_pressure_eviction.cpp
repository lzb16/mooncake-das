#include "master_service.h"

#include <glog/logging.h>

#include "allocator_metric.h"
#include "storage/distributed/immutable_bucket_allocator.h"
#include "storage/distributed/kvcs/kvcs_capacity_provider.h"

namespace mooncake {
namespace {
constexpr size_t kSampleWork = 4096;
constexpr size_t kFailureLimit = 3;
constexpr size_t kMaxGroup = 256;
constexpr auto kCheckInterval = std::chrono::seconds(1);
}  // namespace

bool MasterService::KeyPressureEviction::Start(MasterService& service) {
    const auto count = service.GetKeyCount();
    const bool keys_high = config.OverKeys(count);
    if (!keys_high && !config.rss_bytes) return false;
    uint64_t rss = 0;
    if (!read_rss) read_rss = ReadProcessRssBytes;
    const bool valid = read_rss(rss);
    if (!valid) {
        LOG_EVERY_N(WARNING, 60) << "action=key_pressure_rss_unavailable";
    }
    const bool rss_high =
        config.OverRss(valid ? std::optional(rss) : std::nullopt);
    if (valid && !rss_high) rss_guard = {};
    if (!count || (!keys_high && !rss_high)) return false;
    rss_only = rss_high && !keys_high;
    started = Clock::now();
    rss_before = rss;
    const auto budget = rss_only ? rss_guard.Budget(count, started) : count;
    if (!budget) {
        if (rss_guard.floor && count <= *rss_guard.floor) {
            LOG_EVERY_N(WARNING, 60)
                << "action=key_pressure_rss_floor keys=" << count
                << " retain_keys=" << *rss_guard.floor;
        }
        return false;
    }

    const auto usage = service.DfsUsage(true);
    if (!usage.enabled || !usage.capacity_bytes) {
        LOG_EVERY_N(WARNING, 60)
            << "action=key_pressure_deferred reason=dfs_capacity_unavailable"
            << " keys_high=" << keys_high << " rss_high=" << rss_high;
        return false;
    }
    const auto cpu = service.segment_manager_.GetMemoryUsage().capacity_bytes;
    plan = config.Plan(count, cpu, usage.capacity_bytes, budget);
    cpu_bytes = dfs_bytes = 0;
    consecutive_failures = ready = 0;
    bucket_index = bin = offset = 0;
    route_done = source_done = truncated = false;
    refill_after.reset();
    rejected_groups.clear();
    buckets.clear();
    if (auto* allocator = service.bucket_allocator_.get()) {
        buckets = allocator->ColdBucketIds();
    }
    remaining = plan;
    pass = Pass::Exclusive;
    tenant = failed_deletes = busy_deletes = 0;
    skipped = {};
    position = {};
    position.start_stripe = first_stripe;
    tenants.clear();
    candidates.clear();
    service.VisitNamespaces([&](const TenantId& id, metadata::Namespace&) {
        tenants.push_back(id);
    });
    ++round;
    LOG(INFO) << "action=key_pressure_start round=" << round << " unix_ms="
              << std::chrono::duration_cast<std::chrono::milliseconds>(
                     std::chrono::system_clock::now().time_since_epoch())
                     .count()
              << " keys_high=" << keys_high << " rss_high=" << rss_high
              << " keys=" << count << " key_threshold=" << config.keys
              << " rss_valid=" << valid << " rss_bytes=" << rss
              << " rss_threshold=" << config.rss_bytes
              << " cpu_capacity=" << cpu
              << " dfs_capacity=" << usage.capacity_bytes
              << " cpu_plan=" << plan.cpu << " dfs_plan=" << plan.dfs;
    return true;
}

bool MasterService::KeyPressureEviction::Eligible(
    MasterService& service, const metadata::ObjectView& view,
    const route::ObjectState& state, KeyPressureConfig::Quota& available) {
    const auto& metadata = view.metadata();
    auto now = std::chrono::system_clock::now();
    const bool fallback =
        pass == Pass::SoftExclusive || pass == Pass::SoftMixed;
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
    const bool soft = service.IsSoftPinActive(view, now);
    if (soft && !fallback) {
        ++skipped.pin;
        return false;
    }
    // A group can contain both ordinary and soft-pinned members. Ungrouped
    // ordinary keys already had their turn, including failed provider calls.
    if (fallback && !soft && !metadata.IsGrouped()) return false;

    bool cpu = false;
    bool dfs = false;
    for (const auto& replica : metadata.GetAllReplicas()) {
        if (replica.is_busy() || !service.IsReplicaReadable(replica)) {
            ++skipped.unavailable;
            return false;
        }
        if (replica.is_memory_replica()) {
            cpu = true;
        } else if (replica.is_dfs_replica()) {
            dfs = true;
        } else {
            ++skipped.other_medium;
            return false;
        }
    }
    if (!cpu && !dfs) return false;
    if (cpu && dfs) {
        if (pass == Pass::Exclusive || pass == Pass::SoftExclusive)
            return false;
        cpu = available.cpu > available.dfs;
    }
    auto& quota = cpu ? available.cpu : available.dfs;
    if (!quota) {
        ++skipped.quota;
        return false;
    }
    --quota;
    return true;
}

bool MasterService::KvcsDeletePending(const TenantId& tenant,
                                      const std::string& key) {
    if (!tenant.IsDefault() || !key_pressure_.config.Enabled() || !use_kvcs_)
        return false;
    std::lock_guard lock(key_pressure_.pending_mutex);
    return key_pressure_.pending_key == key;
}

bool MasterService::KeyPressureEviction::DeleteKvcs(
    MasterService& service, metadata::Namespace& ns,
    std::vector<route::WriteGuard>& holds,
    std::shared_lock<std::shared_mutex>& state_lock) {
    // The provider has no atomic multi-key delete. Leave such groups intact.
    if (holds.size() != 1 || !ns.id().IsDefault()) {
        ++skipped.group;
        return false;
    }
    std::unique_lock maintenance(service.kvcs_maintenance_mutex_,
                                 std::defer_lock);
    if (service.kvcs_maintenance_waiting_ || !maintenance.try_lock()) {
        ++busy_deletes;
        retry_candidate = true;
        return false;
    }
    const auto ref = holds.front().ref();
    {
        std::lock_guard lock(pending_mutex);
        pending_key = ref.key;
    }
    holds.front().metadata().VisitReplicas(
        &Replica::fn_is_completed, [](Replica& r) { r.mark_removed(); });
    holds.clear();
    // Serving instances cannot re-enter restore. The owning service joins
    // this worker before destroying namespaces or the provider.
    state_lock.unlock();
    bool deleted = false;
    try {
        if (!service.key_pressure_stopped_ && service.eviction_running_) {
            auto result =
                service.dfs_kvcs_capacity_provider_->DeleteObject(ref.key);
            deleted = result.has_value();
            if (!deleted) {
                LOG_EVERY_N(WARNING, 100)
                    << "action=key_pressure_kvcs_delete_failed error="
                    << toString(result.error());
            }
        }
    } catch (const std::exception& error) {
        LOG_EVERY_N(WARNING, 100)
            << "action=key_pressure_kvcs_delete_failed exception="
            << error.what();
    }
    state_lock.lock();
    auto current = ns.objects.Write(ref);
    {
        std::lock_guard lock(pending_mutex);
        pending_key.reset();
    }
    if (!deleted) {
        ++failed_deletes;
        ++consecutive_failures;
        if (current) {
            current->metadata().VisitReplicas(
                [](const Replica& r) {
                    return r.status() == ReplicaStatus::REMOVED;
                },
                [](Replica& r) { r.cancel_remove(); });
        }
        return false;
    }
    consecutive_failures = 0;
    if (!current) {
        ++skipped.changed;
        return false;
    }
    holds.push_back(std::move(*current));
    return true;
}

void MasterService::KeyPressureEviction::Erase(MasterService& service,
                                               metadata::Namespace& ns,
                                               const route::WriteGuard& hold) {
    // Logical bytes retired from the route. A bucket tombstone does not
    // release the backing file until the entire bucket is reclaimed.
    for (const auto& r : hold.metadata().GetAllReplicas()) {
        if (r.is_memory_replica()) cpu_bytes += r.get_memory_buffer_size();
        if (r.is_dfs_replica()) dfs_bytes += r.get_dfs_data().object_size;
    }
    service.EraseMetadata(ns, hold, EraseMode::kFull);
}

void MasterService::KeyPressureEviction::Apply(
    MasterService& service, metadata::Namespace& ns,
    const route::ObjectRef& ref,
    std::shared_lock<std::shared_mutex>& state_lock) {
    if (service.key_pressure_stopped_) return;
    auto first = ns.objects.TryWrite(ref.key);
    if (!first || first->generation() != ref.generation) {
        ++skipped.changed;
        return;
    }
    // Most objects are independent. Avoid allocating a group or a list of
    // replica IDs for each local deletion.
    if (!first->metadata().IsGrouped() &&
        !(service.use_kvcs_ &&
          first->metadata().HasReplica(&Replica::fn_is_dfs_replica))) {
        auto available = remaining;
        if (Eligible(service, ns.View(*first), first->state(), available)) {
            Erase(service, ns, *first);
            remaining = available;
        }
        return;
    }

    std::vector<route::WriteGuard> holds;
    holds.push_back(std::move(*first));
    const auto group = holds.front().metadata().GroupId();
    auto reject_group = [&] {
        if (!group.empty() && rejected_groups.size() < kSampleWork) {
            rejected_groups.insert(group);
        }
    };
    if (!group.empty()) {
        if (rejected_groups.contains(group)) return;
        auto members = ns.objects.GroupMembers(group, kMaxGroup);
        if (members.empty() || members.size() > remaining.cpu + remaining.dfs) {
            ++skipped.group;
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
            return;
        }
    }

    // Reserve against a private copy. Commit only after all publications
    // have left the route. No other worker owns this round's counters.
    auto available = remaining;
    bool remote = false;
    // Allocate exclusive group members first so a mixed member cannot
    // consume the only slot a later exclusive member could use.
    auto reserve = [&](const route::WriteGuard& hold) {
        return Eligible(service, ns.View(hold), hold.state(), available);
    };
    std::vector<size_t> mixed;
    for (size_t i = 0; i < holds.size(); ++i) {
        const auto& metadata = holds[i].metadata();
        const bool dfs = metadata.HasReplica(&Replica::fn_is_dfs_replica);
        remote |= service.use_kvcs_ && dfs;
        if (dfs && metadata.HasReplica(&Replica::fn_is_memory_replica)) {
            mixed.push_back(i);
        } else if (!reserve(holds[i])) {
            reject_group();
            return;
        }
    }
    for (auto index : mixed) {
        if (!reserve(holds[index])) {
            reject_group();
            return;
        }
    }
    if (service.key_pressure_stopped_) return;
    if (remote && holds.size() > 1) {
        ++skipped.group;
        reject_group();
        return;
    }
    if (remote && !DeleteKvcs(service, ns, holds, state_lock)) return;
    for (const auto& hold : holds) {
        Erase(service, ns, hold);
    }
    remaining = available;
}

void MasterService::KeyPressureEviction::Sample(MasterService& service,
                                                metadata::Namespace& ns) {
    auto* allocator = service.bucket_allocator_.get();
    const bool mixed_pass = pass == Pass::Mixed || pass == Pass::SoftMixed;
    const bool soft_pass =
        pass == Pass::SoftExclusive || pass == Pass::SoftMixed;
    if (!source_done && bin == 0 && offset == 0 && !refill_after &&
        !remaining.dfs && !mixed_pass) {
        bucket_index = buckets.size();
    }
    const bool from_bucket =
        allocator && ns.id().IsDefault() && bucket_index < buckets.size();
    if (source_done) {
        // If a shortlist was truncated and did not fill the quota, revisit
        // the same source and process its warmer tail one window at a time.
        if (refill_after && truncated) {
            truncated = source_done = false;
            bin = offset = 0;
            position = {};
            position.start_stripe = first_stripe;
        } else {
            source_done = false;
            refill_after.reset();
            if (from_bucket) {
                ++bucket_index;
                bin = offset = 0;
            } else {
                route_done = true;
            }
            return;
        }
    }
    const auto now = std::chrono::system_clock::now();
    auto consider = [&](const std::string& key, route::Generation generation,
                        const ObjectMetadata& metadata,
                        const route::ObjectState& state) {
        if (state.HasWorkInFlight()) {
            ++skipped.in_flight;
            return;
        }
        if (metadata.IsHardPinned() ||
            (!soft_pass && metadata.GetCommittedSoftPinTimeout() > now)) {
            ++skipped.pin;
            return;
        }
        const auto expiry = metadata.EvictionDeadline();
        if (expiry > now) {
            ++skipped.lease;
            return;
        }
        const bool cpu = metadata.HasReplica(&Replica::fn_is_memory_replica);
        const bool dfs = metadata.HasReplica(&Replica::fn_is_dfs_replica);
        if (allocator && dfs && !from_bucket) return;
        if ((cpu && dfs) != mixed_pass) return;
        if (!(cpu && remaining.cpu) && !(dfs && remaining.dfs)) {
            ++skipped.quota;
            return;
        }
        const auto& group = metadata.GroupId();
        if (!group.empty()) {
            if (rejected_groups.contains(group)) return;
            const auto size = ns.objects.GroupMemberCount(group);
            const auto limit =
                service.use_kvcs_ && dfs
                    ? 1
                    : std::min<uint64_t>(kMaxGroup,
                                         remaining.cpu + remaining.dfs);
            if (!size || size > limit ||
                service.weight_manager_.IsManagedGroup(group)) {
                ++skipped.group;
                if (rejected_groups.size() < kSampleWork)
                    rejected_groups.insert(group);
                return;
            }
        }
        for (const auto& replica : metadata.GetAllReplicas()) {
            if (!replica.is_memory_replica() && !replica.is_dfs_replica()) {
                ++skipped.other_medium;
                return;
            }
            if (replica.is_busy() || !service.IsReplicaReadable(replica)) {
                ++skipped.unavailable;
                return;
            }
        }
        Candidate candidate{{key, generation}, expiry};
        if (!refill_after || *refill_after < candidate) {
            candidates.push_back(std::move(candidate));
        }
    };

    bool end_of_source = false;
    if (from_bucket) {
        // Drop the bucket lock before looking up any route slot. A key may
        // have been reallocated since the bucket was sampled.
        const auto id = buckets[bucket_index];
        std::vector<ImmutableBucketAllocator::PressureEntry> entries;
        end_of_source =
            allocator->SampleBucket(id, bin, offset, kSampleWork, entries);
        for (const auto& entry : entries) {
            auto read = ns.objects.TryInspect(entry.key);
            if (!read) continue;
            const bool same =
                read->metadata().HasReplica([&](const Replica& replica) {
                    if (!replica.is_dfs_replica()) return false;
                    const auto& data = replica.get_dfs_data();
                    return data.shard_idx == id &&
                           data.allocation_generation == entry.generation;
                });
            if (same)
                consider(entry.key, read->generation(), read->metadata(),
                         read->state());
        }
    } else if (allocator && (mixed_pass || !remaining.cpu)) {
        route_done = true;
        return;
    } else {
        ns.objects.Sample(position, kSampleWork, consider);
        end_of_source = position.stripe == route::ObjectRoute::kStripeCount;
    }

    // Small quotas compete across all windows of this source. Larger
    // rounds drain the coldest fraction and carry the rest into the next
    // window. The bounded shortlist never retains any route locks.
    source_done = end_of_source;
    if (refill_after) {
        std::sort(candidates.rbegin(), candidates.rend());
        ready = candidates.size();
        return;
    }

    auto colder = [](const Candidate& a, const Candidate& b) { return a < b; };
    const auto left = remaining.cpu + remaining.dfs;
    if (!end_of_source && candidates.size() < 2 * kSampleWork) return;
    if (candidates.size() > kSampleWork && left <= kSampleWork) {
        std::nth_element(candidates.begin(), candidates.begin() + kSampleWork,
                         candidates.end(), colder);
        candidates.resize(kSampleWork);
        truncated = true;
    }
    if (!end_of_source && left <= kSampleWork) return;
    std::sort(candidates.rbegin(), candidates.rend(), colder);
    ready = candidates.size();
    if (end_of_source) {
        if (truncated && !candidates.empty()) refill_after = candidates.front();
    } else {
        // Keep the rest for the next window. Draining at least one quarter
        // bounds the retained candidates even without truncating the tail.
        ready = std::max<uint64_t>(ready / 4, config.Plan(ready, 0, 1).dfs);
    }
}

void MasterService::KeyPressureEviction::Tick(MasterService& service) {
    const auto now = Clock::now();
    if (service.key_pressure_stopped_ || now < next_check) return;
    std::shared_lock lock(service.master_state_mutex_);
    if (!service.AdmitsBusinessWorkers() ||
        service.GetRestoreLifecycleState() != RestoreLifecycleState::kServing ||
        service.dfs_root_recovery_in_progress_ ||
        (service.dfs_filter_mode_.load() & 1)) {
        return;
    }
    if (remaining.Empty()) {
        next_check = now + kCheckInterval;
        if (!Start(service)) return;
        next_check = now;
    } else if (!service.enable_dfs_) {
        next_check = now + kCheckInterval;
        return;
    }

    const auto deadline = now + std::chrono::milliseconds(4);
    while (!remaining.Empty() && service.eviction_running_ &&
           !service.key_pressure_stopped_ &&
           consecutive_failures < kFailureLimit) {
        if (Clock::now() >= deadline) return;
        if (tenant == tenants.size()) {
            if (pass == Pass::Exclusive) {
                pass = Pass::Mixed;
            } else if (pass == Pass::Mixed &&
                       service.allow_evict_soft_pinned_objects_) {
                pass = Pass::SoftExclusive;
            } else if (pass == Pass::SoftExclusive) {
                pass = Pass::SoftMixed;
            } else {
                break;
            }
            tenant = 0;
            continue;
        }
        auto* ns = service.namespaces_.Lookup(tenants[tenant]);
        if (!ns || (route_done && ready == 0)) {
            ++tenant;
            position = {};
            position.start_stripe = first_stripe;
            route_done = source_done = truncated = false;
            refill_after.reset();
            rejected_groups.clear();
            bucket_index = bin = offset = ready = 0;
            candidates.clear();
            continue;
        }
        if (ready) {
            retry_candidate = false;
            Apply(service, *ns, candidates.back().ref, lock);
            if (retry_candidate) {
                next_check = Clock::now() + std::chrono::milliseconds(25);
                return;
            }
            candidates.pop_back();
            --ready;
        } else {
            Sample(service, *ns);
        }
    }
    lock.unlock();
    Finish();
}

void MasterService::KeyPressureEviction::Finish() {
    const auto now = Clock::now();
    uint64_t after = 0;
    const bool valid = read_rss(after);
    const auto completed = plan.cpu + plan.dfs - remaining.cpu - remaining.dfs;
    if (valid && !config.OverRss(after)) {
        rss_guard = {};
    } else if (rss_only && completed) {
        rss_guard.Observe(rss_before,
                          valid ? std::optional(after) : std::nullopt, now);
        if (rss_guard.misses) {
            LOG(WARNING) << "action=key_pressure_rss_no_progress round="
                         << round << " misses=" << rss_guard.misses
                         << " suspended="
                         << (rss_guard.misses >= RssEvictionGuard::kMaxMisses)
                         << " retain_keys=" << rss_guard.floor.value_or(0);
        }
    }
    const bool abort = consecutive_failures >= kFailureLimit;
    if (abort)
        LOG(WARNING) << "action=key_pressure_abort reason=kvcs_failures round="
                     << round;
    LOG(INFO) << "action=key_pressure_finish round=" << round << " duration_ms="
              << std::chrono::duration_cast<std::chrono::milliseconds>(now -
                                                                       started)
                     .count()
              << " rss_before=" << rss_before << " rss_after=" << after
              << " rss_after_valid=" << valid
              << " cpu_released_bytes=" << cpu_bytes
              << " dfs_logical_released_bytes=" << dfs_bytes
              << " reserved=0 completed=" << completed
              << " cpu_deleted=" << plan.cpu - remaining.cpu
              << " dfs_deleted=" << plan.dfs - remaining.dfs
              << " cpu_shortfall=" << remaining.cpu
              << " dfs_shortfall=" << remaining.dfs << " pin=" << skipped.pin
              << " lease=" << skipped.lease
              << " in_flight=" << skipped.in_flight
              << " unavailable=" << skipped.unavailable
              << " other_medium=" << skipped.other_medium
              << " group=" << skipped.group << " changed=" << skipped.changed
              << " quota=" << skipped.quota
              << " delete_failures=" << failed_deletes
              << " delete_busy=" << busy_deletes;
    first_stripe =
        (first_stripe + position.stripe + 1) % route::ObjectRoute::kStripeCount;
    remaining = {};
    candidates.clear();
    next_check = now + (abort ? 30 : completed ? 1 : 5) * kCheckInterval;
}

}  // namespace mooncake
