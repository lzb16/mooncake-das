#include "master_service.h"

#include <glog/logging.h>

#include "allocator_metric.h"
#include "storage/distributed/kvcs/kvcs_capacity_provider.h"

namespace mooncake {
namespace {
constexpr size_t kSampleWork = 4096;
constexpr size_t kMaxGroup = 256;
constexpr auto kCheckInterval = std::chrono::seconds(1);
}  // namespace

bool MasterService::KeyPressureEviction::Start(MasterService& service) {
    const auto count = service.GetKeyCount();
    if (!count) return false;
    const bool keys_high = config.OverKeys(count);
    if (!keys_high && !config.rss_bytes) return false;
    uint64_t rss = 0;
    const bool valid = ReadProcessRssBytes(rss);
    if (!valid) {
        LOG_EVERY_N(WARNING, 60) << "action=key_pressure_rss_unavailable";
    }
    const bool rss_high =
        config.OverRss(valid ? std::optional(rss) : std::nullopt);
    if (!keys_high && !rss_high) return false;

    const auto usage = service.DfsUsage(true);
    if (!usage.enabled || !usage.capacity_bytes) {
        LOG_EVERY_N(WARNING, 60)
            << "action=key_pressure_deferred reason=dfs_capacity_unavailable"
            << " keys_high=" << keys_high << " rss_high=" << rss_high;
        return false;
    }
    const auto cpu = service.segment_manager_.GetMemoryUsage().capacity_bytes;
    plan = config.Plan(count, cpu, usage.capacity_bytes);
    remaining = plan;
    pass = Pass::Exclusive;
    tenant = failed_deletes = 0;
    skipped = {};
    position = {};
    tenants.clear();
    candidates.clear();
    service.VisitNamespaces([&](const TenantId& id, metadata::Namespace&) {
        tenants.push_back(id);
    });
    ++round;
    LOG(INFO) << "action=key_pressure_start round=" << round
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

bool MasterService::KvcsDeletePending(const std::string& key) {
    if (!key_pressure_.config.Enabled() || !use_kvcs_) return false;
    std::lock_guard lock(key_pressure_.pending_mutex);
    return key_pressure_.pending_key == key;
}

bool MasterService::KeyPressureEviction::DeleteKvcs(
    MasterService& service, metadata::Namespace& ns,
    std::vector<route::WriteGuard>& holds) {
    // The provider has no atomic multi-key delete. Leave such groups intact.
    if (holds.size() != 1) {
        ++skipped.group;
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
    bool deleted = false;
    try {
        auto result =
            service.dfs_kvcs_capacity_provider_->DeleteObject(ref.key);
        deleted = result.has_value();
        if (!deleted) {
            LOG_EVERY_N(WARNING, 100)
                << "action=key_pressure_kvcs_delete_failed error="
                << toString(result.error());
        }
    } catch (const std::exception& error) {
        LOG_EVERY_N(WARNING, 100)
            << "action=key_pressure_kvcs_delete_failed exception="
            << error.what();
    }
    auto current = ns.objects.Write(ref);
    {
        std::lock_guard lock(pending_mutex);
        pending_key.reset();
    }
    if (!deleted) {
        ++failed_deletes;
        if (current) {
            current->metadata().VisitReplicas(
                [](const Replica& r) {
                    return r.status() == ReplicaStatus::REMOVED;
                },
                [](Replica& r) { r.cancel_remove(); });
        }
        return false;
    }
    if (!current) {
        ++skipped.changed;
        return false;
    }
    holds.push_back(std::move(*current));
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
    // Most objects are independent. Avoid allocating a group or a list of
    // replica IDs for each local deletion.
    if (!first->metadata().IsGrouped() &&
        !(service.use_kvcs_ &&
          first->metadata().HasReplica(&Replica::fn_is_dfs_replica))) {
        auto available = remaining;
        if (Eligible(service, ns.View(*first), first->state(), available)) {
            service.EraseMetadata(ns, *first, EraseMode::kFull);
            remaining = available;
        }
        return;
    }

    std::vector<route::WriteGuard> holds;
    holds.push_back(std::move(*first));
    const auto group = holds.front().metadata().GroupId();
    if (!group.empty()) {
        auto members = ns.objects.GroupMembers(group, kMaxGroup);
        if (members.empty() || members.size() > remaining.cpu + remaining.dfs) {
            ++skipped.group;
            return;
        }
        for (const auto& key : members) {
            if (key == ref.key) continue;
            auto member = ns.objects.TryWrite(key);
            if (!member || member->metadata().GroupId() != group) return;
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
            return;
        }
    }
    for (auto index : mixed) {
        if (!reserve(holds[index])) return;
    }
    if (remote && !DeleteKvcs(service, ns, holds)) return;
    for (const auto& hold : holds) {
        service.EraseMetadata(ns, hold, EraseMode::kFull);
    }
    remaining = available;
}

void MasterService::KeyPressureEviction::Tick(MasterService& service) {
    const auto now = Clock::now();
    if (now < next_check) return;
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
    while (!remaining.Empty() && service.eviction_running_) {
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
        if (!ns) {
            ++tenant;
            position = {};
            candidates.clear();
            continue;
        }
        if (!candidates.empty()) {
            Apply(service, *ns, candidates.back().ref);
            candidates.pop_back();
            continue;
        }
        if (position.stripe == route::ObjectRoute::kStripeCount) {
            ++tenant;
            position = {};
            continue;
        }
        const auto sampled_at = std::chrono::system_clock::now();
        ns->objects.Sample(
            position, kSampleWork,
            [&](const std::string& key, route::Generation generation,
                const ObjectMetadata& metadata,
                const route::ObjectState& state) {
                if (state.HasWorkInFlight()) {
                    ++skipped.in_flight;
                    return;
                }
                if (metadata.IsHardPinned()) {
                    ++skipped.pin;
                    return;
                }
                auto expiry = metadata.EvictionDeadline();
                if (expiry > sampled_at) {
                    ++skipped.lease;
                    return;
                }
                const bool cpu =
                    metadata.HasReplica(&Replica::fn_is_memory_replica);
                const bool dfs =
                    metadata.HasReplica(&Replica::fn_is_dfs_replica);
                if (!(cpu && remaining.cpu) && !(dfs && remaining.dfs)) {
                    ++skipped.quota;
                    return;
                }
                const bool mixed = cpu && dfs;
                const bool mixed_pass =
                    pass == Pass::Mixed || pass == Pass::SoftMixed;
                if (mixed != mixed_pass) return;
                candidates.push_back({{key, generation}, expiry});
            });
        std::sort(candidates.begin(), candidates.end(),
                  [](const Candidate& a, const Candidate& b) {
                      return a.deadline > b.deadline;
                  });
    }

    const auto completed = plan.cpu + plan.dfs - remaining.cpu - remaining.dfs;
    LOG(INFO) << "action=key_pressure_finish round=" << round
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
              << " delete_failures=" << failed_deletes;
    remaining = {};
    candidates.clear();
    next_check =
        Clock::now() + (completed ? kCheckInterval : 5 * kCheckInterval);
}

}  // namespace mooncake
