#include "raft/core/raft_node.h"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "raft/core/raft_node_internal.h"
#include "raft/runtime/logging.h"
#include "raft/service/raft_service_impl.h"
#include "raft/replication/replicator.h"
#include "raft/snapshot/snapshot_storage.h"

namespace raftdemo
{
  using namespace raft_internal;

  namespace
  {
    struct SnapshotAppliedBoundary
    {
      std::uint64_t index{0};
      std::uint64_t term{0};
    };

    std::optional<SnapshotAppliedBoundary> ResolveLoadedSnapshotAppliedBoundary(
        const IStateMachine &state_machine,
        const std::uint64_t expected_index,
        const std::uint64_t expected_term,
        std::string *reason)
    {
      const std::optional<AppliedBoundary> boundary = state_machine.GetAppliedBoundary();
      if (!boundary.has_value())
      {
        return SnapshotAppliedBoundary{expected_index, expected_term};
      }
      if (boundary->index != expected_index || boundary->term != expected_term)
      {
        if (reason != nullptr)
        {
          std::ostringstream oss;
          oss << "snapshot boundary mismatch, expected_index=" << expected_index
              << ", expected_term=" << expected_term
              << ", restored_index=" << boundary->index
              << ", restored_term=" << boundary->term;
          *reason = oss.str();
        }
        return std::nullopt;
      }
      return SnapshotAppliedBoundary{boundary->index, boundary->term};
    }
  } // namespace

  void RaftNode::ResetSnapshotTimerLocked()
  {
    if (snapshot_timer_id_)
    {
      scheduler_.Cancel(*snapshot_timer_id_);
      snapshot_timer_id_.reset();
    }

    if (!snapshot_config_.enabled || snapshot_config_.snapshot_interval.count() <= 0)
    {
      return;
    }

    auto weak = weak_from_this();
    snapshot_timer_id_ = scheduler_.ScheduleAfter(snapshot_config_.snapshot_interval, [weak]
                                                  {
      if (auto self = weak.lock())
      {
        self->OnSnapshotTimer();
      } });
  }

  void RaftNode::OnSnapshotTimer()
  {
    if (!running_.load())
    {
      return;
    }

    {
      std::lock_guard<std::mutex> lk(mu_);
      if (!running_.load())
      {
        return;
      }
      MaybeScheduleSnapshotLocked(true);
      if (running_.load())
      {
        ResetSnapshotTimerLocked();
      }
    }
  }

  bool RaftNode::SendInstallSnapshotToPeer(int peer_id,
                                           std::uint64_t term,
                                           SnapshotProgress *progress)
  {
    if (progress != nullptr)
    {
      *progress = SnapshotProgress{};
    }

    SnapshotMeta meta;
    std::string error;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (!running_.load() || role_ != Role::kLeader || current_term_ != term)
      {
        return false;
      }
      meta.last_included_index = last_snapshot_index_;
      meta.last_included_term = last_snapshot_term_;
    }

    if (snapshot_storage_ == nullptr || meta.last_included_index == 0)
    {
      return false;
    }

    std::vector<SnapshotMeta> snapshots;
    if (!snapshot_storage_->ListSnapshots(&snapshots, &error))
    {
      Log(NodeTag(config_.node_id), "list snapshots before install failed: ", error);
      return false;
    }

    bool found = false;
    for (const auto &candidate : snapshots)
    {
      if (candidate.last_included_index == meta.last_included_index &&
          candidate.last_included_term == meta.last_included_term)
      {
        meta = candidate;
        found = true;
        break;
      }
    }
    if (!found && !snapshots.empty())
    {
      meta = snapshots.front();
      found = true;
    }
    if (!found)
    {
      return false;
    }

    if (progress != nullptr)
    {
      progress->last_snapshot_index = meta.last_included_index;
      progress->last_snapshot_term = meta.last_included_term;
    }

    std::ifstream in(meta.snapshot_path, std::ios::binary);
    if (!in.is_open())
    {
      Log(NodeTag(config_.node_id), "open snapshot for install failed: ", meta.snapshot_path);
      return false;
    }
    std::string snapshot_data((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    if (!in.good() && !in.eof())
    {
      Log(NodeTag(config_.node_id), "read snapshot for install failed: ", meta.snapshot_path);
      return false;
    }

    raft::InstallSnapshotRequest request;
    request.set_term(term);
    request.set_leader_id(config_.node_id);
    request.set_last_included_index(meta.last_included_index);
    request.set_last_included_term(meta.last_included_term);
    request.set_snapshot_data(snapshot_data);

    auto response = InstallSnapshotRpc(peer_id, request);
    if (!response.has_value())
    {
      return false;
    }

    std::lock_guard<std::mutex> lk(mu_);
    if (response->term() > current_term_)
    {
      BecomeFollowerLocked(response->term(), -1,
                           "peer replied higher term in InstallSnapshot");
      return false;
    }
    if (!running_.load() || role_ != Role::kLeader || current_term_ != term)
    {
      return false;
    }
    if (!response->success())
    {
      auto &next_index = next_index_[peer_id];
      const std::uint64_t hinted_next = SafeAddOne(response->last_log_index());
      if (progress != nullptr)
      {
        progress->last_log_index = response->last_log_index();
      }
      if (hinted_next > 0)
      {
        next_index = hinted_next;
      }
      return false;
    }

    auto &match_index = match_index_[peer_id];
    auto &next_index = next_index_[peer_id];
    match_index = std::max<std::uint64_t>(match_index, meta.last_included_index);
    next_index = std::max<std::uint64_t>(next_index, SafeAddOne(meta.last_included_index));
    auto &snapshot_progress = peer_snapshot_progress_[peer_id];
    const std::uint64_t previous_snapshot_index = snapshot_progress.last_snapshot_index;
    if (meta.last_included_index > previous_snapshot_index)
    {
      snapshot_progress.last_snapshot_index = meta.last_included_index;
      snapshot_progress.last_snapshot_term = meta.last_included_term;
    }
    else if (meta.last_included_index == previous_snapshot_index)
    {
      snapshot_progress.last_snapshot_term =
          std::max<std::uint64_t>(snapshot_progress.last_snapshot_term,
                                  meta.last_included_term);
    }
    snapshot_progress.last_applied_index =
        std::max<std::uint64_t>(snapshot_progress.last_applied_index,
                                meta.last_included_index);
    snapshot_progress.last_log_index =
        std::max<std::uint64_t>(snapshot_progress.last_log_index,
                                response->last_log_index());
    if (progress != nullptr)
    {
      *progress = snapshot_progress;
    }
    return true;
  }

  void RaftNode::OnInstallSnapshot(const raft::InstallSnapshotRequest &request,
                                   raft::InstallSnapshotResponse *response)
  {
    response->set_success(false);
    {
      std::lock_guard<std::mutex> lk(mu_);
      response->set_term(current_term_);
      response->set_last_log_index(LastLogIndexLocked());
    }

    if (!snapshot_config_.enabled || snapshot_storage_ == nullptr || state_machine_ == nullptr)
    {
      response->set_message("snapshot is disabled");
      return;
    }

    {
      std::lock_guard<std::mutex> lk(mu_);
      response->set_term(current_term_);
      response->set_last_log_index(LastLogIndexLocked());

      if (request.term() < current_term_)
      {
        response->set_message("stale term");
        return;
      }

      if (request.term() > current_term_ || role_ != Role::kFollower ||
          leader_id_ != request.leader_id())
      {
        if (!BecomeFollowerLocked(request.term(), request.leader_id(), "received install snapshot"))
        {
          response->set_term(current_term_);
          response->set_message("persist higher term failed");
          return;
        }
      }
      else
      {
        leader_id_ = request.leader_id();
        ResetElectionTimerLocked();
      }

      if (request.last_included_index() <= last_snapshot_index_)
      {
        response->set_term(current_term_);
        response->set_success(true);
        response->set_last_log_index(LastLogIndexLocked());
        response->set_message("snapshot already installed");
        return;
      }
    }

    std::error_code ec;
    std::filesystem::create_directories(snapshot_config_.snapshot_dir, ec);
    if (ec)
    {
      response->set_message("create snapshot directory failed: " + ec.message());
      return;
    }

    const std::filesystem::path temp_path = std::filesystem::path(snapshot_config_.snapshot_dir) /
                                            ("install_snapshot_node_" + std::to_string(config_.node_id) + ".bin.tmp");
    {
      std::ofstream out(temp_path, std::ios::binary | std::ios::trunc);
      if (!out.is_open())
      {
        response->set_message("open install snapshot temp file failed");
        return;
      }
      const std::string &data = request.snapshot_data();
      if (!data.empty())
      {
        out.write(data.data(), static_cast<std::streamsize>(data.size()));
      }
      out.flush();
      if (!out)
      {
        response->set_message("write install snapshot temp file failed");
        return;
      }
    }

    SnapshotMeta saved_meta;
    std::string save_error;
    if (!snapshot_storage_->SaveSnapshotFile(temp_path.string(), request.last_included_index(),
                                             request.last_included_term(), &saved_meta, &save_error))
    {
      response->set_message("persist installed snapshot failed: " + save_error);
      std::filesystem::remove(temp_path, ec);
      return;
    }

    {
      std::lock_guard<std::mutex> apply_lk(apply_mu_);
      SnapshotResult load_result = state_machine_->LoadSnapshot(saved_meta.snapshot_path);
      if (!load_result.Ok())
      {
        response->set_message("load installed snapshot failed: " + load_result.message);
        return;
      }

      std::string boundary_error;
      const auto boundary = ResolveLoadedSnapshotAppliedBoundary(
          *state_machine_,
          request.last_included_index(),
          request.last_included_term(),
          &boundary_error);
      if (!boundary.has_value())
      {
        response->set_message("load installed snapshot boundary check failed: " + boundary_error);
        return;
      }

      std::lock_guard<std::mutex> lk(mu_);
      if (request.term() < current_term_)
      {
        response->set_term(current_term_);
        response->set_message("term changed while installing snapshot");
        return;
      }

      // 快照文件已持久化：登记安全边界后再压缩 WAL 前缀。
      storage_->SetSnapshotSafeIndex(boundary->index);
      CompactLogPrefixLocked(boundary->index, boundary->term);
      commit_index_ = std::max<std::uint64_t>(commit_index_, boundary->index);
      last_applied_ = boundary->index;

      std::string persist_error;
      if (!PersistSnapshotCompactedLocked(boundary->index, &persist_error))
      {
        response->set_term(current_term_);
        response->set_last_log_index(LastLogIndexLocked());
        response->set_message("persist installed snapshot raft state failed: " + persist_error);
        return;
      }

      response->set_term(current_term_);
      response->set_success(true);
      response->set_last_log_index(LastLogIndexLocked());
      response->set_message("snapshot installed");
    }

    std::string prune_error;
    if (!snapshot_storage_->PruneSnapshots(snapshot_config_.max_snapshot_count, &prune_error) &&
        !prune_error.empty())
    {
      Log(NodeTag(config_.node_id), "prune snapshots after install failed: ", prune_error);
    }
  }

  void RaftNode::StartSnapshotWorker()
  {
    std::lock_guard<std::mutex> lk(snapshot_mu_);
    snapshot_worker_stop_ = false;
    if (snapshot_worker_.joinable())
    {
      return;
    }
    snapshot_worker_ = std::thread(&RaftNode::SnapshotWorkerLoop, this);
  }

  void RaftNode::StopSnapshotWorker()
  {
    {
      std::lock_guard<std::mutex> lk(snapshot_mu_);
      snapshot_worker_stop_ = true;
      snapshot_pending_ = false;
    }
    snapshot_cv_.notify_all();
    if (snapshot_worker_.joinable())
    {
      snapshot_worker_.join();
    }
  }

  void RaftNode::MaybeScheduleSnapshotLocked(bool force_by_timer)
  {
    if (!snapshot_config_.enabled || snapshot_storage_ == nullptr || state_machine_ == nullptr)
    {
      return;
    }
    if (last_applied_ <= last_snapshot_index_)
    {
      return;
    }
    if (!force_by_timer)
    {
      const std::uint64_t delta = last_applied_ - last_snapshot_index_;
      if (delta < snapshot_config_.log_threshold)
      {
        return;
      }
    }

    std::lock_guard<std::mutex> lk(snapshot_mu_);
    if (snapshot_pending_ || snapshot_in_progress_)
    {
      return;
    }

    pending_snapshot_index_ = last_applied_;
    pending_snapshot_term_ = TermAtIndexLocked(last_applied_);
    snapshot_pending_ = true;
    snapshot_cv_.notify_one();
  }

  bool RaftNode::LoadLatestSnapshotOnStartup(std::string *reason)
  {
    if (!snapshot_storage_ || !snapshot_config_.enabled || !snapshot_config_.load_on_startup)
    {
      return true;
    }
    if (state_machine_ == nullptr)
    {
      // 未装配状态机时没有可恢复的内存状态，跳过快照加载；写入会由提案入口明确拒绝。
      return true;
    }

    SnapshotListResult snapshot_result;
    std::string list_error;
    if (!snapshot_storage_->ListSnapshotsWithDiagnostics(&snapshot_result, &list_error))
    {
      if (reason != nullptr)
      {
        *reason = list_error;
      }
      return false;
    }

    const auto &snapshots = snapshot_result.snapshots;
    Log(NodeTag(config_.node_id),
        "startup snapshot recovery scan, snapshot_dir=", snapshot_storage_->SnapshotDir(),
        ", valid_candidates=", snapshots.size(),
        ", skipped_catalog_entries=", snapshot_result.validation_issues.size());
    for (const auto &issue : snapshot_result.validation_issues)
    {
      Log(NodeTag(config_.node_id),
          "skip snapshot catalog entry during startup recovery, path=", issue.path,
          ", reason=", issue.reason);
    }

    for (const auto &meta : snapshots)
    {
      SnapshotResult load_result = state_machine_->LoadSnapshot(meta.snapshot_path);
      if (!load_result.Ok())
      {
        Log(NodeTag(config_.node_id), "skip invalid snapshot ", meta.snapshot_path,
            ", index=", meta.last_included_index,
            ", term=", meta.last_included_term,
            ", reason=", load_result.message);
        continue;
      }

      std::string boundary_error;
      const auto boundary = ResolveLoadedSnapshotAppliedBoundary(
          *state_machine_,
          meta.last_included_index,
          meta.last_included_term,
          &boundary_error);
      if (!boundary.has_value())
      {
        Log(NodeTag(config_.node_id), "skip invalid snapshot ", meta.snapshot_path,
            ", index=", meta.last_included_index,
            ", term=", meta.last_included_term,
            ", reason=", boundary_error);
        continue;
      }

      {
        std::lock_guard<std::mutex> lk(mu_);
        // 启动时加载到已持久化快照：登记安全边界并压缩其覆盖的 WAL 前缀。
        storage_->SetSnapshotSafeIndex(boundary->index);
        CompactLogPrefixLocked(boundary->index, boundary->term);
        commit_index_ = std::max<std::uint64_t>(commit_index_, boundary->index);
        last_applied_ = boundary->index;

        std::string persist_error;
        if (!PersistSnapshotCompactedLocked(boundary->index, &persist_error))
        {
          if (reason != nullptr)
          {
            *reason = persist_error;
          }
          return false;
        }
      }

      Log(NodeTag(config_.node_id), "loaded snapshot from ", meta.snapshot_path,
          ", index=", boundary->index, ", term=", boundary->term,
          ", commit_index=", commit_index_, ", last_applied=", last_applied_,
          ", last_snapshot_index=", last_snapshot_index_,
          ", last_snapshot_term=", last_snapshot_term_,
          ", last_log_index=", LastLogIndexLocked());
      return true;
    }

    Log(NodeTag(config_.node_id),
        "no startup snapshot loaded, valid_candidates=", snapshots.size(),
        ", skipped_catalog_entries=", snapshot_result.validation_issues.size(),
        ", commit_index=", commit_index_,
        ", last_applied=", last_applied_,
        ", last_snapshot_index=", last_snapshot_index_,
        ", last_snapshot_term=", last_snapshot_term_,
        ", last_log_index=", LastLogIndexLocked());
    return true;
  }

  void RaftNode::SnapshotWorkerLoop()
  {
    while (true)
    {
      std::uint64_t snapshot_index = 0;
      std::uint64_t snapshot_term = 0;

      {
        std::unique_lock<std::mutex> lk(snapshot_mu_);
        snapshot_cv_.wait(lk, [this]
                          { return snapshot_worker_stop_ || snapshot_pending_; });
        if (snapshot_worker_stop_)
        {
          return;
        }

        snapshot_index = pending_snapshot_index_;
        snapshot_term = pending_snapshot_term_;
        snapshot_pending_ = false;
        snapshot_in_progress_ = true;
      }

      std::string snapshot_dir = snapshot_config_.snapshot_dir;
      const std::filesystem::path temp_path = std::filesystem::path(snapshot_dir) /
                                              ("snapshot_work_node_" + std::to_string(config_.node_id) + ".bin");

      SnapshotResult save_result;
      {
        std::lock_guard<std::mutex> apply_lk(apply_mu_);
        {
          std::lock_guard<std::mutex> lk(mu_);
          snapshot_index = last_applied_;
          snapshot_term = TermAtIndexLocked(snapshot_index);
        }
        save_result = state_machine_->SaveSnapshot(temp_path.string());
      }

      if (!save_result.Ok())
      {
        RecordSnapshotOutcome(false);
        Log(NodeTag(config_.node_id), "save state machine snapshot failed: ", save_result.message);
      }
      else
      {
        SnapshotMeta meta;
        std::string error;
        if (snapshot_storage_->SaveSnapshotFile(temp_path.string(), snapshot_index, snapshot_term,
                                                &meta, &error))
        {
          {
            std::lock_guard<std::mutex> lk(mu_);
            if (snapshot_index > last_snapshot_index_)
            {
              // 快照文件已持久化：登记安全边界后压缩覆盖的 WAL 前缀。
              storage_->SetSnapshotSafeIndex(snapshot_index);
              CompactLogPrefixLocked(snapshot_index, snapshot_term);
              std::string persist_error;
              if (!PersistSnapshotCompactedLocked(snapshot_index, &persist_error))
              {
                Log(NodeTag(config_.node_id), "persist compacted raft state failed: ", persist_error);
              }
            }
          }

          std::string prune_error;
          if (!snapshot_storage_->PruneSnapshots(snapshot_config_.max_snapshot_count, &prune_error) &&
              !prune_error.empty())
          {
            Log(NodeTag(config_.node_id), "prune snapshots failed: ", prune_error);
          }

          Log(NodeTag(config_.node_id), "snapshot saved: ", meta.snapshot_path,
              ", index=", snapshot_index, ", term=", snapshot_term);
          RecordSnapshotOutcome(true);
        }
        else
        {
          RecordSnapshotOutcome(false);
          Log(NodeTag(config_.node_id), "persist snapshot file failed: ", error);
        }
      }

      {
        std::lock_guard<std::mutex> lk(snapshot_mu_);
        snapshot_in_progress_ = false;
      }

      {
        std::lock_guard<std::mutex> lk(mu_);
        MaybeScheduleSnapshotLocked(false);
      }
    }
  }

} // namespace raftdemo
