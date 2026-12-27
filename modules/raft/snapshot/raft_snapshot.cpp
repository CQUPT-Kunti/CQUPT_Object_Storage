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

    bool SnapshotMetaMatches(const SnapshotMeta &meta,
                             const std::uint64_t expected_index,
                             const std::uint64_t expected_term,
                             std::string *reason)
    {
      if (meta.last_included_index == expected_index &&
          meta.last_included_term == expected_term)
      {
        return true;
      }
      if (reason != nullptr)
      {
        std::ostringstream oss;
        oss << "snapshot metadata mismatch, expected_index=" << expected_index
            << ", expected_term=" << expected_term
            << ", actual_index=" << meta.last_included_index
            << ", actual_term=" << meta.last_included_term;
        *reason = oss.str();
      }
      return false;
    }

    // 启动恢复前核对候选快照能否与当前 WAL 连续衔接：
    // - 快照覆盖点必须为正 index/term；
    // - WAL 若保留覆盖点之后的条目，必须从 index+1 开始连续，不能有洞；
    // - 已提交边界高于快照时必须能从保留 WAL 重放到 commit_index。
    bool IsSnapshotBridgeableToLog(const SnapshotMeta &meta,
                                   const std::vector<LogEntry> &log,
                                   const std::uint64_t commit_index,
                                   std::string *reason)
    {
      if (meta.last_included_index == 0 || meta.last_included_term == 0)
      {
        if (reason != nullptr)
        {
          *reason = "invalid snapshot boundary: index=" +
                    std::to_string(meta.last_included_index) +
                    ", term=" + std::to_string(meta.last_included_term);
        }
        return false;
      }

      bool has_suffix = false;
      for (const auto &record : log)
      {
        if (record.index < meta.last_included_index)
        {
          continue;
        }
        if (record.index == meta.last_included_index)
        {
          if (record.term != meta.last_included_term)
          {
            if (reason != nullptr)
            {
              *reason = "snapshot boundary term conflicts with WAL: snapshot_index=" +
                        std::to_string(meta.last_included_index) +
                        ", snapshot_term=" + std::to_string(meta.last_included_term) +
                        ", wal_term=" + std::to_string(record.term);
            }
            return false;
          }
          continue;
        }
        // record.index > snapshot index
        if (record.index != SafeAddOne(meta.last_included_index))
        {
          if (reason != nullptr)
          {
            *reason = "snapshot cannot bridge to WAL suffix: expected_suffix_start=" +
                      std::to_string(SafeAddOne(meta.last_included_index)) +
                      ", actual_suffix_start=" + std::to_string(record.index);
          }
          return false;
        }
        has_suffix = true;
        break;
      }

      if (commit_index > meta.last_included_index)
      {
        const std::uint64_t last_log_index =
            log.empty() ? 0 : log.back().index;
        if (!has_suffix || last_log_index < commit_index)
        {
          if (reason != nullptr)
          {
            *reason = "snapshot is behind persisted commit_index without replayable WAL suffix: "
                      "snapshot_index=" + std::to_string(meta.last_included_index) +
                      ", commit_index=" + std::to_string(commit_index) +
                      ", last_log_index=" + std::to_string(last_log_index);
          }
          return false;
        }
      }
      return true;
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
    std::string membership_config;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (!running_.load() || role_ != Role::kLeader || current_term_ != term)
      {
        return false;
      }
      meta.last_included_index = last_snapshot_index_;
      meta.last_included_term = last_snapshot_term_;
      membership_config = EncodeMembershipForSnapshotLocked(meta.last_included_index);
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
    request.set_membership_config(membership_config);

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

    std::optional<MembershipConfig> snapshot_membership;
    if (!request.membership_config().empty())
    {
      MembershipConfig parsed;
      std::string membership_error;
      if (!ParseMembershipSnapshotConfig(request.membership_config(),
                                          request.last_included_index(),
                                          &parsed, &membership_error))
      {
        response->set_message("invalid snapshot membership config: " + membership_error);
        return;
      }
      snapshot_membership = std::move(parsed);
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

      if (request.last_included_index() == 0)
      {
        response->set_message("invalid snapshot boundary: last_included_index must be greater than 0");
        return;
      }
      if (request.last_included_index() <= last_snapshot_index_)
      {
        if (request.last_included_index() == last_snapshot_index_ &&
            request.last_included_term() != last_snapshot_term_)
        {
          response->set_message("snapshot boundary term conflict at installed index");
          return;
        }
        response->set_success(true);
        response->set_last_log_index(LastLogIndexLocked());
        response->set_message("snapshot already installed");
        return;
      }
      // Follower 已提交的状态比该快照更新时，拒绝把已应用内存回退到更旧快照。
      if (request.last_included_index() <= commit_index_)
      {
        response->set_success(true);
        response->set_last_log_index(LastLogIndexLocked());
        response->set_message("snapshot superseded by committed state");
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

    bool snapshot_already_persisted = false;
    {
      SnapshotListResult existing;
      std::string list_error;
      if (snapshot_storage_->ListSnapshotsWithDiagnostics(&existing, &list_error))
      {
        for (const auto &candidate : existing.snapshots)
        {
          if (candidate.last_included_index == request.last_included_index() &&
              candidate.last_included_term == request.last_included_term())
          {
            snapshot_already_persisted = true;
            break;
          }
        }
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

    std::string meta_error;
    if (!SnapshotMetaMatches(saved_meta, request.last_included_index(),
                             request.last_included_term(), &meta_error))
    {
      response->set_message("persisted snapshot metadata mismatch: " + meta_error);
      if (!snapshot_already_persisted)
      {
        std::filesystem::remove_all(saved_meta.snapshot_dir, ec);
      }
      return;
    }

    bool adopted_state = false;
    {
      std::lock_guard<std::mutex> apply_lk(apply_mu_);

      const std::filesystem::path backup_path = std::filesystem::path(snapshot_config_.snapshot_dir) /
                                                ("install_rollback_node_" + std::to_string(config_.node_id) + ".bin");
      SnapshotResult backup_result = state_machine_->SaveSnapshot(backup_path.string());
      if (!backup_result.Ok())
      {
        response->set_message("save rollback state before install snapshot failed: " + backup_result.message);
      }
      else
      {
        SnapshotResult load_result = state_machine_->LoadSnapshot(saved_meta.snapshot_path);
        std::string boundary_error;
        std::optional<SnapshotAppliedBoundary> boundary;
        if (load_result.Ok())
        {
          boundary = ResolveLoadedSnapshotAppliedBoundary(
              *state_machine_,
              request.last_included_index(),
              request.last_included_term(),
              &boundary_error);
        }

        if (!load_result.Ok() || !boundary.has_value())
        {
          response->set_message(!load_result.Ok()
                                    ? "load installed snapshot failed: " + load_result.message
                                    : "load installed snapshot boundary check failed: " + boundary_error);
          SnapshotResult restore_result = state_machine_->LoadSnapshot(backup_path.string());
          if (!restore_result.Ok())
          {
            Log(NodeTag(config_.node_id), "restore rollback snapshot failed: ",
                restore_result.message);
          }
        }
        else
        {
          std::string state_error;
          bool persist_failed = false;
          {
            std::lock_guard<std::mutex> lk(mu_);
            if (request.term() < current_term_)
            {
              state_error = "term changed while installing snapshot";
            }
            else if (request.last_included_index() <= last_snapshot_index_)
            {
              state_error = "snapshot superseded during install";
            }
            else
            {
              std::string compact_error;
              if (!CompactLogPrefixLocked(boundary->index, boundary->term, &compact_error))
              {
                state_error = "compact log prefix after snapshot failed: " + compact_error;
              }
              else if (snapshot_membership.has_value())
              {
                std::string membership_error;
                if (!AdoptMembershipSnapshotConfigLocked(*snapshot_membership,
                                                         &membership_error))
                {
                  state_error = "adopt snapshot membership config failed: " + membership_error;
                }
              }

              if (state_error.empty())
              {
                adopted_state = true;
                storage_->SetSnapshotSafeIndex(boundary->index);
                commit_index_ = std::max<std::uint64_t>(commit_index_, boundary->index);
                last_applied_ = boundary->index;

                std::string persist_error;
                if (!PersistSnapshotCompactedLocked(boundary->index, &persist_error))
                {
                  persist_failed = true;
                  response->set_term(current_term_);
                  response->set_last_log_index(LastLogIndexLocked());
                  response->set_message("persist installed snapshot raft state failed: " + persist_error);
                }
                else
                {
                  response->set_term(current_term_);
                  response->set_success(true);
                  response->set_last_log_index(LastLogIndexLocked());
                  response->set_message("snapshot installed");
                }
              }
            }
            if (!state_error.empty())
            {
              response->set_term(current_term_);
              response->set_last_log_index(LastLogIndexLocked());
              response->set_message(state_error);
            }
          }

          if (!adopted_state)
          {
            SnapshotResult restore_result = state_machine_->LoadSnapshot(backup_path.string());
            if (!restore_result.Ok())
            {
              Log(NodeTag(config_.node_id), "restore rollback snapshot failed: ",
                  restore_result.message);
            }
          }
          else if (persist_failed)
          {
            // 快照内存状态和日志边界已切换成功，保留该状态；由下一次重试或重启完成持久化确认。
            Log(NodeTag(config_.node_id), "persist compacted state after install snapshot failed: ",
                response->message());
          }
        }

        ec.clear();
        std::filesystem::remove(backup_path, ec);
      }

      if (!adopted_state && !snapshot_already_persisted)
      {
        ec.clear();
        std::filesystem::remove_all(saved_meta.snapshot_dir, ec);
        if (ec)
        {
          Log(NodeTag(config_.node_id), "remove rejected installed snapshot failed: ",
              saved_meta.snapshot_dir, ", error=", ec.message());
        }
      }
    }

    if (!adopted_state)
    {
      return;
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

    bool state_machine_loaded = false;
    std::string last_rejection;
    for (const auto &meta : snapshots)
    {
      std::string bridge_error;
      if (!IsSnapshotBridgeableToLog(meta, log_, commit_index_, &bridge_error))
      {
        last_rejection = bridge_error;
        Log(NodeTag(config_.node_id), "skip snapshot incompatible with WAL: ", meta.snapshot_path,
            ", index=", meta.last_included_index, ", term=", meta.last_included_term,
            ", reason=", bridge_error);
        continue;
      }

      SnapshotResult load_result = state_machine_->LoadSnapshot(meta.snapshot_path);
      if (!load_result.Ok())
      {
        last_rejection = load_result.message;
        Log(NodeTag(config_.node_id), "skip invalid snapshot ", meta.snapshot_path,
            ", index=", meta.last_included_index,
            ", term=", meta.last_included_term,
            ", reason=", load_result.message);
        continue;
      }
      state_machine_loaded = true;

      std::string boundary_error;
      const auto boundary = ResolveLoadedSnapshotAppliedBoundary(
          *state_machine_,
          meta.last_included_index,
          meta.last_included_term,
          &boundary_error);
      if (!boundary.has_value())
      {
        last_rejection = boundary_error;
        Log(NodeTag(config_.node_id), "skip invalid snapshot ", meta.snapshot_path,
            ", index=", meta.last_included_index,
            ", term=", meta.last_included_term,
            ", reason=", boundary_error);
        continue;
      }

      {
        std::lock_guard<std::mutex> lk(mu_);
        std::string compact_error;
        if (!CompactLogPrefixLocked(boundary->index, boundary->term, &compact_error))
        {
          if (reason != nullptr)
          {
            *reason = compact_error;
          }
          Log(NodeTag(config_.node_id), "restore log after snapshot failed: ", compact_error);
          return false;
        }
        // 快照已校验为可信边界并完成日志衔接，才登记安全边界并压缩持久化 WAL 前缀。
        storage_->SetSnapshotSafeIndex(boundary->index);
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

    if (state_machine_loaded && reason != nullptr)
    {
      // 状态机已被某个快照文件改写过但边界均不可信，不能在此基础上继续重放。
      *reason = "no trusted snapshot matched restored state machine boundary" +
                (last_rejection.empty() ? std::string{} : ": " + last_rejection);
    }
    if (state_machine_loaded)
    {
      return false;
    }

    if (FirstLogIndexLocked() > 1)
    {
      if (reason != nullptr)
      {
        *reason = "WAL prefix was compacted (first_log_index=" +
                  std::to_string(FirstLogIndexLocked()) +
                  ") but no valid snapshot could be loaded" +
                  (last_rejection.empty() ? std::string{} : ": " + last_rejection);
      }
      return false;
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
        if (snapshot_index == 0 || snapshot_term == 0)
        {
          save_result = {SnapshotStatus::kInvalidArgument,
                         "no applied log boundary available for snapshot"};
        }
        else
        {
          save_result = state_machine_->SaveSnapshot(temp_path.string());
          if (save_result.Ok())
          {
            // 只有状态机核对自身应用边界与待快照边界一致，才允许持久化并压缩日志。
            const std::optional<AppliedBoundary> boundary =
                state_machine_->GetAppliedBoundary();
            if (boundary.has_value() &&
                (boundary->index != snapshot_index || boundary->term != snapshot_term))
            {
              save_result = {SnapshotStatus::kCorruptedData,
                             "state machine applied boundary mismatch after SaveSnapshot: "
                             "expected_index=" + std::to_string(snapshot_index) +
                                 ", expected_term=" + std::to_string(snapshot_term) +
                                 ", actual_index=" + std::to_string(boundary->index) +
                                 ", actual_term=" + std::to_string(boundary->term)};
            }
          }
        }
      }

      if (!save_result.Ok())
      {
        Log(NodeTag(config_.node_id), "save state machine snapshot failed: ", save_result.message);
      }
      else
      {
        SnapshotMeta meta;
        std::string error;
        if (!snapshot_storage_->SaveSnapshotFile(temp_path.string(), snapshot_index, snapshot_term,
                                                 &meta, &error))
        {
          Log(NodeTag(config_.node_id), "persist snapshot file failed: ", error);
        }
        else
        {
          std::string meta_error;
          if (!SnapshotMetaMatches(meta, snapshot_index, snapshot_term, &meta_error))
          {
            Log(NodeTag(config_.node_id),
                "refuse to compact log prefix after snapshot metadata mismatch: ", meta_error);
          }
          else
          {
            {
              std::lock_guard<std::mutex> lk(mu_);
              if (snapshot_index > last_snapshot_index_)
              {
                std::string compact_error;
                if (!CompactLogPrefixLocked(snapshot_index, snapshot_term, &compact_error))
                {
                  Log(NodeTag(config_.node_id),
                      "refuse to compact log prefix after snapshot: ", compact_error);
                }
                else
                {
                  // 快照文件已持久化且边界匹配：登记安全边界后才压缩 WAL 前缀。
                  storage_->SetSnapshotSafeIndex(snapshot_index);
                  std::string persist_error;
                  if (!PersistSnapshotCompactedLocked(snapshot_index, &persist_error))
                  {
                    Log(NodeTag(config_.node_id), "persist compacted raft state failed: ", persist_error);
                  }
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
          }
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
