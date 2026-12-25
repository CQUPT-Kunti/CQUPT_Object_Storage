#include "raft/group/raft_group_manager.h"

#include <algorithm>
#include <filesystem>
#include <stdexcept>
#include <utility>

#include "raft/runtime/logging.h"

namespace raftdemo
{
  namespace
  {
    constexpr const char *kGroupLogTag = "raft.group";
  } // namespace

  const char *GroupManagerStatusName(GroupManagerStatus status)
  {
    switch (status)
    {
    case GroupManagerStatus::kOk:
      return "kOk";
    case GroupManagerStatus::kInvalidGroupId:
      return "kInvalidGroupId";
    case GroupManagerStatus::kInvalidConfiguration:
      return "kInvalidConfiguration";
    case GroupManagerStatus::kGroupNotFound:
      return "kGroupNotFound";
    case GroupManagerStatus::kGroupAlreadyExists:
      return "kGroupAlreadyExists";
    case GroupManagerStatus::kStartupFailed:
      return "kStartupFailed";
    case GroupManagerStatus::kGroupStopped:
      return "kGroupStopped";
    }
    return "kUnknown";
  }

  RaftGroupManager::RaftGroupManager(std::string root_dir)
      : root_dir_(std::move(root_dir))
  {
    if (root_dir_.empty())
    {
      throw std::invalid_argument("raft group root directory must not be empty");
    }
  }

  RaftGroupManager::~RaftGroupManager()
  {
    StopAll();
  }

  GroupPaths RaftGroupManager::GetGroupPaths(const GroupId &group_id) const
  {
    GroupPaths paths;
    const std::filesystem::path group_dir =
        std::filesystem::path(root_dir_) / GroupDirectoryName(group_id);
    paths.group_dir = group_dir.string();
    paths.data_dir = (group_dir / "data").string();
    paths.snapshot_dir = (group_dir / "snapshots").string();
    return paths;
  }

  GroupManagerResult RaftGroupManager::CreateGroup(const GroupId &group_id, GroupOptions options)
  {
    if (!IsValidGroupId(group_id))
    {
      return {GroupManagerStatus::kInvalidGroupId,
              "invalid group id: type must be non-zero"};
    }
    if (options.state_machine == nullptr)
    {
      return {GroupManagerStatus::kInvalidConfiguration,
              "group " + GroupIdToString(group_id) + " requires an independent state machine"};
    }

    const GroupPaths paths = GetGroupPaths(group_id);
    if (!options.node_config.data_dir.empty() &&
        options.node_config.data_dir != paths.data_dir)
    {
      return {GroupManagerStatus::kInvalidConfiguration,
              "group " + GroupIdToString(group_id) +
                  " data_dir must use its group namespace: expected=" + paths.data_dir +
                  ", actual=" + options.node_config.data_dir};
    }
    if (!options.snapshot_config.snapshot_dir.empty() &&
        options.snapshot_config.snapshot_dir != paths.snapshot_dir)
    {
      return {GroupManagerStatus::kInvalidConfiguration,
              "group " + GroupIdToString(group_id) +
                  " snapshot_dir must use its group namespace: expected=" + paths.snapshot_dir +
                  ", actual=" + options.snapshot_config.snapshot_dir};
    }

    options.node_config.data_dir = paths.data_dir;
    options.snapshot_config.snapshot_dir = paths.snapshot_dir;

    std::lock_guard<std::mutex> lk(mu_);
    if (groups_.find(group_id) != groups_.end())
    {
      return {GroupManagerStatus::kGroupAlreadyExists,
              "group already exists: " + GroupIdToString(group_id)};
    }

    GroupEntry entry;
    entry.group_id = group_id;
    entry.paths = paths;
    try
    {
      entry.node = std::make_shared<RaftNode>(
          std::move(options.node_config),
          std::move(options.snapshot_config),
          std::move(options.state_machine));
      if (options.auto_start)
      {
        entry.node->Start();
        entry.started = true;
      }
    }
    catch (const std::exception &error)
    {
      Log(kGroupLogTag, "create group failed, group_id=", GroupIdToString(group_id),
          ", reason=", error.what());
      return {GroupManagerStatus::kStartupFailed,
              "failed to create group " + GroupIdToString(group_id) + ": " + error.what()};
    }

    groups_.emplace(group_id, std::move(entry));
    Log(kGroupLogTag, "created group_id=", GroupIdToString(group_id),
        ", data_dir=", paths.data_dir, ", snapshot_dir=", paths.snapshot_dir);
    return {GroupManagerStatus::kOk, ""};
  }

  GroupManagerResult RaftGroupManager::StartGroup(const GroupId &group_id)
  {
    std::lock_guard<std::mutex> lk(mu_);
    const auto it = groups_.find(group_id);
    if (it == groups_.end())
    {
      return {GroupManagerStatus::kGroupNotFound,
              "group not found: " + GroupIdToString(group_id)};
    }
    GroupEntry &entry = it->second;
    if (entry.stopped)
    {
      return {GroupManagerStatus::kGroupStopped,
              "group is stopped and cannot be restarted in place: " +
                  GroupIdToString(group_id)};
    }
    if (entry.started)
    {
      return {GroupManagerStatus::kOk, ""};
    }
    try
    {
      entry.node->Start();
      entry.started = true;
    }
    catch (const std::exception &error)
    {
      Log(kGroupLogTag, "start group failed, group_id=", GroupIdToString(group_id),
          ", reason=", error.what());
      return {GroupManagerStatus::kStartupFailed,
              "failed to start group " + GroupIdToString(group_id) + ": " + error.what()};
    }
    Log(kGroupLogTag, "started group_id=", GroupIdToString(group_id));
    return {GroupManagerStatus::kOk, ""};
  }

  GroupManagerResult RaftGroupManager::StopGroup(const GroupId &group_id)
  {
    std::shared_ptr<RaftNode> node;
    {
      std::lock_guard<std::mutex> lk(mu_);
      const auto it = groups_.find(group_id);
      if (it == groups_.end())
      {
        return {GroupManagerStatus::kGroupNotFound,
                "group not found: " + GroupIdToString(group_id)};
      }
      GroupEntry &entry = it->second;
      if (entry.stopped)
      {
        return {GroupManagerStatus::kOk, ""};
      }
      entry.stopped = true;
      entry.started = false;
      node = entry.node;
    }

    // 停止会等待网络/线程退出，必须在管理器锁外执行，避免阻塞其他 Group 的路由。
    if (node != nullptr)
    {
      node->Stop();
    }
    Log(kGroupLogTag, "stopped group_id=", GroupIdToString(group_id));
    return {GroupManagerStatus::kOk, ""};
  }

  void RaftGroupManager::StopAll()
  {
    std::vector<std::shared_ptr<RaftNode>> nodes;
    {
      std::lock_guard<std::mutex> lk(mu_);
      nodes.reserve(groups_.size());
      for (auto &[group_id, entry] : groups_)
      {
        if (!entry.stopped && entry.node != nullptr)
        {
          entry.stopped = true;
          entry.started = false;
          nodes.push_back(entry.node);
        }
      }
    }
    for (const auto &node : nodes)
    {
      if (node != nullptr)
      {
        node->Stop();
      }
    }
  }

  GroupRouteResult RaftGroupManager::Route(const GroupId &group_id)
  {
    std::lock_guard<std::mutex> lk(mu_);
    const auto it = groups_.find(group_id);
    if (it == groups_.end())
    {
      const std::string message = "group not found: " + GroupIdToString(group_id);
      Log(kGroupLogTag, "route rejected, ", message);
      return {GroupManagerStatus::kGroupNotFound, nullptr, message};
    }
    if (it->second.stopped || it->second.node == nullptr)
    {
      return {GroupManagerStatus::kGroupStopped, nullptr,
              "group is stopped: " + GroupIdToString(group_id)};
    }
    return {GroupManagerStatus::kOk, it->second.node, ""};
  }

  bool RaftGroupManager::HasGroup(const GroupId &group_id) const
  {
    std::lock_guard<std::mutex> lk(mu_);
    return groups_.find(group_id) != groups_.end();
  }

  std::vector<GroupId> RaftGroupManager::ListGroups() const
  {
    std::lock_guard<std::mutex> lk(mu_);
    std::vector<GroupId> groups;
    groups.reserve(groups_.size());
    for (const auto &[group_id, entry] : groups_)
    {
      (void)entry;
      groups.push_back(group_id);
    }
    std::sort(groups.begin(), groups.end(),
              [](const GroupId &lhs, const GroupId &rhs)
              {
                if (lhs.type != rhs.type)
                {
                  return lhs.type < rhs.type;
                }
                return lhs.id < rhs.id;
              });
    return groups;
  }

} // namespace raftdemo
