#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "raft/common/config.h"
#include "raft/core/raft_node.h"
#include "raft/group/group_id.h"
#include "raft/state_machine/state_machine_interface.h"

namespace raftdemo
{

  // 一个 Group 在该进程内的存储命名空间：不同 Group 的 WAL/HardState/快照目录必须互不重叠。
  struct GroupPaths
  {
    std::string group_dir;
    std::string data_dir;
    std::string snapshot_dir;
  };

  // 创建 Group 时由装配层提供的独立配置与独立状态机。
  // data_dir / snapshot_dir 由 RaftGroupManager 按 GroupId 派生并强制覆写；
  // 若调用方显式填写了与派生值不同的路径会被拒绝，避免多个 Group 误共享磁盘目录。
  struct GroupOptions
  {
    NodeConfig node_config;
    snapshotConfig snapshot_config;
    std::unique_ptr<IStateMachine> state_machine;
    bool auto_start{true};
  };

  enum class GroupManagerStatus : std::uint8_t
  {
    kOk = 0,
    kInvalidGroupId = 1,
    kInvalidConfiguration = 2,
    kGroupNotFound = 3,
    kGroupAlreadyExists = 4,
    kStartupFailed = 5,
    kGroupStopped = 6,
  };

  const char *GroupManagerStatusName(GroupManagerStatus status);

  struct GroupManagerResult
  {
    GroupManagerStatus status{GroupManagerStatus::kOk};
    std::string message;

    bool ok() const { return status == GroupManagerStatus::kOk; }
  };

  // 路由结果：未知 GroupId 明确返回 kGroupNotFound，绝不回落到其他 Group 或默认组。
  struct GroupRouteResult
  {
    GroupManagerStatus status{GroupManagerStatus::kGroupNotFound};
    std::shared_ptr<RaftNode> node;
    std::string message;

    bool ok() const
    {
      return status == GroupManagerStatus::kOk && node != nullptr;
    }
  };

  // 进程内 Multi-Raft 组管理器：
  // - 维护 GroupId -> GroupContext 路由表，每个 Group 拥有完全独立的 RaftNode（Term/Vote/Leader/
  //   Log/Commit/LastApplied/Next/Match/WAL/HardState/Snapshot/Apply/Membership），共识状态零共享；
  // - 按 GroupId 派生独立目录（<root>/<GroupDirectoryName>/data 与 .../snapshots），保证存储与快照隔离；
  // - 只共享进程级路由表、根目录与诊断标签；不承载任何共识状态。
  class RaftGroupManager
  {
  public:
    explicit RaftGroupManager(std::string root_dir);
    ~RaftGroupManager();

    RaftGroupManager(const RaftGroupManager &) = delete;
    RaftGroupManager &operator=(const RaftGroupManager &) = delete;

    const std::string &RootDir() const { return root_dir_; }

    // 纯路径计算，不要求 Group 已创建。
    GroupPaths GetGroupPaths(const GroupId &group_id) const;

    // 创建 Group（每个 Group 必须注入独立状态机）。auto_start 为 true 时创建后立即启动。
    // 重复 GroupId 返回 kGroupAlreadyExists；未知/非法配置不创建任何资源。
    GroupManagerResult CreateGroup(const GroupId &group_id, GroupOptions options);

    // 启动一个尚未启动的 Group；已停止（StopGroup 之后）的 Group 不能原地重启，需重建管理器恢复。
    GroupManagerResult StartGroup(const GroupId &group_id);

    // 停止单个 Group 并释放其网络/线程资源；不影响其他 Group。幂等。
    GroupManagerResult StopGroup(const GroupId &group_id);

    // 停止全部 Group（保留路由表用于诊断，Route 将返回 kGroupStopped）。
    void StopAll();

    // 按 GroupId 路由；未知 GroupId 返回 kGroupNotFound 且 node 为空，不回落默认组。
    GroupRouteResult Route(const GroupId &group_id);

    bool HasGroup(const GroupId &group_id) const;
    std::vector<GroupId> ListGroups() const;

  private:
    struct GroupEntry
    {
      GroupId group_id;
      GroupPaths paths;
      std::shared_ptr<RaftNode> node;
      bool started{false};
      bool stopped{false};
    };

    std::string root_dir_;
    mutable std::mutex mu_;
    std::unordered_map<GroupId, GroupEntry, GroupIdHash> groups_;
  };

} // namespace raftdemo
