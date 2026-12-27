#pragma once

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <chrono>
#include <unordered_map>
#include <vector>

#include "raft.pb.h"
#include "raft.grpc.pb.h"
#include "raft/common/command.h"
#include "raft/common/config.h"
#include "raft/common/log_entry.h"
#include "raft/runtime/min_heap_timer.h"
#include "raft/common/propose.h"
#include "raft/storage/raft_storage.h"
#include "raft/snapshot/snapshot_storage.h"
#include "raft/state_machine/state_machine_interface.h"
#include "raft/runtime/thread_pool.h"

namespace raftdemo
{

  class RaftServiceImpl;
  class Replicator;

  enum class Role
  {
    kFollower,
    kCandidate,
    kLeader,
  };

  struct PeerReplicationStatus
  {
    int peer_id{0};
    std::string address;
    std::uint64_t match_index{0};
    std::uint64_t next_index{0};
  };

  struct NodeStatusSnapshot
  {
    int node_id{0};
    std::string address;
    std::string role;
    std::uint64_t term{0};
    int leader_id{-1};
    std::string leader_address;
    std::uint64_t commit_index{0};
    std::uint64_t last_applied{0};
    std::uint64_t last_log_index{0};
    std::uint64_t snapshot_index{0};
    std::vector<PeerReplicationStatus> peers;
  };

  enum class RuntimeMembershipRole
  {
    kUnknown,
    kVoter,
    kLearner,
    kNonMember,
  };

  // 已提交 membership 诊断与运行时观测复用同一角色枚举。
  using CommittedMembershipRole = RuntimeMembershipRole;

  struct RuntimeMembershipEntry
  {
    std::int32_t raft_id{0};
    std::string address;
    std::uint64_t match_index{0};
    std::uint64_t next_index{0};
    std::uint64_t last_snapshot_index{0};
    std::uint64_t last_applied_index{0};
    std::uint64_t observed_last_log_index{0};
    std::string canonical_node_id;
  };

  struct RuntimeMembershipSummary
  {
    std::uint64_t committed_log_index{0};
    std::uint64_t committed_term{0};
    std::vector<int> voter_ids;
    std::vector<int> learner_ids;
    std::vector<RuntimeMembershipEntry> learner_entries;
    std::size_t voter_count{0};
    std::size_t learner_count{0};
    std::size_t committed_voter_quorum_size{0};
    RuntimeMembershipRole local_role{RuntimeMembershipRole::kUnknown};
  };

  struct CommittedMembershipQuorumSummary
  {
    // 仅用于诊断：必须基于已提交 membership 计算，不能按 live 节点或 ViewNode 观测降 quorum。
    std::uint64_t committed_log_index{0};
    std::uint64_t committed_term{0};
    std::vector<int> voter_ids;
    std::vector<int> learner_ids;
    std::size_t voter_count{0};
    std::size_t learner_count{0};
    std::size_t quorum_size{0};
    CommittedMembershipRole local_role{CommittedMembershipRole::kUnknown};
  };

  // Raft Core 的成员配置：joint 阶段 voters=旧配置、next_voters=新配置，
  // 提交与选举必须同时获得两者多数派；稳定阶段 next_voters 为空。
  struct MembershipConfig
  {
    std::vector<PeerConfig> voters;
    std::vector<PeerConfig> learners;
    std::vector<PeerConfig> next_voters;
    std::uint64_t config_index{0};

    [[nodiscard]] bool Joint() const { return !next_voters.empty(); }
  };

  enum class MembershipChangeStatus : std::uint8_t
  {
    kOk = 0,
    kDuplicate = 1,
    kPending = 2,
    kRejected = 3,
    kNotLeader = 4,
    kNodeStopping = 5,
    kInvalidArgument = 6,
  };

  struct MembershipChangeResult
  {
    MembershipChangeStatus status{MembershipChangeStatus::kRejected};
    int leader_id{-1};
    std::uint64_t term{0};
    std::uint64_t config_index{0};
    std::string message;

    [[nodiscard]] bool ok() const
    {
      return status == MembershipChangeStatus::kOk ||
             status == MembershipChangeStatus::kDuplicate;
    }
  };

  enum class AddLearnerProposalStatus : std::uint8_t
  {
    kAcceptedPendingCommit = 0,
    kDuplicate = 1,
    kPendingMembershipChange = 2,
    kRejected = 3,
    kNotLeader = 4,
    kNodeStopping = 5,
    kInvalidArgument = 6,
  };

  struct AddLearnerProposalRequest
  {
    std::string cluster_id;
    std::string node_id;
    std::int32_t candidate_raft_id{0};
    std::string candidate_client_address;
    std::string candidate_raft_address;
    std::string candidate_incarnation_id;
    std::uint64_t candidate_sequence{0};
    std::uint64_t persistent_generation{0};
    std::string data_dir_fingerprint;
  };

  struct AddLearnerProposalResult
  {
    AddLearnerProposalStatus status{
        AddLearnerProposalStatus::kRejected};
    int leader_id{-1};
    std::uint64_t term{0};
    std::uint64_t membership_epoch{0};
    bool committed_membership_changed{false};
    std::string canonical_node_id;
    std::int32_t assigned_raft_id{0};
    std::string message;

    [[nodiscard]] bool ok() const
    {
      return status == AddLearnerProposalStatus::kAcceptedPendingCommit ||
             status == AddLearnerProposalStatus::kDuplicate;
    }
  };

  class RaftNode : public std::enable_shared_from_this<RaftNode>
  {
  public:
    explicit RaftNode(NodeConfig config);
    RaftNode(NodeConfig config, snapshotConfig snapshot_config);
    RaftNode(NodeConfig config, std::unique_ptr<IStateMachine> state_machine);
    RaftNode(NodeConfig config, snapshotConfig snapshot_config,
             std::unique_ptr<IStateMachine> state_machine);
    virtual ~RaftNode();

    void Start();
    void Stop();
    void Wait();

    void OnRequestVote(const raft::VoteRequest &request, raft::VoteResponse *response);
    void OnAppendEntries(const raft::AppendEntriesRequest &request,
                         raft::AppendEntriesResponse *response);
    void OnInstallSnapshot(const raft::InstallSnapshotRequest &request,
                           raft::InstallSnapshotResponse *response);

    std::string Describe() const;
    ProposeResult Propose(const Command &command);
    // 通用状态机视图：仅供装配层取回自己注入的状态机实例，Core 不解释其具体类型。
    IStateMachine *GetStateMachine();
    const IStateMachine *GetStateMachine() const;
    // 注册快照数据格式校验器；由应用装配层提供具体业务格式校验，Core 默认不做格式假设。
    void SetSnapshotFormatValidator(SnapshotFormatValidator validator);
    NodeStatusSnapshot GetStatusSnapshot() const;
    // 运行时 membership 诊断接口：显式区分 committed voters 与 learners。
    RuntimeMembershipSummary GetRuntimeMembershipSummary() const;
    // 只读诊断接口：返回当前已提交 membership / quorum 摘要，不提供任何可变入口。
    CommittedMembershipQuorumSummary GetCommittedMembershipQuorumSummary() const;
    // 动态成员管理：AddNode 先把节点加入 Learner 并等待日志/快照追赶，再通过
    // Joint Consensus 提升为 Voter；RemoveNode 通过 Joint Consensus 安全移除成员。
    // 同一时刻只允许一个成员变更进行中。
    MembershipChangeResult AddNode(int node_id, const std::string &address);
    MembershipChangeResult RemoveNode(int node_id);
    // 兼容 Metadata Join 通路：admission 只提交 Learner 配置，promotion 走 Joint Consensus。
    AddLearnerProposalResult ProposeAddLearner(
        const AddLearnerProposalRequest &request);
    AddLearnerProposalResult PromoteReadyLearnerBatch(
        const AddLearnerProposalRequest &request);
    bool IsRunning() const;

  protected:
    // 应用装配层在 Core 注册完 RaftService 后扩展注册自己的 gRPC 服务。
    virtual void RegisterApplicationServices(grpc::ServerBuilder &builder)
    {
      (void)builder;
    }

  private:
    enum class ReplicationOutcome
    {
      kReplicated,
      kTimeout,
      kLostLeadership,
      kLogUnavailable,
    };

    struct PeerClient
    {
      int peer_id{0};
      std::string address;
      std::shared_ptr<grpc::Channel> channel;
      std::unique_ptr<raft::RaftService::Stub> stub;
      std::mutex mu;
    };

    struct ReplicationWorkerState
    {
      std::uint64_t term{0};
      bool heartbeat_requested{false};
    };

    friend class Replicator;
    friend class RaftServiceImpl;
    struct SnapshotProgress
    {
      std::uint64_t last_snapshot_index{0};
      std::uint64_t last_snapshot_term{0};
      std::uint64_t last_applied_index{0};
      std::uint64_t last_log_index{0};
    };
    void InitServer();
    void InitClients();
    Replicator *GetOrCreateReplicatorLocked(const PeerConfig &peer);

    void CancelElectionTimerLocked();
    void ResetElectionTimerLocked();
    void ResetHeartbeatTimerLocked();
    void ResetSnapshotTimerLocked();
    std::chrono::milliseconds RandomElectionTimeoutLocked();

    void OnElectionTimeout(std::uint64_t timer_generation);
    void StartElection();
    void OnElectionWon(std::uint64_t term);
    void SendHeartbeats();
    void OnSnapshotTimer();

    bool BecomeFollowerLocked(std::uint64_t new_term, int new_leader, const std::string &reason);
    void BecomeLeaderLocked();

    bool IsCandidateLogUpToDateLocked(std::uint64_t last_log_index,
                                      std::uint64_t last_log_term) const;
    std::uint64_t FirstLogIndexLocked() const;
    std::uint64_t LastLogIndexLocked() const;
    std::uint64_t LastLogTermLocked() const;
    bool HasLogAtIndexLocked(std::uint64_t index) const;
    std::size_t LogOffsetLocked(std::uint64_t index) const;
    const LogEntry *LogAtIndexLocked(std::uint64_t index) const;
    std::uint64_t TermAtIndexLocked(std::uint64_t index) const;
    std::uint64_t FirstIndexOfTermLocked(std::uint64_t term) const;
    bool CompactLogPrefixLocked(std::uint64_t last_included_index,
                                std::uint64_t last_included_term,
                                std::string *reason);
    bool RestoreLogAfterSnapshotLocked(std::uint64_t last_included_index,
                                       std::uint64_t last_included_term,
                                       bool keep_suffix_when_boundary_matches,
                                       std::string *reason);
    void SetAppendEntriesConflictHintLocked(std::uint64_t probe_index,
                                            raft::AppendEntriesResponse *response) const;

    std::optional<raft::VoteResponse> RequestVoteRpc(int peer_id, const raft::VoteRequest &request);
    std::optional<raft::AppendEntriesResponse> AppendEntriesRpc(
        int peer_id, const raft::AppendEntriesRequest &request);
    std::optional<raft::InstallSnapshotResponse> InstallSnapshotRpc(
        int peer_id, const raft::InstallSnapshotRequest &request);
    bool SendInstallSnapshotToPeer(int peer_id,
                                   std::uint64_t term,
                                   SnapshotProgress *progress);

    static const char *RoleName(Role role);

    bool ValidateCommandUnlocked(const Command &command, std::string *reason) const;
    std::uint64_t AppendLocalLogUnlocked(std::vector<std::uint8_t> payload,
                                         LogEntryType entry_type);
    ReplicationOutcome ReplicateLogEntryToMajority(std::uint64_t log_index);
    ReplicationOutcome ReplicateLogEntryToMajority(
        std::uint64_t log_index,
        std::chrono::steady_clock::time_point deadline);
    // 为每个 Peer 独立启动复制 worker（已有同任期 worker 时只合并心跳请求），
    // 不同 Peer 的复制相互并行，慢 Peer 不会阻塞其他 Peer 与 Propose 等待。
    void KickReplicationLocked(std::uint64_t leader_term, bool send_heartbeat);
    void RunReplicationWorker(PeerConfig peer, std::uint64_t leader_term);
    void AdvanceCommitIndexUnlocked();
    ApplyResult ApplyCommittedEntries();
    // 持久化拆分：HardState 原子保存、日志追加、尾部截断、快照后压缩。
    bool PersistHardStateLocked(std::string *reason);
    bool PersistLogAppendLocked(const std::vector<LogEntry> &entries, std::string *reason);
    bool PersistLogTruncateLocked(std::uint64_t first_invalid_index, std::string *reason);
    bool PersistSnapshotCompactedLocked(std::uint64_t snapshot_index, std::string *reason);
    bool ProposeNoOpEntry();
    void InitMembershipConfig(RuntimeMembershipRole local_role_hint);
    bool LoadMembershipConfigFile(std::string *reason);
    bool PersistMembershipConfigLocked(std::string *reason);
    void RecomputeEffectiveMembershipLocked();
    bool IsLocalVoterLocked() const;
    bool IsVoterInEffectiveMembershipLocked(int node_id) const;
    bool HasReplicationQuorumLocked(std::uint64_t log_index) const;
    bool HasVoteQuorumLocked(const std::vector<int> &granted_ids) const;
    std::vector<PeerConfig> MembershipPeersLocked(bool voters_only) const;
    std::uint64_t AppendMembershipConfigLocked(const MembershipConfig &config);
    bool CommitMembershipEntryInternal(std::uint64_t log_index,
                                       MembershipChangeResult *result);
    bool FinalizeJointMembership(MembershipChangeResult *result);
    void CompleteMembershipChangeAfterLeaderChange();
    bool ApplyMembershipEntry(std::uint64_t index,
                              const std::vector<std::uint8_t> &payload,
                              std::string *reason);
    std::string EncodeMembershipForSnapshotLocked(std::uint64_t snapshot_index) const;
    bool ParseMembershipSnapshotConfig(const std::string &bytes,
                                       std::uint64_t snapshot_index,
                                       MembershipConfig *config,
                                       std::string *reason) const;
    bool AdoptMembershipSnapshotConfigLocked(const MembershipConfig &config,
                                             std::string *reason);
    std::string AddressForNodeLocked(int node_id) const;
    void EnsurePeerClientLocked(const PeerConfig &peer);
    RuntimeMembershipRole ValidateNodeIdentity();

    void StartSnapshotWorker();
    void StopSnapshotWorker();
    void SnapshotWorkerLoop();
    void MaybeScheduleSnapshotLocked(bool force_by_timer);
    bool LoadLatestSnapshotOnStartup(std::string *reason);

    NodeConfig config_;
    snapshotConfig snapshot_config_;

    mutable std::mutex mu_;
    Role role_{Role::kFollower};
    std::uint64_t current_term_{0};
    int voted_for_{-1};
    int leader_id_{-1};

    std::vector<LogEntry> log_;
    std::uint64_t commit_index_{0};
    std::uint64_t last_applied_{0};

    std::uint64_t last_snapshot_index_{0};
    std::uint64_t last_snapshot_term_{0};

    std::unordered_map<int, std::uint64_t> next_index_;
    std::unordered_map<int, std::uint64_t> match_index_;
    std::unordered_map<int, SnapshotProgress> peer_snapshot_progress_;
    std::unordered_map<int, std::unique_ptr<Replicator>> replicators_;

    std::unordered_map<int, std::unique_ptr<PeerClient>> clients_;

    TimerScheduler scheduler_;
    ThreadPool rpc_pool_{4};
    // 复制与选举/心跳调度隔离：复制 worker 在独立线程池运行，大日志或慢 Peer 不会占满
    // rpc_pool_ 从而阻塞 RequestVote / 心跳定时器。
    std::unique_ptr<ThreadPool> replication_pool_;
    std::condition_variable replication_cv_;
    std::unordered_map<int, ReplicationWorkerState> replication_workers_;
    std::optional<TimerScheduler::TaskId> election_timer_id_;
    std::uint64_t election_timer_generation_{0};
    std::optional<TimerScheduler::TaskId> heartbeat_timer_id_;
    std::optional<TimerScheduler::TaskId> snapshot_timer_id_;

    std::mt19937 rng_;
    std::atomic<bool> running_{false};

    std::unique_ptr<RaftServiceImpl> service_;
    std::unique_ptr<grpc::Server> server_;

    std::mutex apply_mu_;
    // committed membership 为已应用并持久化的配置；effective 为日志中的最新配置
    // （可能包含未提交的成员条目），用于提交与选举的 quorum 判定。
    MembershipConfig membership_;
    MembershipConfig effective_membership_;
    std::uint64_t effective_membership_index_{0};
    bool membership_change_in_progress_{false};
    std::unique_ptr<IStateMachine> state_machine_;
    std::unique_ptr<IRaftStorage> storage_;
    std::unique_ptr<ISnapshotStorage> snapshot_storage_;

    std::mutex snapshot_mu_;
    std::condition_variable snapshot_cv_;
    std::thread snapshot_worker_;
    bool snapshot_worker_stop_{false};
    bool snapshot_pending_{false};
    bool snapshot_in_progress_{false};
    std::uint64_t pending_snapshot_index_{0};
    std::uint64_t pending_snapshot_term_{0};
  };

} // namespace raftdemo
