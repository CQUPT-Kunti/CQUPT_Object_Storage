#pragma once

#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "raft/core/raft_node.h"
#include "raft/metadata_app/metadata_state_machine.h"
#include "raft/runtime/thread_pool.h"

namespace raftdemo
{

  // Metadata 业务装配层：把 MetadataStateMachine、Metadata 提案幂等/在途合并、
  // MetadataService RPC 注册组合到同一套通用 Raft Core 上。
  // 旧 RaftNode::ProposeMetadata / Metadata 状态机访问器由本类承接，Core 本身不再包含业务逻辑。
  class MetadataServiceImpl;

  class MetadataNode : public RaftNode
  {
  public:
    explicit MetadataNode(NodeConfig config);
    MetadataNode(NodeConfig config, snapshotConfig snapshot_config);
    MetadataNode(NodeConfig config, std::unique_ptr<IStateMachine> state_machine);
    MetadataNode(NodeConfig config,
                 snapshotConfig snapshot_config,
                 std::unique_ptr<IStateMachine> state_machine);
    ~MetadataNode() override;

    void Start();
    void Stop();

    ProposeResult ProposeMetadata(const std::string &metadata_command_data);
    MetadataStateMachine *GetMetadataStateMachineV2();
    const MetadataStateMachine *GetMetadataStateMachineV2() const;
    StrongConsistencyMetadataStateMachine *GetMetadataStateMachine();
    const StrongConsistencyMetadataStateMachine *GetMetadataStateMachine() const;

  protected:
    void RegisterApplicationServices(grpc::ServerBuilder &builder) override;

  private:
    struct MetadataProposalTracker
    {
      std::mutex mu;
      std::condition_variable cv;
      std::string fingerprint;
      bool completed{false};
      ProposeResult result;
    };

    struct CompletedMetadataProposal
    {
      std::string fingerprint;
      ProposeResult result;
    };

    void InitMetadataNode();
    void ExecuteMetadataProposal(const std::string &request_id,
                                 const std::string &metadata_command_data,
                                 std::shared_ptr<MetadataProposalTracker> tracker);
    bool WaitForMetadataProposalTracker(const std::shared_ptr<MetadataProposalTracker> &tracker,
                                        std::chrono::steady_clock::time_point deadline,
                                        ProposeResult *result) const;
    void CompleteMetadataProposal(const std::string &request_id,
                                  const std::shared_ptr<MetadataProposalTracker> &tracker,
                                  const std::string &fingerprint,
                                  const ProposeResult &result);
    void PruneCompletedMetadataProposalsLocked();

    NodeConfig metadata_config_;
    ThreadPool proposal_pool_{4};
    std::unique_ptr<MetadataServiceImpl> metadata_service_;

    mutable std::mutex metadata_mu_;
    std::unordered_map<std::string, std::shared_ptr<MetadataProposalTracker>> metadata_inflight_proposals_;
    std::unordered_map<std::string, CompletedMetadataProposal> metadata_completed_proposals_;
    std::vector<std::string> metadata_completed_proposal_order_;
  };

} // namespace raftdemo
