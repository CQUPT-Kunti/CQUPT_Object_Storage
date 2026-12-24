#include "raft/metadata_app/metadata_node.h"

#include <chrono>
#include <memory>
#include <string>
#include <utility>

#include "raft/metadata_app/metadata_command.h"
#include "raft/metadata_app/metadata_service_impl.h"

namespace raftdemo
{
  namespace
  {
    constexpr std::size_t kMaxInflightMetadataProposals = 4;
    constexpr std::size_t kCompletedMetadataProposalCacheLimit = 64;
  } // namespace

  MetadataNode::MetadataNode(NodeConfig config)
      : MetadataNode(std::move(config), snapshotConfig{}, std::make_unique<MetadataStateMachine>())
  {
  }

  MetadataNode::MetadataNode(NodeConfig config, snapshotConfig snapshot_config)
      : MetadataNode(std::move(config),
                     std::move(snapshot_config),
                     std::make_unique<MetadataStateMachine>())
  {
  }

  MetadataNode::MetadataNode(NodeConfig config, std::unique_ptr<IStateMachine> state_machine)
      : MetadataNode(std::move(config),
                     snapshotConfig{},
                     state_machine ? std::move(state_machine)
                                   : std::make_unique<MetadataStateMachine>())
  {
  }

  MetadataNode::MetadataNode(NodeConfig config,
                             snapshotConfig snapshot_config,
                             std::unique_ptr<IStateMachine> state_machine)
      : RaftNode(config,
                 snapshot_config,
                 state_machine ? std::move(state_machine)
                               : std::make_unique<MetadataStateMachine>()),
        metadata_config_(std::move(config))
  {
    InitMetadataNode();
  }

  MetadataNode::~MetadataNode()
  {
    Stop();
  }

  void MetadataNode::InitMetadataNode()
  {
    metadata_service_ = std::make_unique<MetadataServiceImpl>(*this);
    SetSnapshotFormatValidator(MakeMetadataSnapshotFormatValidator());
  }

  void MetadataNode::Start()
  {
    proposal_pool_.Start();
    try
    {
      RaftNode::Start();
    }
    catch (...)
    {
      proposal_pool_.Stop();
      throw;
    }
  }

  void MetadataNode::Stop()
  {
    RaftNode::Stop();
    proposal_pool_.Stop();
  }

  void MetadataNode::RegisterApplicationServices(grpc::ServerBuilder &builder)
  {
    if (metadata_service_)
    {
      builder.RegisterService(metadata_service_.get());
    }
  }

  MetadataStateMachine *MetadataNode::GetMetadataStateMachineV2()
  {
    return dynamic_cast<MetadataStateMachine *>(GetStateMachine());
  }

  const MetadataStateMachine *MetadataNode::GetMetadataStateMachineV2() const
  {
    return dynamic_cast<const MetadataStateMachine *>(GetStateMachine());
  }

  StrongConsistencyMetadataStateMachine *MetadataNode::GetMetadataStateMachine()
  {
    return dynamic_cast<StrongConsistencyMetadataStateMachine *>(GetStateMachine());
  }

  const StrongConsistencyMetadataStateMachine *MetadataNode::GetMetadataStateMachine() const
  {
    return dynamic_cast<const StrongConsistencyMetadataStateMachine *>(GetStateMachine());
  }

  ProposeResult MetadataNode::ProposeMetadata(const std::string &metadata_command_data)
  {
    ProposeResult result;
    std::string reason;
    MetadataCommand metadata_command;
    if (!ParseMetadataCommand(metadata_command_data, &metadata_command))
    {
      result.status = ProposeStatus::kInvalidCommand;
      result.message = "failed to parse metadata command";
      return result;
    }

    if (!ValidateMetadataCommand(metadata_command, &reason))
    {
      result.status = ProposeStatus::kInvalidCommand;
      result.message = "invalid metadata command: " + reason;
      return result;
    }

    const auto wait_timeout = metadata_config_.rpc_deadline;
    if (wait_timeout <= std::chrono::milliseconds::zero())
    {
      result.status = ProposeStatus::kTimeout;
      result.message = "metadata proposal deadline already expired before admission";
      return result;
    }

    const auto wait_deadline = std::chrono::steady_clock::now() + wait_timeout;
    const std::string fingerprint = ComputeMetadataCommandFingerprint(metadata_command);
    const std::string &request_id = metadata_command.request_id;
    std::shared_ptr<MetadataProposalTracker> tracker;
    bool joined_existing = false;

    {
      std::unique_lock<std::mutex> lk(metadata_mu_);

      if (!IsRunning())
      {
        result.status = ProposeStatus::kNodeStopping;
        result.message = "node is stopping";
        const NodeStatusSnapshot status = GetStatusSnapshot();
        result.leader_id = status.leader_id;
        result.term = status.term;
        return result;
      }

      const NodeStatusSnapshot status = GetStatusSnapshot();
      if (status.role != "Leader")
      {
        result.status = ProposeStatus::kNotLeader;
        result.leader_id = status.leader_id;
        result.term = status.term;
        result.message = "node is not the leader";
        return result;
      }

      if (std::chrono::steady_clock::now() >= wait_deadline)
      {
        result.status = ProposeStatus::kTimeout;
        result.leader_id = status.node_id;
        result.term = status.term;
        result.message = "metadata proposal deadline already expired before admission";
        return result;
      }

      PruneCompletedMetadataProposalsLocked();

      const auto completed_it = metadata_completed_proposals_.find(request_id);
      if (completed_it != metadata_completed_proposals_.end())
      {
        if (completed_it->second.fingerprint != fingerprint)
        {
          result.status = ProposeStatus::kApplyFailed;
          result.leader_id = status.node_id;
          result.term = status.term;
          result.message = "idempotency conflict: request_id maps to different command";
          return result;
        }

        return completed_it->second.result;
      }

      const auto inflight_it = metadata_inflight_proposals_.find(request_id);
      if (inflight_it != metadata_inflight_proposals_.end())
      {
        if (inflight_it->second->fingerprint != fingerprint)
        {
          result.status = ProposeStatus::kApplyFailed;
          result.leader_id = status.node_id;
          result.term = status.term;
          result.message = "idempotency conflict: request_id maps to different command";
          return result;
        }

        tracker = inflight_it->second;
        joined_existing = true;
      }
      else
      {
        if (metadata_inflight_proposals_.size() >= kMaxInflightMetadataProposals)
        {
          result.status = ProposeStatus::kOverloaded;
          result.leader_id = status.node_id;
          result.term = status.term;
          result.message = "metadata proposal admission rejected: in-flight limit reached";
          return result;
        }

        tracker = std::make_shared<MetadataProposalTracker>();
        tracker->fingerprint = fingerprint;
        metadata_inflight_proposals_.emplace(request_id, tracker);
      }
    }

    if (!joined_existing)
    {
      proposal_pool_.Submit(
          [this, request_id, metadata_command_data, tracker]()
          {
            ExecuteMetadataProposal(request_id, metadata_command_data, tracker);
          });
    }

    if (WaitForMetadataProposalTracker(tracker, wait_deadline, &result))
    {
      return result;
    }

    result.status = ProposeStatus::kTimeout;
    result.message = "timed out waiting for metadata proposal completion";
    const NodeStatusSnapshot status = GetStatusSnapshot();
    result.leader_id = status.leader_id;
    result.term = status.term;
    return result;
  }

  void MetadataNode::ExecuteMetadataProposal(
      const std::string &request_id,
      const std::string &metadata_command_data,
      std::shared_ptr<MetadataProposalTracker> tracker)
  {
    Command command;
    command.payload.assign(metadata_command_data.begin(),
                           metadata_command_data.end());
    const ProposeResult result = RaftNode::Propose(command);
    CompleteMetadataProposal(request_id, tracker, tracker->fingerprint, result);
  }

  bool MetadataNode::WaitForMetadataProposalTracker(
      const std::shared_ptr<MetadataProposalTracker> &tracker,
      std::chrono::steady_clock::time_point deadline,
      ProposeResult *result) const
  {
    if (tracker == nullptr)
    {
      return false;
    }

    std::unique_lock<std::mutex> lk(tracker->mu);
    while (!tracker->completed)
    {
      if (tracker->cv.wait_until(lk, deadline) == std::cv_status::timeout)
      {
        return false;
      }
    }

    if (result != nullptr)
    {
      *result = tracker->result;
    }
    return true;
  }

  void MetadataNode::CompleteMetadataProposal(
      const std::string &request_id,
      const std::shared_ptr<MetadataProposalTracker> &tracker,
      const std::string &fingerprint,
      const ProposeResult &result)
  {
    if (tracker != nullptr)
    {
      {
        std::lock_guard<std::mutex> tracker_lk(tracker->mu);
        tracker->completed = true;
        tracker->result = result;
      }
      tracker->cv.notify_all();
    }

    std::lock_guard<std::mutex> lk(metadata_mu_);
    const auto inflight_it = metadata_inflight_proposals_.find(request_id);
    if (inflight_it != metadata_inflight_proposals_.end() &&
        inflight_it->second == tracker)
    {
      metadata_inflight_proposals_.erase(inflight_it);
    }
    if (result.status == ProposeStatus::kOk ||
        result.status == ProposeStatus::kApplyFailed ||
        result.status == ProposeStatus::kInvalidCommand)
    {
      metadata_completed_proposals_[request_id] =
          CompletedMetadataProposal{fingerprint, result};
      metadata_completed_proposal_order_.push_back(request_id);
      PruneCompletedMetadataProposalsLocked();
    }
  }

  void MetadataNode::PruneCompletedMetadataProposalsLocked()
  {
    while (metadata_completed_proposal_order_.size() >
           kCompletedMetadataProposalCacheLimit)
    {
      const std::string request_id =
          metadata_completed_proposal_order_.front();
      metadata_completed_proposal_order_.erase(
          metadata_completed_proposal_order_.begin());
      metadata_completed_proposals_.erase(request_id);
    }
  }

} // namespace raftdemo
