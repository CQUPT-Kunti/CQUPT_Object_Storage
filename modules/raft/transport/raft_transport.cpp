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

  void RaftNode::InitServer()
  {
    service_ = std::make_unique<RaftServiceImpl>(*this);

    const int grpc_message_limit =
        ResolveRaftGrpcMessageLimitBytes(config_.limits);

    grpc::ServerBuilder builder;
    builder.SetMaxReceiveMessageSize(grpc_message_limit);
    builder.SetMaxSendMessageSize(grpc_message_limit);
    builder.AddListeningPort(config_.address, grpc::InsecureServerCredentials());
    builder.RegisterService(service_.get());
    RegisterApplicationServices(builder);
    server_ = builder.BuildAndStart();
    if (!server_)
    {
      running_.store(false);
      throw std::runtime_error("failed to start gRPC server at " + config_.address);
    }
  }

  void RaftNode::InitClients()
  {
    clients_.clear();
    for (const auto &peer : config_.peers)
    {
      EnsurePeerClientLocked(peer);
    }
  }

  std::optional<raft::VoteResponse> RaftNode::RequestVoteRpc(int peer_id,
                                                             const raft::VoteRequest &request)
  {
    auto it = clients_.find(peer_id);
    if (it == clients_.end())
    {
      return std::nullopt;
    }

    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + config_.rpc_deadline);

    raft::VoteResponse response;
    grpc::Status status;
    {
      std::lock_guard<std::mutex> lk(it->second->mu);
      status = it->second->stub->RequestVote(&context, request, &response);
    }
    return status.ok() ? std::optional<raft::VoteResponse>(response) : std::nullopt;
  }

  std::optional<raft::AppendEntriesResponse> RaftNode::AppendEntriesRpc(
      int peer_id, const raft::AppendEntriesRequest &request)
  {
    auto it = clients_.find(peer_id);
    if (it == clients_.end())
    {
      return std::nullopt;
    }

    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + config_.rpc_deadline);

    raft::AppendEntriesResponse response;
    grpc::Status status;
    {
      std::lock_guard<std::mutex> lk(it->second->mu);
      status = it->second->stub->AppendEntries(&context, request, &response);
    }
    return status.ok() ? std::optional<raft::AppendEntriesResponse>(response) : std::nullopt;
  }

  std::optional<raft::InstallSnapshotResponse> RaftNode::InstallSnapshotRpc(
      int peer_id, const raft::InstallSnapshotRequest &request)
  {
    auto it = clients_.find(peer_id);
    if (it == clients_.end())
    {
      return std::nullopt;
    }

    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + config_.rpc_deadline * 20);

    raft::InstallSnapshotResponse response;
    grpc::Status status;
    {
      std::lock_guard<std::mutex> lk(it->second->mu);
      status = it->second->stub->InstallSnapshot(&context, request, &response);
    }
    return status.ok() ? std::optional<raft::InstallSnapshotResponse>(response) : std::nullopt;
  }

  std::string RaftNode::AddressForNodeLocked(int node_id) const
  {
    if (node_id == config_.node_id)
    {
      return config_.address;
    }
    for (const auto *members : {&effective_membership_.voters,
                                &effective_membership_.learners,
                                &effective_membership_.next_voters})
    {
      for (const auto &member : *members)
      {
        if (member.node_id == node_id)
        {
          return member.address;
        }
      }
    }
    return "";
  }

  void RaftNode::EnsurePeerClientLocked(const PeerConfig &peer)
  {
    if (clients_.find(peer.node_id) != clients_.end())
    {
      return;
    }

    auto client = std::make_unique<PeerClient>();
    client->peer_id = peer.node_id;
    client->address = peer.address;
    grpc::ChannelArguments channel_args;
    const int grpc_message_limit =
        ResolveRaftGrpcMessageLimitBytes(config_.limits);
    channel_args.SetMaxReceiveMessageSize(grpc_message_limit);
    channel_args.SetMaxSendMessageSize(grpc_message_limit);
    client->channel = grpc::CreateCustomChannel(
        peer.address, grpc::InsecureChannelCredentials(), channel_args);
    client->stub = raft::RaftService::NewStub(client->channel);
    clients_[peer.node_id] = std::move(client);
  }

} // namespace raftdemo
