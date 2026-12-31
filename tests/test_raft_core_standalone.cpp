#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "raft/core/raft_node.h"

namespace raftdemo
{
  namespace
  {

    struct AppliedRecord
    {
      std::uint64_t index{0};
      std::uint64_t term{0};
      std::vector<std::uint8_t> payload;
    };

    // 纯测试状态机：不包含任何业务语义，只记录收到的应用序列。
    class RecordingStateMachine final : public IStateMachine
    {
    public:
      ApplyResult Apply(std::uint64_t index,
                        std::uint64_t term,
                        std::span<const std::uint8_t> command_data) override
      {
        const std::string_view noop_marker = "__raft_internal_noop__";
        if (command_data.size() == noop_marker.size() &&
            std::equal(command_data.begin(), command_data.end(), noop_marker.begin()))
        {
          return {true, "ok"};
        }
        std::lock_guard<std::mutex> lk(mu_);
        records_.push_back(AppliedRecord{
            index, term,
            std::vector<std::uint8_t>(command_data.begin(), command_data.end())});
        return {true, "ok"};
      }

      SnapshotResult SaveSnapshot(const std::string &) const override
      {
        return {SnapshotStatus::kOk, "ok"};
      }

      SnapshotResult LoadSnapshot(const std::string &) override
      {
        return {SnapshotStatus::kOk, "ok"};
      }

      std::vector<AppliedRecord> Records() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return records_;
      }

    private:
      mutable std::mutex mu_;
      std::vector<AppliedRecord> records_;
    };

    NodeConfig MakeNodeConfig(const std::filesystem::path &root, int node_id, int port)
    {
      NodeConfig config;
      config.node_id = node_id;
      config.address = "127.0.0.1:" + std::to_string(port);
      config.election_timeout_min = std::chrono::milliseconds(150);
      config.election_timeout_max = std::chrono::milliseconds(300);
      config.heartbeat_interval = std::chrono::milliseconds(40);
      config.rpc_deadline = std::chrono::milliseconds(150);
      config.data_dir = (root / ("node_" + std::to_string(node_id)) / "raft_data").string();
      for (const int peer_id : {1, 2, 3})
      {
        if (peer_id == node_id)
        {
          continue;
        }
        PeerConfig peer;
        peer.node_id = peer_id;
        peer.address = "127.0.0.1:" + std::to_string(port - node_id + peer_id);
        config.peers.push_back(peer);
      }
      return config;
    }

    bool WaitForLeader(const std::vector<std::shared_ptr<RaftNode>> &nodes,
                       std::shared_ptr<RaftNode> *leader,
                       std::chrono::milliseconds timeout)
    {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      while (std::chrono::steady_clock::now() < deadline)
      {
        std::shared_ptr<RaftNode> found;
        int leader_count = 0;
        for (const auto &node : nodes)
        {
          if (node->GetStatusSnapshot().role == "Leader")
          {
            found = node;
            ++leader_count;
          }
        }
        if (leader_count == 1)
        {
          *leader = found;
          return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
      }
      return false;
    }

    bool WaitForAppliedCount(const RecordingStateMachine *machine,
                             std::size_t expected,
                             std::chrono::milliseconds timeout)
    {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      while (std::chrono::steady_clock::now() < deadline)
      {
        if (machine->Records().size() >= expected)
        {
          return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
      }
      return machine->Records().size() >= expected;
    }

    TEST(RaftCoreStandaloneTest, AppliesOpaqueBinaryPayloadsInSameOrderOnAllReplicas)
    {
      const std::filesystem::path root =
          std::filesystem::temp_directory_path() / "raft_core_standalone_three_nodes";
      std::error_code ec;
      std::filesystem::remove_all(root, ec);
      std::filesystem::create_directories(root, ec);

      std::vector<RecordingStateMachine *> machines;
      std::vector<std::shared_ptr<RaftNode>> nodes;
      for (int node_id = 1; node_id <= 3; ++node_id)
      {
        auto machine = std::make_unique<RecordingStateMachine>();
        machines.push_back(machine.get());
        nodes.push_back(std::make_shared<RaftNode>(
            MakeNodeConfig(root, node_id, 55620 + node_id - 1), std::move(machine)));
      }
      for (const auto &node : nodes)
      {
        node->Start();
      }

      std::shared_ptr<RaftNode> leader;
      ASSERT_TRUE(WaitForLeader(nodes, &leader, std::chrono::seconds(8)));

      auto make_payload = [](const std::string &text)
      {
        return std::vector<std::uint8_t>(text.begin(), text.end());
      };
      std::vector<std::vector<std::uint8_t>> payloads;
      std::string binary_payload("\x00", 1);
      binary_payload += "opaque-payload-one";
      payloads.push_back(make_payload(binary_payload));
      payloads.push_back(make_payload("opaque|payload|two"));
      payloads.push_back(make_payload("third-non-metadata-payload"));

      for (const auto &payload : payloads)
      {
        Command command;
        command.payload = payload;
        const ProposeResult result = leader->Propose(command);
        ASSERT_EQ(result.status, ProposeStatus::kOk) << result.message;
      }

      for (RecordingStateMachine *machine : machines)
      {
        ASSERT_TRUE(WaitForAppliedCount(machine, payloads.size(), std::chrono::seconds(5)));
      }

      const auto expected = machines.front()->Records();
      ASSERT_EQ(expected.size(), payloads.size());
      for (std::size_t i = 0; i < payloads.size(); ++i)
      {
        EXPECT_EQ(expected[i].payload, payloads[i]);
      }
      for (RecordingStateMachine *machine : machines)
      {
        const auto actual = machine->Records();
        ASSERT_EQ(actual.size(), expected.size());
        for (std::size_t i = 0; i < expected.size(); ++i)
        {
          EXPECT_EQ(actual[i].index, expected[i].index);
          EXPECT_EQ(actual[i].term, expected[i].term);
          EXPECT_EQ(actual[i].payload, expected[i].payload);
        }
      }

      for (const auto &node : nodes)
      {
        node->Stop();
      }
      std::filesystem::remove_all(root, ec);
    }

    TEST(RaftCoreStandaloneTest, RejectsProposalWhenStateMachineIsMissing)
    {
      const std::filesystem::path root =
          std::filesystem::temp_directory_path() / "raft_core_standalone_no_state_machine";
      std::error_code ec;
      std::filesystem::remove_all(root, ec);
      std::filesystem::create_directories(root, ec);

      NodeConfig config;
      config.node_id = 1;
      config.address = "127.0.0.1:55630";
      config.election_timeout_min = std::chrono::milliseconds(120);
      config.election_timeout_max = std::chrono::milliseconds(240);
      config.heartbeat_interval = std::chrono::milliseconds(40);
      config.rpc_deadline = std::chrono::milliseconds(150);
      config.data_dir = (root / "node_1" / "raft_data").string();

      auto node = std::make_shared<RaftNode>(config);
      node->Start();

      const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while (std::chrono::steady_clock::now() < deadline &&
             node->GetStatusSnapshot().role != "Leader")
      {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
      }
      ASSERT_EQ(node->GetStatusSnapshot().role, "Leader");

      Command command;
      command.payload = {'o', 'p', 'a', 'q', 'u', 'e'};
      const ProposeResult result = node->Propose(command);
      EXPECT_EQ(result.status, ProposeStatus::kInvalidCommand);
      EXPECT_NE(result.message.find("state machine"), std::string::npos) << result.message;

      node->Stop();
      std::filesystem::remove_all(root, ec);
    }

  } // namespace
} // namespace raftdemo
