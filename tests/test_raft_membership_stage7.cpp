#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <sstream>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "raft/common/command.h"
#include "raft/common/config.h"
#include "raft/core/raft_node.h"
#include "raft/state_machine/state_machine_interface.h"

namespace raftdemo
{
  namespace
  {
    using namespace std::chrono_literals;

    struct TempDir
    {
      std::filesystem::path path;

      explicit TempDir(const std::string &name)
      {
        static std::atomic<std::uint64_t> counter{0};
        const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        path = std::filesystem::temp_directory_path() /
               ("cqupt_stage7_" + name + "_" + std::to_string(stamp) + "_" +
                std::to_string(counter.fetch_add(1)));
        std::error_code ec;
        std::filesystem::create_directories(path, ec);
      }

      ~TempDir()
      {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
      }
    };

    struct AppliedRecord
    {
      std::uint64_t index{0};
      std::uint64_t term{0};
      std::string payload;
    };

    struct SnapshotContent
    {
      std::uint64_t index{0};
      std::uint64_t term{0};
      std::vector<AppliedRecord> records;
    };

    template <typename T>
    void AppendPod(std::string *out, const T &value)
    {
      static_assert(std::is_trivially_copyable_v<T>, "pod required");
      out->append(reinterpret_cast<const char *>(&value), sizeof(T));
    }

    template <typename T>
    bool ReadPod(const std::string &in, std::size_t *offset, T *value)
    {
      if (offset == nullptr || value == nullptr || *offset + sizeof(T) > in.size())
      {
        return false;
      }
      std::memcpy(value, in.data() + *offset, sizeof(T));
      *offset += sizeof(T);
      return true;
    }

    std::string SerializeSnapshotContent(const SnapshotContent &content)
    {
      std::string out;
      out.append("M7S1", 4);
      AppendPod(&out, content.index);
      AppendPod(&out, content.term);
      const std::uint64_t count = static_cast<std::uint64_t>(content.records.size());
      AppendPod(&out, count);
      for (const auto &record : content.records)
      {
        AppendPod(&out, record.index);
        AppendPod(&out, record.term);
        const std::uint64_t length = static_cast<std::uint64_t>(record.payload.size());
        AppendPod(&out, length);
        out.append(record.payload);
      }
      return out;
    }

    bool DeserializeSnapshotContent(const std::string &bytes, SnapshotContent *content)
    {
      if (content == nullptr || bytes.size() < 4 || bytes.compare(0, 4, "M7S1") != 0)
      {
        return false;
      }
      std::size_t offset = 4;
      SnapshotContent parsed;
      if (!ReadPod(bytes, &offset, &parsed.index) ||
          !ReadPod(bytes, &offset, &parsed.term))
      {
        return false;
      }
      std::uint64_t count = 0;
      if (!ReadPod(bytes, &offset, &count) || count > 1000000)
      {
        return false;
      }
      parsed.records.reserve(static_cast<std::size_t>(count));
      for (std::uint64_t i = 0; i < count; ++i)
      {
        AppliedRecord record;
        std::uint64_t length = 0;
        if (!ReadPod(bytes, &offset, &record.index) ||
            !ReadPod(bytes, &offset, &record.term) ||
            !ReadPod(bytes, &offset, &length) || length > bytes.size() - offset)
        {
          return false;
        }
        record.payload.assign(bytes.data() + offset, static_cast<std::size_t>(length));
        offset += static_cast<std::size_t>(length);
        parsed.records.push_back(std::move(record));
      }
      if (offset != bytes.size())
      {
        return false;
      }
      *content = std::move(parsed);
      return true;
    }

    class RecordingStateMachine final : public IStateMachine
    {
    public:
      ApplyResult Apply(std::uint64_t index,
                        std::uint64_t term,
                        std::span<const std::uint8_t> payload) override
      {
        std::lock_guard<std::mutex> lk(mu_);
        records_.push_back(AppliedRecord{
            index, term, std::string(payload.begin(), payload.end())});
        boundary_index_ = index;
        boundary_term_ = term;
        return {true, "ok"};
      }

      void OnInternalEntryApplied(std::uint64_t index, std::uint64_t term) override
      {
        std::lock_guard<std::mutex> lk(mu_);
        boundary_index_ = index;
        boundary_term_ = term;
      }

      SnapshotResult SaveSnapshot(const std::string &file_path) const override
      {
        SnapshotContent content;
        {
          std::lock_guard<std::mutex> lk(mu_);
          content.index = boundary_index_;
          content.term = boundary_term_;
          content.records = records_;
        }
        std::error_code ec;
        const std::filesystem::path parent = std::filesystem::path(file_path).parent_path();
        if (!parent.empty())
        {
          std::filesystem::create_directories(parent, ec);
        }
        std::ofstream out(file_path, std::ios::binary | std::ios::trunc);
        if (!out.is_open())
        {
          return {SnapshotStatus::kIoError, "cannot open snapshot file"};
        }
        const std::string bytes = SerializeSnapshotContent(content);
        out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
        out.flush();
        if (!out)
        {
          return {SnapshotStatus::kIoError, "cannot write snapshot file"};
        }
        return {SnapshotStatus::kOk, "ok"};
      }

      SnapshotResult LoadSnapshot(const std::string &file_path) override
      {
        std::ifstream in(file_path, std::ios::binary);
        if (!in.is_open())
        {
          return {SnapshotStatus::kNotFound, "snapshot file missing"};
        }
        const std::string bytes((std::istreambuf_iterator<char>(in)),
                                std::istreambuf_iterator<char>());
        SnapshotContent content;
        if (!DeserializeSnapshotContent(bytes, &content))
        {
          return {SnapshotStatus::kCorruptedData, "snapshot content corrupted"};
        }
        std::lock_guard<std::mutex> lk(mu_);
        records_ = std::move(content.records);
        boundary_index_ = content.index;
        boundary_term_ = content.term;
        return {SnapshotStatus::kOk, "ok"};
      }

      std::optional<AppliedBoundary> GetAppliedBoundary() const override
      {
        std::lock_guard<std::mutex> lk(mu_);
        return AppliedBoundary{boundary_index_, boundary_term_};
      }

      std::vector<AppliedRecord> Records() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return records_;
      }

      bool ContainsPayload(const std::string &payload) const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return std::any_of(records_.begin(), records_.end(),
                           [&payload](const AppliedRecord &record)
                           { return record.payload == payload; });
      }

    private:
      mutable std::mutex mu_;
      std::vector<AppliedRecord> records_;
      std::uint64_t boundary_index_{0};
      std::uint64_t boundary_term_{0};
    };

    std::vector<int> ReserveLoopbackPorts(std::size_t count)
    {
      std::vector<int> fds;
      std::vector<int> ports;
      for (std::size_t i = 0; i < count; ++i)
      {
        const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0)
        {
          break;
        }
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;
        if (::bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0)
        {
          ::close(fd);
          break;
        }
        socklen_t len = sizeof(addr);
        if (::getsockname(fd, reinterpret_cast<sockaddr *>(&addr), &len) != 0)
        {
          ::close(fd);
          break;
        }
        fds.push_back(fd);
        ports.push_back(ntohs(addr.sin_port));
      }
      for (const int fd : fds)
      {
        ::close(fd);
      }
      return ports;
    }

    std::string LoopbackAddress(int port)
    {
      return "127.0.0.1:" + std::to_string(port);
    }

    template <typename Predicate>
    bool WaitUntil(Predicate predicate, std::chrono::milliseconds timeout = 5s)
    {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      while (std::chrono::steady_clock::now() < deadline)
      {
        if (predicate())
        {
          return true;
        }
        std::this_thread::sleep_for(10ms);
      }
      return predicate();
    }

    NodeConfig MakeNodeConfig(int node_id,
                              const std::string &address,
                              const std::vector<int> &member_ids,
                              const std::vector<int> &member_ports,
                              const std::filesystem::path &root,
                              std::chrono::milliseconds rpc_deadline)
    {
      NodeConfig config;
      config.node_id = node_id;
      config.address = address;
      config.data_dir = (root / ("node_" + std::to_string(node_id)) / "data").string();
      for (std::size_t i = 0; i < member_ids.size(); ++i)
      {
        if (member_ids[i] == node_id)
        {
          continue;
        }
        PeerConfig peer;
        peer.node_id = member_ids[i];
        peer.address = LoopbackAddress(member_ports[i]);
        config.peers.push_back(std::move(peer));
      }
      config.election_timeout_min = 120ms;
      config.election_timeout_max = 240ms;
      config.heartbeat_interval = 30ms;
      config.rpc_deadline = rpc_deadline;
      return config;
    }

    snapshotConfig MakeSnapshotConfig(const std::filesystem::path &root,
                                      int node_id,
                                      bool enabled,
                                      std::uint64_t threshold)
    {
      snapshotConfig config;
      config.enabled = enabled;
      config.snapshot_dir =
          (root / ("node_" + std::to_string(node_id)) / "snapshots").string();
      config.file_prefix = "snapshot";
      config.log_threshold = threshold;
      config.snapshot_interval = std::chrono::hours(1);
      config.max_snapshot_count = 2;
      config.load_on_startup = true;
      return config;
    }

    void WriteLearnerIdentity(const std::filesystem::path &root, int node_id)
    {
      const auto data_dir = root / ("node_" + std::to_string(node_id)) / "data";
      std::error_code ec;
      std::filesystem::create_directories(data_dir, ec);
      std::ofstream out(data_dir / "node.identity", std::ios::trunc);
      out << "node_id=" << node_id << '\n';
      out << "membership_state=learner\n";
    }

    struct NodeEntry
    {
      std::shared_ptr<RaftNode> node;
      RecordingStateMachine *machine{nullptr};
    };

    NodeEntry CreateNode(const NodeConfig &config,
                         const snapshotConfig &snapshot_config,
                         bool learner_identity,
                         const std::filesystem::path &root)
    {
      if (learner_identity)
      {
        WriteLearnerIdentity(root, config.node_id);
      }
      NodeEntry entry;
      auto machine = std::make_unique<RecordingStateMachine>();
      entry.machine = machine.get();
      entry.node = std::make_shared<RaftNode>(config, snapshot_config, std::move(machine));
      return entry;
    }

    std::shared_ptr<RaftNode> FindSingleLeader(
        const std::vector<NodeEntry> &nodes)
    {
      std::shared_ptr<RaftNode> leader;
      for (const auto &entry : nodes)
      {
        if (entry.node == nullptr)
        {
          continue;
        }
        if (entry.node->GetStatusSnapshot().role == "Leader")
        {
          if (leader != nullptr)
          {
            return nullptr;
          }
          leader = entry.node;
        }
      }
      return leader;
    }

    bool WaitForUniqueLeader(const std::vector<NodeEntry> &nodes,
                             std::shared_ptr<RaftNode> *leader_out,
                             std::chrono::milliseconds timeout = 8s)
    {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      while (std::chrono::steady_clock::now() < deadline)
      {
        const auto leader = FindSingleLeader(nodes);
        if (leader != nullptr)
        {
          const auto status = leader->GetStatusSnapshot();
          bool converged = true;
          for (const auto &entry : nodes)
          {
            if (entry.node == nullptr)
            {
              continue;
            }
            const auto peer_status = entry.node->GetStatusSnapshot();
            if (peer_status.term != status.term ||
                (peer_status.role != "Leader" && peer_status.leader_id != status.node_id))
            {
              converged = false;
              break;
            }
          }
          if (converged)
          {
            *leader_out = leader;
            return true;
          }
        }
        std::this_thread::sleep_for(20ms);
      }
      return false;
    }

    bool ProposeText(RaftNode &node, const std::string &text)
    {
      Command command;
      command.payload.assign(text.begin(), text.end());
      return node.Propose(command).Ok();
    }

    std::shared_ptr<RaftNode> FindLeaderAmong(const std::vector<NodeEntry> &nodes)
    {
      for (const auto &entry : nodes)
      {
        if (entry.node != nullptr && entry.node->GetStatusSnapshot().role == "Leader")
        {
          return entry.node;
        }
      }
      return nullptr;
    }

    bool ContainsId(const std::vector<int> &ids, int id)
    {
      return std::find(ids.begin(), ids.end(), id) != ids.end();
    }

  } // namespace

  TEST(RaftMembershipStage7Test, AddNodePromotesLearnerThroughJointConsensusAndSurvivesRestart)
  {
    TempDir dir("add_node");
    const int node_count = 3;
    const auto ports = ReserveLoopbackPorts(node_count + 1);
    ASSERT_EQ(ports.size(), 4U);
    std::vector<int> ids{1, 2, 3};
    std::vector<int> member_ports{ports[0], ports[1], ports[2]};

    std::vector<NodeEntry> nodes;
    for (int i = 0; i < node_count; ++i)
    {
      const auto config = MakeNodeConfig(i + 1, LoopbackAddress(member_ports[i]),
                                         ids, member_ports, dir.path, 300ms);
      nodes.push_back(CreateNode(config,
                                 MakeSnapshotConfig(dir.path, i + 1, false, 10000),
                                 false, dir.path));
    }
    for (auto &entry : nodes)
    {
      entry.node->Start();
    }
    std::shared_ptr<RaftNode> leader;
    ASSERT_TRUE(WaitForUniqueLeader(nodes, &leader));
    ASSERT_TRUE(ProposeText(*leader, "before-join"));

    // 新节点以 learner 身份启动：不会参与选举，等待 Leader 通过成员变更引入。
    const int join_id = 4;
    const int join_port = ports[3];
    const auto join_config = MakeNodeConfig(join_id, LoopbackAddress(join_port),
                                            ids, member_ports, dir.path, 300ms);
    NodeEntry join_node = CreateNode(join_config,
                                     MakeSnapshotConfig(dir.path, join_id, false, 10000),
                                     true, dir.path);
    join_node.node->Start();

    const MembershipChangeResult add_result =
        leader->AddNode(join_id, LoopbackAddress(join_port));
    ASSERT_TRUE(add_result.ok()) << add_result.message;

    auto summary = leader->GetRuntimeMembershipSummary();
    EXPECT_EQ(summary.voter_count, 4U);
    EXPECT_TRUE(ContainsId(summary.voter_ids, join_id));
    EXPECT_TRUE(summary.learner_ids.empty());

    // 新节点追赶到与 Leader 一致的状态并应用新的成员配置。
    ASSERT_TRUE(WaitUntil(
        [&]()
        {
          const auto status = join_node.node->GetStatusSnapshot();
          const auto join_summary = join_node.node->GetRuntimeMembershipSummary();
          return join_node.machine->ContainsPayload("before-join") &&
                 status.commit_index == leader->GetStatusSnapshot().commit_index &&
                 ContainsId(join_summary.voter_ids, join_id) &&
                 join_summary.voter_count == 4U;
        }));
    ASSERT_TRUE(ProposeText(*leader, "after-join"));

    // 用旧静态 peers 配置（仅 1/2/3）重启全部节点；持久化的 membership.bin 必须生效。
    for (auto &entry : nodes)
    {
      entry.node->Stop();
      entry.node.reset();
    }
    join_node.node->Stop();
    join_node.node.reset();
    std::this_thread::sleep_for(100ms);

    std::vector<NodeEntry> restarted;
    for (int i = 0; i < 4; ++i)
    {
      // 所有节点均使用旧的静态 peers 配置（1/2/3）；新成员 4 只存在于 membership.bin。
      const auto config = MakeNodeConfig(i + 1, LoopbackAddress(ports[i]),
                                         ids, member_ports, dir.path, 300ms);
      restarted.push_back(CreateNode(config,
                                     MakeSnapshotConfig(dir.path, i + 1, false, 10000),
                                     false, dir.path));
    }
    for (auto &entry : restarted)
    {
      entry.node->Start();
    }
    std::shared_ptr<RaftNode> new_leader;
    ASSERT_TRUE(WaitForUniqueLeader(restarted, &new_leader));
    const auto persisted_summary = new_leader->GetRuntimeMembershipSummary();
    EXPECT_EQ(persisted_summary.voter_count, 4U);
    EXPECT_TRUE(ContainsId(persisted_summary.voter_ids, 4));
    ASSERT_TRUE(ProposeText(*new_leader, "after-restart"));
    ASSERT_TRUE(WaitUntil(
        [&]()
        {
          return restarted[0].machine->ContainsPayload("after-restart") &&
                 restarted[3].machine->ContainsPayload("after-restart");
        }));

    for (auto &entry : restarted)
    {
      entry.node->Stop();
    }
  }

  TEST(RaftMembershipStage7Test, RemoveNodeUsesJointConsensusAndSurvivesRestart)
  {
    TempDir dir("remove_node");
    const auto ports = ReserveLoopbackPorts(3);
    ASSERT_EQ(ports.size(), 3U);
    std::vector<int> ids{1, 2, 3};
    std::vector<int> member_ports{ports[0], ports[1], ports[2]};

    std::vector<NodeEntry> nodes;
    for (int i = 0; i < 3; ++i)
    {
      const auto config = MakeNodeConfig(i + 1, LoopbackAddress(member_ports[i]),
                                         ids, member_ports, dir.path, 300ms);
      nodes.push_back(CreateNode(config,
                                 MakeSnapshotConfig(dir.path, i + 1, false, 10000),
                                 false, dir.path));
    }
    for (auto &entry : nodes)
    {
      entry.node->Start();
    }
    std::shared_ptr<RaftNode> leader;
    ASSERT_TRUE(WaitForUniqueLeader(nodes, &leader));
    const int leader_id = leader->GetStatusSnapshot().node_id;

    int remove_id = -1;
    for (const int id : ids)
    {
      if (id != leader_id)
      {
        remove_id = id;
        break;
      }
    }
    ASSERT_GT(remove_id, 0);
    NodeEntry *remove_entry = nullptr;
    NodeEntry *survivor_entry = nullptr;
    for (auto &entry : nodes)
    {
      const int id = entry.node->GetStatusSnapshot().node_id;
      if (id == remove_id)
      {
        remove_entry = &entry;
      }
      else if (id != leader_id)
      {
        survivor_entry = &entry;
      }
    }
    ASSERT_NE(remove_entry, nullptr);
    ASSERT_NE(survivor_entry, nullptr);

    // 待移除节点失联后，仍能通过旧/新配置双多数派提交 Joint Consensus。
    remove_entry->node->Stop();
    remove_entry->node.reset();
    std::this_thread::sleep_for(100ms);

    const MembershipChangeResult remove_result = leader->RemoveNode(remove_id);
    ASSERT_TRUE(remove_result.ok()) << remove_result.message;
    const auto summary = leader->GetRuntimeMembershipSummary();
    EXPECT_EQ(summary.voter_count, 2U);
    EXPECT_FALSE(ContainsId(summary.voter_ids, remove_id));
    ASSERT_TRUE(ProposeText(*leader, "after-remove"));
    ASSERT_TRUE(WaitUntil([&]()
                          { return survivor_entry->machine->ContainsPayload("after-remove"); }));

    // 仅用剩余两个节点重启，被移除的旧配置不得复活。
    for (auto &entry : nodes)
    {
      if (entry.node != nullptr)
      {
        entry.node->Stop();
        entry.node.reset();
      }
    }
    std::this_thread::sleep_for(100ms);

    std::vector<int> remain_ids;
    std::vector<int> remain_ports;
    for (std::size_t i = 0; i < ids.size(); ++i)
    {
      if (ids[i] != remove_id)
      {
        remain_ids.push_back(ids[i]);
        remain_ports.push_back(member_ports[i]);
      }
    }
    std::vector<NodeEntry> restarted;
    for (std::size_t i = 0; i < remain_ids.size(); ++i)
    {
      // 重启时仍传入包含已移除节点 2 的旧静态 peers；持久化 membership 必须排除它。
      const auto config = MakeNodeConfig(remain_ids[i], LoopbackAddress(remain_ports[i]),
                                         ids, member_ports, dir.path, 300ms);
      restarted.push_back(CreateNode(config,
                                     MakeSnapshotConfig(dir.path, remain_ids[i], false, 10000),
                                     false, dir.path));
    }
    for (auto &entry : restarted)
    {
      entry.node->Start();
    }
    std::shared_ptr<RaftNode> new_leader;
    ASSERT_TRUE(WaitForUniqueLeader(restarted, &new_leader));
    const auto restarted_summary = new_leader->GetRuntimeMembershipSummary();
    EXPECT_EQ(restarted_summary.voter_count, 2U);
    EXPECT_FALSE(ContainsId(restarted_summary.voter_ids, remove_id));
    ASSERT_TRUE(ProposeText(*new_leader, "after-remove-restart"));

    for (auto &entry : restarted)
    {
      entry.node->Stop();
    }
  }

  TEST(RaftMembershipStage7Test, UnreachableLearnerTimesOutRetriesAndCatchesUp)
  {
    TempDir dir("retry_learner");
    const auto ports = ReserveLoopbackPorts(4);
    ASSERT_EQ(ports.size(), 4U);
    std::vector<int> ids{1, 2, 3};
    std::vector<int> member_ports{ports[0], ports[1], ports[2]};

    std::vector<NodeEntry> nodes;
    for (int i = 0; i < 3; ++i)
    {
      const auto config = MakeNodeConfig(i + 1, LoopbackAddress(member_ports[i]),
                                         ids, member_ports, dir.path, 100ms);
      nodes.push_back(CreateNode(config,
                                 MakeSnapshotConfig(dir.path, i + 1, false, 10000),
                                 false, dir.path));
    }
    for (auto &entry : nodes)
    {
      entry.node->Start();
    }
    std::shared_ptr<RaftNode> leader;
    ASSERT_TRUE(WaitForUniqueLeader(nodes, &leader));

    // 新节点尚未启动：AddNode 超时返回可重试的 Pending，学习者配置已提交。
    const int join_id = 4;
    const int join_port = ports[3];
    const MembershipChangeResult first_try =
        leader->AddNode(join_id, LoopbackAddress(join_port));
    EXPECT_EQ(first_try.status, MembershipChangeStatus::kPending);
    EXPECT_FALSE(first_try.ok());

    const auto learner_summary = leader->GetRuntimeMembershipSummary();
    EXPECT_TRUE(ContainsId(learner_summary.learner_ids, join_id));
    EXPECT_FALSE(ContainsId(learner_summary.voter_ids, join_id));
    // 学习者未追平不妨碍原多数派继续提交业务日志。
    ASSERT_TRUE(ProposeText(*leader, "during-learner-catchup"));

    const auto join_config = MakeNodeConfig(join_id, LoopbackAddress(join_port),
                                            ids, member_ports, dir.path, 100ms);
    NodeEntry join_node = CreateNode(join_config,
                                     MakeSnapshotConfig(dir.path, join_id, false, 10000),
                                     true, dir.path);
    join_node.node->Start();
    ASSERT_TRUE(WaitUntil(
        [&]()
        {
          const auto status = join_node.node->GetStatusSnapshot();
          return status.commit_index == leader->GetStatusSnapshot().commit_index &&
                 status.last_applied == status.commit_index &&
                 join_node.machine->ContainsPayload("during-learner-catchup");
        },
        8s));

    // 重试 AddNode：复用已存在 Learner，等待追平后走 Joint Consensus 提升为 Voter。
    const MembershipChangeResult retry = leader->AddNode(join_id, LoopbackAddress(join_port));
    ASSERT_TRUE(retry.ok()) << retry.message;
    const auto final_summary = leader->GetRuntimeMembershipSummary();
    EXPECT_EQ(final_summary.voter_count, 4U);
    EXPECT_TRUE(ContainsId(final_summary.voter_ids, join_id));
    EXPECT_TRUE(final_summary.learner_ids.empty());

    for (auto &entry : nodes)
    {
      entry.node->Stop();
    }
    join_node.node->Stop();
  }

  TEST(RaftMembershipStage7Test, ConcurrentMembershipChangeIsRejectedWhilePending)
  {
    TempDir dir("exclusion");
    const auto ports = ReserveLoopbackPorts(5);
    ASSERT_EQ(ports.size(), 5U);
    std::vector<int> ids{1, 2, 3};
    std::vector<int> member_ports{ports[0], ports[1], ports[2]};

    std::vector<NodeEntry> nodes;
    for (int i = 0; i < 3; ++i)
    {
      const auto config = MakeNodeConfig(i + 1, LoopbackAddress(member_ports[i]),
                                         ids, member_ports, dir.path, 100ms);
      nodes.push_back(CreateNode(config,
                                 MakeSnapshotConfig(dir.path, i + 1, false, 10000),
                                 false, dir.path));
    }
    for (auto &entry : nodes)
    {
      entry.node->Start();
    }
    std::shared_ptr<RaftNode> leader;
    ASSERT_TRUE(WaitForUniqueLeader(nodes, &leader));

    MembershipChangeResult first_result;
    std::thread add_thread([&]()
                           {
      first_result = leader->AddNode(4, LoopbackAddress(ports[3]));
    });

    // 等待第一个变更提交 Learner 配置并进入追赶等待阶段。
    ASSERT_TRUE(WaitUntil(
        [&]()
        {
          const auto summary = leader->GetRuntimeMembershipSummary();
          return ContainsId(summary.learner_ids, 4);
        },
        2s));

    const MembershipChangeResult conflicting =
        leader->AddNode(5, LoopbackAddress(ports[4]));
    EXPECT_EQ(conflicting.status, MembershipChangeStatus::kPending);
    EXPECT_FALSE(conflicting.ok());
    const MembershipChangeResult conflicting_remove = leader->RemoveNode(2);
    EXPECT_EQ(conflicting_remove.status, MembershipChangeStatus::kPending);

    add_thread.join();
    EXPECT_EQ(first_result.status, MembershipChangeStatus::kPending);
    // 变更超时后原多数派仍可继续工作。
    ASSERT_TRUE(ProposeText(*leader, "after-pending-change"));

    for (auto &entry : nodes)
    {
      entry.node->Stop();
    }
  }

  TEST(RaftMembershipStage7Test, SnapshotInstallCarriesMembershipToJoiningLearner)
  {
    TempDir dir("snapshot_join");
    const auto ports = ReserveLoopbackPorts(2);
    ASSERT_EQ(ports.size(), 2U);
    std::vector<int> ids{1};
    std::vector<int> member_ports{ports[0]};

    // 单节点 Leader 先提交业务日志并生成快照，再记录 Learner 成员配置。
    const auto leader_config = MakeNodeConfig(1, LoopbackAddress(ports[0]),
                                              ids, member_ports, dir.path, 200ms);
    NodeEntry leader_node = CreateNode(leader_config,
                                       MakeSnapshotConfig(dir.path, 1, true, 4),
                                       false, dir.path);
    leader_node.node->Start();
    ASSERT_TRUE(WaitUntil([&]()
                          { return leader_node.node->GetStatusSnapshot().role == "Leader"; },
                          5s));
    for (int i = 0; i < 8; ++i)
    {
      ASSERT_TRUE(ProposeText(*leader_node.node, "snap-" + std::to_string(i)));
    }
    ASSERT_TRUE(WaitUntil(
        [&]()
        {
          const auto status = leader_node.node->GetStatusSnapshot();
          return status.snapshot_index > 0 && status.last_applied >= status.snapshot_index;
        },
        5s));

    // Learner 尚未启动：AddNode 先提交 Learner 配置，等待追赶超时返回可重试 Pending。
    const int join_id = 2;
    const int join_port = ports[1];
    const MembershipChangeResult first_try =
        leader_node.node->AddNode(join_id, LoopbackAddress(join_port));
    EXPECT_EQ(first_try.status, MembershipChangeStatus::kPending);
    const std::uint64_t learner_config_index =
        leader_node.node->GetStatusSnapshot().last_log_index;
    const auto learner_summary = leader_node.node->GetRuntimeMembershipSummary();
    EXPECT_TRUE(ContainsId(learner_summary.learner_ids, join_id));

    // 再提交一批业务日志触发新快照，使快照边界覆盖 Learner 配置（config_index <= snapshot）。
    for (int i = 0; i < 8; ++i)
    {
      ASSERT_TRUE(ProposeText(*leader_node.node, "snap-late-" + std::to_string(i)));
    }
    ASSERT_TRUE(WaitUntil(
        [&]()
        {
          const auto status = leader_node.node->GetStatusSnapshot();
          return status.snapshot_index > learner_config_index &&
                 status.last_applied >= status.snapshot_index;
        },
        5s));
    const std::uint64_t leader_snapshot_index =
        leader_node.node->GetStatusSnapshot().snapshot_index;

    // 新节点从空日志启动；Leader 通过 InstallSnapshot 传输快照与已提交成员配置。
    const auto join_config = MakeNodeConfig(join_id, LoopbackAddress(join_port),
                                            ids, member_ports, dir.path, 200ms);
    NodeEntry join_node = CreateNode(join_config,
                                     MakeSnapshotConfig(dir.path, join_id, true, 10000),
                                     true, dir.path);
    join_node.node->Start();

    const MembershipChangeResult retry =
        leader_node.node->AddNode(join_id, LoopbackAddress(join_port));
    ASSERT_TRUE(retry.ok()) << retry.message;

    ASSERT_TRUE(WaitUntil(
        [&]()
        {
          const auto status = join_node.node->GetStatusSnapshot();
          const auto join_summary = join_node.node->GetRuntimeMembershipSummary();
          return status.snapshot_index >= leader_snapshot_index &&
                 join_node.machine->ContainsPayload("snap-late-7") &&
                 ContainsId(join_summary.voter_ids, join_id) &&
                 join_summary.voter_count == 2U;
        },
        8s));

    const auto leader_summary = leader_node.node->GetRuntimeMembershipSummary();
    const auto join_summary = join_node.node->GetRuntimeMembershipSummary();
    EXPECT_EQ(leader_summary.voter_ids, join_summary.voter_ids);
    EXPECT_EQ(join_summary.voter_count, 2U);
    EXPECT_TRUE(join_summary.learner_ids.empty());

    leader_node.node->Stop();
    join_node.node->Stop();
  }

  TEST(RaftMembershipStage7Test, InvalidMembershipRequestsAreRejected)
  {
    TempDir dir("invalid_requests");
    const auto ports = ReserveLoopbackPorts(1);
    ASSERT_EQ(ports.size(), 1U);
    std::vector<int> ids{1};
    std::vector<int> member_ports{ports[0]};
    const auto config = MakeNodeConfig(1, LoopbackAddress(member_ports[0]),
                                       ids, member_ports, dir.path, 200ms);
    NodeEntry entry = CreateNode(config,
                                 MakeSnapshotConfig(dir.path, 1, false, 10000),
                                 false, dir.path);
    entry.node->Start();
    ASSERT_TRUE(WaitUntil([&]()
                          { return entry.node->GetStatusSnapshot().role == "Leader"; },
                          5s));

    const auto invalid_id = entry.node->AddNode(0, "127.0.0.1:1");
    EXPECT_EQ(invalid_id.status, MembershipChangeStatus::kInvalidArgument);
    const auto invalid_address = entry.node->AddNode(2, "");
    EXPECT_EQ(invalid_address.status, MembershipChangeStatus::kInvalidArgument);
    const auto duplicate = entry.node->AddNode(1, LoopbackAddress(member_ports[0]));
    EXPECT_EQ(duplicate.status, MembershipChangeStatus::kDuplicate);
    const auto remove_invalid = entry.node->RemoveNode(0);
    EXPECT_EQ(remove_invalid.status, MembershipChangeStatus::kInvalidArgument);
    const auto remove_unknown = entry.node->RemoveNode(2);
    EXPECT_EQ(remove_unknown.status, MembershipChangeStatus::kRejected);
    const auto remove_last = entry.node->RemoveNode(1);
    EXPECT_EQ(remove_last.status, MembershipChangeStatus::kRejected);

    entry.node->Stop();
  }

} // namespace raftdemo
