#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "raft/common/command.h"
#include "raft/common/config.h"
#include "raft/core/raft_node.h"
#include "raft/group/group_id.h"
#include "raft/group/raft_group_manager.h"
#include "raft/state_machine/state_machine_interface.h"

namespace raftdemo
{
  namespace
  {
    using namespace std::chrono_literals;

    struct AppliedRecord
    {
      std::uint64_t index{0};
      std::uint64_t term{0};
      std::string payload;
    };

    // 仅测试用状态机：记录收到的业务 Apply，并用简单文本格式支持快照保存/加载。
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
        return {true, "ok"};
      }

      SnapshotResult SaveSnapshot(const std::string &file_path) const override
      {
        std::vector<AppliedRecord> records;
        {
          std::lock_guard<std::mutex> lk(mu_);
          records = records_;
        }
        std::error_code ec;
        const std::filesystem::path parent =
            std::filesystem::path(file_path).parent_path();
        if (!parent.empty())
        {
          std::filesystem::create_directories(parent, ec);
        }
        std::ofstream out(file_path, std::ios::binary | std::ios::trunc);
        if (!out.is_open())
        {
          return {SnapshotStatus::kIoError, "cannot open snapshot file"};
        }
        for (const auto &record : records)
        {
          out << record.index << ' ' << record.term << ' ' << record.payload.size() << '\n';
          out.write(record.payload.data(),
                    static_cast<std::streamsize>(record.payload.size()));
          out << '\n';
        }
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
        std::vector<AppliedRecord> restored;
        while (true)
        {
          std::uint64_t index = 0;
          std::uint64_t term = 0;
          std::size_t length = 0;
          if (!(in >> index >> term >> length))
          {
            break;
          }
          char ch = '\0';
          if (!in.get(ch) || ch != '\n')
          {
            return {SnapshotStatus::kCorruptedData, "bad record header newline"};
          }
          std::string payload(length, '\0');
          if (length > 0 && !in.read(payload.data(), static_cast<std::streamsize>(length)))
          {
            return {SnapshotStatus::kCorruptedData, "truncated record payload"};
          }
          if (!in.get(ch) || ch != '\n')
          {
            return {SnapshotStatus::kCorruptedData, "bad record trailer newline"};
          }
          restored.push_back(AppliedRecord{index, term, std::move(payload)});
        }
        std::lock_guard<std::mutex> lk(mu_);
        records_ = std::move(restored);
        return {SnapshotStatus::kOk, "ok"};
      }

      std::vector<AppliedRecord> Records() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return records_;
      }

      bool ContainsPayload(const std::string &payload) const
      {
        std::lock_guard<std::mutex> lk(mu_);
        for (const auto &record : records_)
        {
          if (record.payload == payload)
          {
            return true;
          }
        }
        return false;
      }

    private:
      mutable std::mutex mu_;
      std::vector<AppliedRecord> records_;
    };

    std::string MakeTempDir(const std::string &name)
    {
      static std::atomic<std::uint64_t> seq{0};
      const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
      const auto dir = std::filesystem::temp_directory_path() /
                       ("cqupt_phase5_" + name + "_" + std::to_string(stamp) + "_" +
                        std::to_string(seq.fetch_add(1)));
      std::error_code ec;
      std::filesystem::remove_all(dir, ec);
      std::filesystem::create_directories(dir, ec);
      return dir.string();
    }

    std::vector<int> ReserveLoopbackPorts(std::size_t count)
    {
      std::vector<int> fds;
      std::vector<int> ports;
      for (std::size_t i = 0; i < count; ++i)
      {
        const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0)
        {
          for (const int open_fd : fds)
          {
            ::close(open_fd);
          }
          return {};
        }
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;
        if (::bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0)
        {
          ::close(fd);
          for (const int open_fd : fds)
          {
            ::close(open_fd);
          }
          return {};
        }
        socklen_t len = sizeof(addr);
        if (::getsockname(fd, reinterpret_cast<sockaddr *>(&addr), &len) != 0)
        {
          ::close(fd);
          for (const int open_fd : fds)
          {
            ::close(open_fd);
          }
          return {};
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
    bool WaitUntil(Predicate predicate, std::chrono::milliseconds timeout)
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
                              const std::vector<int> &group_ports,
                              int self_index,
                              std::chrono::milliseconds election_min,
                              std::chrono::milliseconds election_max,
                              std::chrono::milliseconds heartbeat,
                              std::chrono::milliseconds rpc_deadline)
    {
      NodeConfig config;
      config.node_id = node_id;
      config.address = LoopbackAddress(group_ports[static_cast<std::size_t>(self_index)]);
      for (int i = 0; i < static_cast<int>(group_ports.size()); ++i)
      {
        if (i == self_index)
        {
          continue;
        }
        PeerConfig peer;
        peer.node_id = i + 1;
        peer.address = LoopbackAddress(group_ports[static_cast<std::size_t>(i)]);
        config.peers.push_back(std::move(peer));
      }
      config.election_timeout_min = election_min;
      config.election_timeout_max = election_max;
      config.heartbeat_interval = heartbeat;
      config.rpc_deadline = rpc_deadline;
      return config;
    }

    GroupOptions MakeGroupOptions(NodeConfig config,
                                  bool snapshot_enabled,
                                  std::uint64_t snapshot_log_threshold,
                                  RecordingStateMachine **out_machine,
                                  bool auto_start)
    {
      auto machine = std::make_unique<RecordingStateMachine>();
      if (out_machine != nullptr)
      {
        *out_machine = machine.get();
      }
      GroupOptions options;
      options.node_config = std::move(config);
      options.snapshot_config.enabled = snapshot_enabled;
      if (snapshot_enabled)
      {
        options.snapshot_config.log_threshold = snapshot_log_threshold;
        options.snapshot_config.snapshot_interval = std::chrono::seconds(60);
        options.snapshot_config.max_snapshot_count = 2;
        options.snapshot_config.load_on_startup = true;
      }
      else
      {
        options.snapshot_config.load_on_startup = false;
      }
      options.state_machine = std::move(machine);
      options.auto_start = auto_start;
      return options;
    }

    ProposeResult ProposeText(RaftNode &node, const std::string &text)
    {
      Command command;
      command.payload.assign(text.begin(), text.end());
      return node.Propose(command);
    }

    std::shared_ptr<RaftNode> FindSingleLeader(
        const std::vector<std::shared_ptr<RaftNode>> &nodes)
    {
      std::shared_ptr<RaftNode> leader;
      for (const auto &node : nodes)
      {
        if (node == nullptr)
        {
          continue;
        }
        if (node->GetStatusSnapshot().role == "Leader")
        {
          if (leader != nullptr)
          {
            return nullptr;
          }
          leader = node;
        }
      }
      return leader;
    }

    // 要求唯一 Leader 且所有节点都收敛到同一 Leader 与同一任期。
    bool WaitForStableLeader(const std::vector<std::shared_ptr<RaftNode>> &nodes,
                             std::shared_ptr<RaftNode> *leader_out,
                             std::chrono::milliseconds timeout)
    {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      while (std::chrono::steady_clock::now() < deadline)
      {
        const auto leader = FindSingleLeader(nodes);
        if (leader != nullptr)
        {
          const NodeStatusSnapshot leader_status = leader->GetStatusSnapshot();
          bool converged = true;
          for (const auto &node : nodes)
          {
            const NodeStatusSnapshot status = node->GetStatusSnapshot();
            if (status.leader_id != leader_status.node_id ||
                status.term != leader_status.term)
            {
              converged = false;
              break;
            }
          }
          if (converged)
          {
            if (leader_out != nullptr)
            {
              *leader_out = leader;
            }
            return true;
          }
        }
        std::this_thread::sleep_for(20ms);
      }
      return false;
    }

    bool ProposeOnLeader(const std::vector<std::shared_ptr<RaftNode>> &nodes,
                         const std::string &text,
                         std::chrono::milliseconds timeout)
    {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      while (std::chrono::steady_clock::now() < deadline)
      {
        const auto leader = FindSingleLeader(nodes);
        if (leader != nullptr)
        {
          const ProposeResult result = ProposeText(*leader, text);
          if (result.Ok())
          {
            return true;
          }
          if (result.status != ProposeStatus::kNotLeader)
          {
            return false;
          }
        }
        std::this_thread::sleep_for(20ms);
      }
      return false;
    }

    std::string ReadPublishedSnapshotData(const std::string &snapshot_dir)
    {
      std::error_code ec;
      if (!std::filesystem::exists(snapshot_dir, ec))
      {
        return "";
      }
      for (const auto &entry : std::filesystem::directory_iterator(snapshot_dir, ec))
      {
        if (ec)
        {
          return "";
        }
        if (!entry.is_directory())
        {
          continue;
        }
        const std::string name = entry.path().filename().string();
        if (name.rfind("snapshot_", 0) != 0)
        {
          continue;
        }
        const std::filesystem::path data_path = entry.path() / "data.bin";
        if (!std::filesystem::exists(data_path, ec))
        {
          continue;
        }
        std::ifstream in(data_path, std::ios::binary);
        if (!in.is_open())
        {
          continue;
        }
        return std::string(std::istreambuf_iterator<char>(in),
                           std::istreambuf_iterator<char>());
      }
      return "";
    }

    TEST(RaftMultiGroupTest, GroupIdFormattingParsingAndHashing)
    {
      const GroupId meta0{kGroupTypeMeta, 0};
      const GroupId data0{kGroupTypeData, 0};
      EXPECT_TRUE(IsValidGroupId(meta0));
      EXPECT_FALSE(IsValidGroupId(GroupId{0, 1}));

      EXPECT_EQ(GroupIdToString(meta0), "META/0");
      EXPECT_EQ(GroupIdToString(GroupId{kGroupTypeData, 7}), "DATA/7");
      EXPECT_EQ(GroupDirectoryName(meta0), "META_0");
      EXPECT_EQ(GroupDirectoryName(GroupId{kGroupTypeData, 7}), "DATA_7");

      const auto parsed_meta = TryParseGroupId("META/0");
      ASSERT_TRUE(parsed_meta.has_value());
      EXPECT_EQ(*parsed_meta, meta0);
      const auto parsed_data = TryParseGroupId("DATA/123");
      ASSERT_TRUE(parsed_data.has_value());
      EXPECT_EQ(*parsed_data, (GroupId{kGroupTypeData, 123}));
      const GroupId custom{7, 42};
      EXPECT_EQ(GroupIdToString(custom), "TYPE_7/42");
      const auto parsed_custom = TryParseGroupId("TYPE_7/42");
      ASSERT_TRUE(parsed_custom.has_value());
      EXPECT_EQ(*parsed_custom, custom);

      for (const std::string &invalid : {"", "META", "META/", "/0", "UNKNOWN/1",
                                         "META/-1", "META/abc", "META/0/1",
                                         "META/18446744073709551616", "TYPE_0/1"})
      {
        EXPECT_FALSE(TryParseGroupId(invalid).has_value()) << invalid;
      }

      std::unordered_map<GroupId, std::string, GroupIdHash> by_id;
      by_id.emplace(meta0, "meta");
      by_id.emplace(data0, "data");
      by_id.emplace(GroupId{kGroupTypeData, 1}, "data1");
      EXPECT_EQ(by_id.size(), 3U);
      EXPECT_EQ(by_id.at(meta0), "meta");
      EXPECT_EQ(by_id.at(data0), "data");
      EXPECT_EQ(by_id.at(GroupId{kGroupTypeData, 1}), "data1");
    }

    TEST(RaftMultiGroupTest, ManagerCreateRouteAndUnknownGroupRejected)
    {
      const std::string root = MakeTempDir("manager_route");
      const GroupId meta0{kGroupTypeMeta, 0};
      const GroupId data0{kGroupTypeData, 0};
      const GroupId data1{kGroupTypeData, 1};
      const GroupId unknown_meta1{kGroupTypeMeta, 1};

      RaftGroupManager manager(root);
      EXPECT_EQ(manager.RootDir(), root);

      // 非法 GroupId / 缺状态机 / 显式共享目录都必须被拒绝且不创建资源。
      {
        NodeConfig invalid_id_cfg;
        invalid_id_cfg.node_id = 1;
        invalid_id_cfg.address = "127.0.0.1:1";
        EXPECT_EQ(manager.CreateGroup(GroupId{0, 1},
                                      MakeGroupOptions(std::move(invalid_id_cfg), false, 0,
                                                       nullptr, false))
                      .status,
                  GroupManagerStatus::kInvalidGroupId);
      }
      {
        GroupOptions no_machine;
        no_machine.node_config.node_id = 1;
        no_machine.auto_start = false;
        EXPECT_EQ(manager.CreateGroup(meta0, std::move(no_machine)).status,
                  GroupManagerStatus::kInvalidConfiguration);
      }
      {
        NodeConfig conflicting;
        conflicting.node_id = 1;
        conflicting.data_dir = (std::filesystem::path(root) / "shared_data").string();
        GroupOptions options;
        options.node_config = conflicting;
        options.state_machine = std::make_unique<RecordingStateMachine>();
        options.auto_start = false;
        EXPECT_EQ(manager.CreateGroup(meta0, std::move(options)).status,
                  GroupManagerStatus::kInvalidConfiguration);
      }
      EXPECT_FALSE(manager.HasGroup(meta0));

      RecordingStateMachine *meta_machine = nullptr;
      RecordingStateMachine *data_machine = nullptr;
      NodeConfig meta_cfg;
      meta_cfg.node_id = 1;
      meta_cfg.address = "127.0.0.1:1";
      ASSERT_TRUE(manager.CreateGroup(meta0,
                                      MakeGroupOptions(std::move(meta_cfg), false, 0,
                                                       &meta_machine, false))
                      .ok());
      NodeConfig data_cfg;
      data_cfg.node_id = 1;
      data_cfg.address = "127.0.0.1:2";
      ASSERT_TRUE(manager.CreateGroup(data0,
                                      MakeGroupOptions(std::move(data_cfg), false, 0,
                                                       &data_machine, false))
                      .ok());

      const GroupPaths meta_paths = manager.GetGroupPaths(meta0);
      const GroupPaths data_paths = manager.GetGroupPaths(data0);
      EXPECT_EQ(meta_paths.group_dir,
                (std::filesystem::path(root) / "META_0").string());
      EXPECT_EQ(meta_paths.data_dir, (std::filesystem::path(meta_paths.group_dir) / "data").string());
      EXPECT_EQ(meta_paths.snapshot_dir,
                (std::filesystem::path(meta_paths.group_dir) / "snapshots").string());
      EXPECT_EQ(data_paths.group_dir,
                (std::filesystem::path(root) / "DATA_0").string());
      EXPECT_NE(meta_paths.data_dir, data_paths.data_dir);
      EXPECT_NE(meta_paths.snapshot_dir, data_paths.snapshot_dir);
      EXPECT_TRUE(std::filesystem::exists(meta_paths.data_dir));
      EXPECT_TRUE(std::filesystem::exists(data_paths.data_dir));

      // 重复 GroupId 拒绝。
      RecordingStateMachine *dup_machine = nullptr;
      NodeConfig dup_cfg;
      dup_cfg.node_id = 1;
      EXPECT_EQ(manager.CreateGroup(meta0,
                                    MakeGroupOptions(std::move(dup_cfg), false, 0,
                                                     &dup_machine, false))
                    .status,
                GroupManagerStatus::kGroupAlreadyExists);

      // 命中分派。
      const GroupRouteResult meta_route = manager.Route(meta0);
      ASSERT_TRUE(meta_route.ok());
      ASSERT_NE(meta_route.node, nullptr);
      EXPECT_EQ(meta_route.node->GetStatusSnapshot().node_id, 1);
      const GroupRouteResult data_route = manager.Route(data0);
      ASSERT_TRUE(data_route.ok());
      ASSERT_NE(data_route.node, nullptr);
      EXPECT_NE(meta_route.node.get(), data_route.node.get());

      // 未知 GroupId 明确拒绝，不回落默认组或已存在组。
      for (const GroupId &unknown : {data1, unknown_meta1, GroupId{kGroupTypeMeta, 99}})
      {
        const GroupRouteResult route = manager.Route(unknown);
        EXPECT_FALSE(route.ok());
        EXPECT_EQ(route.status, GroupManagerStatus::kGroupNotFound);
        EXPECT_EQ(route.node, nullptr);
      }

      const std::vector<GroupId> groups = manager.ListGroups();
      ASSERT_EQ(groups.size(), 2U);
      EXPECT_EQ(groups[0], meta0);
      EXPECT_EQ(groups[1], data0);

      // 停止后的 Group 不能再被路由，也不能原地重启。
      ASSERT_TRUE(manager.StopGroup(meta0).ok());
      EXPECT_EQ(manager.Route(meta0).status, GroupManagerStatus::kGroupStopped);
      EXPECT_EQ(manager.Route(meta0).node, nullptr);
      EXPECT_EQ(manager.StartGroup(meta0).status, GroupManagerStatus::kGroupStopped);
      EXPECT_EQ(manager.StopGroup(meta0).status, GroupManagerStatus::kOk);
      EXPECT_EQ(manager.StopGroup(data1).status, GroupManagerStatus::kGroupNotFound);

      ASSERT_TRUE(manager.StopGroup(data0).ok());
      manager.StopAll();
    }

    TEST(RaftMultiGroupTest, StorageSnapshotNamespacesAndRestartRecovery)
    {
      const std::string root = MakeTempDir("namespace");
      const GroupId meta0{kGroupTypeMeta, 0};
      const GroupId data1{kGroupTypeData, 1};

      const std::vector<int> ports = ReserveLoopbackPorts(2);
      ASSERT_EQ(ports.size(), 2U);
      const std::vector<int> meta_ports = {ports[0]};
      const std::vector<int> data_ports = {ports[1]};

      GroupPaths meta_paths;
      GroupPaths data_paths;
      {
        RaftGroupManager manager(root);
        RecordingStateMachine *meta_machine = nullptr;
        RecordingStateMachine *data_machine = nullptr;

        NodeConfig meta_cfg = MakeNodeConfig(1, meta_ports, 0, 100ms, 200ms, 40ms, 120ms);
        NodeConfig data_cfg = MakeNodeConfig(1, data_ports, 0, 100ms, 200ms, 40ms, 120ms);
        ASSERT_TRUE(manager.CreateGroup(meta0,
                                        MakeGroupOptions(std::move(meta_cfg), true, 2,
                                                         &meta_machine, true))
                        .ok());
        ASSERT_TRUE(manager.CreateGroup(data1,
                                        MakeGroupOptions(std::move(data_cfg), true, 3,
                                                         &data_machine, true))
                        .ok());

        meta_paths = manager.GetGroupPaths(meta0);
        data_paths = manager.GetGroupPaths(data1);
        const auto meta_node = manager.Route(meta0).node;
        const auto data_node = manager.Route(data1).node;
        ASSERT_NE(meta_node, nullptr);
        ASSERT_NE(data_node, nullptr);

        std::shared_ptr<RaftNode> meta_leader;
        std::shared_ptr<RaftNode> data_leader;
        ASSERT_TRUE(WaitForStableLeader({meta_node}, &meta_leader, 5s));
        ASSERT_TRUE(WaitForStableLeader({data_node}, &data_leader, 5s));

        ASSERT_TRUE(ProposeText(*meta_leader, "meta-1").Ok());
        ASSERT_TRUE(ProposeText(*meta_leader, "meta-2").Ok());
        ASSERT_TRUE(ProposeText(*data_leader, "data-1").Ok());
        ASSERT_TRUE(ProposeText(*data_leader, "data-2").Ok());
        ASSERT_TRUE(WaitUntil([&]
                              { return meta_machine->Records().size() == 2U &&
                                       data_machine->Records().size() == 2U; },
                              5s));

        // 两个 Group 的 WAL 与已发布快照都落在各自命名空间内，内容互不串组。
        ASSERT_TRUE(WaitUntil([&]
                              {
                                return !ReadPublishedSnapshotData(meta_paths.snapshot_dir).empty() &&
                                       !ReadPublishedSnapshotData(data_paths.snapshot_dir).empty();
                              },
                              5s));
        EXPECT_TRUE(std::filesystem::exists(
            std::filesystem::path(meta_paths.data_dir) / "log" / "wal.index"));
        EXPECT_TRUE(std::filesystem::exists(
            std::filesystem::path(data_paths.data_dir) / "log" / "wal.index"));
        const std::string meta_snapshot_data =
            ReadPublishedSnapshotData(meta_paths.snapshot_dir);
        const std::string data_snapshot_data =
            ReadPublishedSnapshotData(data_paths.snapshot_dir);
        EXPECT_NE(meta_snapshot_data.find("meta-1"), std::string::npos);
        EXPECT_EQ(meta_snapshot_data.find("data-1"), std::string::npos);
        EXPECT_NE(data_snapshot_data.find("data-1"), std::string::npos);
        EXPECT_EQ(data_snapshot_data.find("meta-1"), std::string::npos);

        // 单组业务记录隔离：meta 组只看到 meta 载荷，data 组只看到 data 载荷。
        const auto meta_records = meta_machine->Records();
        ASSERT_EQ(meta_records.size(), 2U);
        EXPECT_EQ(meta_records[0].payload, "meta-1");
        EXPECT_EQ(meta_records[1].payload, "meta-2");
        const auto data_records = data_machine->Records();
        ASSERT_EQ(data_records.size(), 2U);
        EXPECT_EQ(data_records[0].payload, "data-1");
        EXPECT_EQ(data_records[1].payload, "data-2");
      }

      // 重启：新建管理器复用同一 root，两个 Group 各自从自己的快照 + WAL 恢复。
      {
        RaftGroupManager restarted(root);
        RecordingStateMachine *meta_machine = nullptr;
        RecordingStateMachine *data_machine = nullptr;
        NodeConfig meta_cfg;
        meta_cfg.node_id = 1;
        meta_cfg.address = "127.0.0.1:1";
        NodeConfig data_cfg;
        data_cfg.node_id = 1;
        data_cfg.address = "127.0.0.1:2";
        ASSERT_TRUE(restarted.CreateGroup(meta0,
                                          MakeGroupOptions(std::move(meta_cfg), true, 2,
                                                           &meta_machine, false))
                        .ok());
        ASSERT_TRUE(restarted.CreateGroup(data1,
                                          MakeGroupOptions(std::move(data_cfg), true, 3,
                                                           &data_machine, false))
                        .ok());
        ASSERT_TRUE(WaitUntil([&]
                              { return meta_machine->Records().size() == 2U &&
                                       data_machine->Records().size() == 2U; },
                              3s));
        const auto meta_records = meta_machine->Records();
        ASSERT_EQ(meta_records.size(), 2U);
        EXPECT_EQ(meta_records[0].payload, "meta-1");
        EXPECT_EQ(meta_records[1].payload, "meta-2");
        const auto data_records = data_machine->Records();
        ASSERT_EQ(data_records.size(), 2U);
        EXPECT_EQ(data_records[0].payload, "data-1");
        EXPECT_EQ(data_records[1].payload, "data-2");
      }
    }

    TEST(RaftMultiGroupTest, IndependentGroupsAndMembershipIsolation)
    {
      const std::string root = MakeTempDir("independent_groups");
      const GroupId meta0{kGroupTypeMeta, 0};
      const GroupId data1{kGroupTypeData, 1};
      const GroupId data2{kGroupTypeData, 2};

      const std::vector<int> ports = ReserveLoopbackPorts(7);
      ASSERT_EQ(ports.size(), 7U);
      const std::vector<int> meta_ports = {ports[0], ports[1], ports[2]};
      const std::vector<int> data_ports = {ports[3], ports[4], ports[5]};

      std::vector<std::unique_ptr<RaftGroupManager>> managers;
      for (int osd = 1; osd <= 3; ++osd)
      {
        managers.push_back(std::make_unique<RaftGroupManager>(
            (std::filesystem::path(root) / ("osd_" + std::to_string(osd))).string()));
      }

      std::vector<std::shared_ptr<RaftNode>> meta_nodes(3);
      std::vector<std::shared_ptr<RaftNode>> data_nodes(3);
      std::vector<RecordingStateMachine *> meta_machines(3, nullptr);
      std::vector<RecordingStateMachine *> data_machines(3, nullptr);

      for (int osd = 0; osd < 3; ++osd)
      {
        NodeConfig meta_cfg =
            MakeNodeConfig(osd + 1, meta_ports, osd, 120ms, 240ms, 40ms, 100ms);
        ASSERT_TRUE(managers[osd]->CreateGroup(
                                   meta0,
                                   MakeGroupOptions(std::move(meta_cfg), false, 0,
                                                    &meta_machines[osd], true))
                        .ok());
        meta_nodes[osd] = managers[osd]->Route(meta0).node;
        ASSERT_NE(meta_nodes[osd], nullptr);

        NodeConfig data_cfg =
            MakeNodeConfig(osd + 1, data_ports, osd, 120ms, 240ms, 40ms, 100ms);
        ASSERT_TRUE(managers[osd]->CreateGroup(
                                   data1,
                                   MakeGroupOptions(std::move(data_cfg), false, 0,
                                                    &data_machines[osd], true))
                        .ok());
        data_nodes[osd] = managers[osd]->Route(data1).node;
        ASSERT_NE(data_nodes[osd], nullptr);
      }

      // 同一 OSD1 额外承载单节点组 C：成员集只有 {1}，与 A/B 的三成员配置互不干扰。
      RecordingStateMachine *single_machine = nullptr;
      NodeConfig single_cfg;
      single_cfg.node_id = 1;
      single_cfg.address = LoopbackAddress(ports[6]);
      single_cfg.election_timeout_min = 100ms;
      single_cfg.election_timeout_max = 200ms;
      single_cfg.heartbeat_interval = 40ms;
      single_cfg.rpc_deadline = 100ms;
      ASSERT_TRUE(managers[0]->CreateGroup(
                                 data2,
                                 MakeGroupOptions(std::move(single_cfg), false, 0,
                                                  &single_machine, true))
                      .ok());
      const auto single_node = managers[0]->Route(data2).node;
      ASSERT_NE(single_node, nullptr);

      std::shared_ptr<RaftNode> meta_leader;
      std::shared_ptr<RaftNode> data_leader;
      std::shared_ptr<RaftNode> single_leader;
      ASSERT_TRUE(WaitForStableLeader(meta_nodes, &meta_leader, 8s));
      ASSERT_TRUE(WaitForStableLeader(data_nodes, &data_leader, 8s));
      ASSERT_TRUE(WaitForStableLeader({single_node}, &single_leader, 5s));

      // 成员配置按组独立：A/B 为三投票者，C 为单投票者。
      const CommittedMembershipQuorumSummary meta_membership =
          meta_leader->GetCommittedMembershipQuorumSummary();
      const CommittedMembershipQuorumSummary data_membership =
          data_leader->GetCommittedMembershipQuorumSummary();
      const CommittedMembershipQuorumSummary single_membership =
          single_leader->GetCommittedMembershipQuorumSummary();
      EXPECT_EQ(meta_membership.voter_count, 3U);
      EXPECT_EQ(meta_membership.quorum_size, 2U);
      EXPECT_EQ(data_membership.voter_count, 3U);
      EXPECT_EQ(data_membership.quorum_size, 2U);
      EXPECT_EQ(single_membership.voter_count, 1U);
      EXPECT_EQ(single_membership.quorum_size, 1U);
      EXPECT_EQ(single_membership.voter_ids, std::vector<int>({1}));

      ASSERT_TRUE(ProposeText(*meta_leader, "meta-payload").Ok());
      ASSERT_TRUE(ProposeText(*data_leader, "data-payload").Ok());
      ASSERT_TRUE(ProposeText(*single_leader, "single-payload").Ok());

      ASSERT_TRUE(WaitUntil([&]
                            {
                              for (int i = 0; i < 3; ++i)
                              {
                                if (!meta_machines[i]->ContainsPayload("meta-payload") ||
                                    !data_machines[i]->ContainsPayload("data-payload"))
                                {
                                  return false;
                                }
                              }
                              return single_machine->ContainsPayload("single-payload");
                            },
                            5s));

      for (int i = 0; i < 3; ++i)
      {
        for (const auto &record : meta_machines[i]->Records())
        {
          EXPECT_EQ(record.payload, "meta-payload");
        }
        for (const auto &record : data_machines[i]->Records())
        {
          EXPECT_EQ(record.payload, "data-payload");
        }
      }
      for (const auto &record : single_machine->Records())
      {
        EXPECT_EQ(record.payload, "single-payload");
      }
      EXPECT_FALSE(meta_machines[0]->ContainsPayload("data-payload"));
      EXPECT_FALSE(data_machines[0]->ContainsPayload("single-payload"));
    }

    TEST(RaftMultiGroupTest, GroupFailureDoesNotBlockOtherGroup)
    {
      const std::string root = MakeTempDir("group_failure");
      const GroupId meta0{kGroupTypeMeta, 0};
      const GroupId data1{kGroupTypeData, 1};

      const std::vector<int> ports = ReserveLoopbackPorts(6);
      ASSERT_EQ(ports.size(), 6U);
      const std::vector<int> meta_ports = {ports[0], ports[1], ports[2]};
      const std::vector<int> data_ports = {ports[3], ports[4], ports[5]};

      std::vector<std::unique_ptr<RaftGroupManager>> managers;
      for (int osd = 1; osd <= 3; ++osd)
      {
        managers.push_back(std::make_unique<RaftGroupManager>(
            (std::filesystem::path(root) / ("osd_" + std::to_string(osd))).string()));
      }

      std::vector<std::shared_ptr<RaftNode>> meta_nodes(3);
      std::vector<std::shared_ptr<RaftNode>> data_nodes(3);
      std::vector<RecordingStateMachine *> meta_machines(3, nullptr);
      std::vector<RecordingStateMachine *> data_machines(3, nullptr);

      for (int osd = 0; osd < 3; ++osd)
      {
        NodeConfig meta_cfg =
            MakeNodeConfig(osd + 1, meta_ports, osd, 120ms, 240ms, 40ms, 100ms);
        ASSERT_TRUE(managers[osd]->CreateGroup(
                                   meta0,
                                   MakeGroupOptions(std::move(meta_cfg), false, 0,
                                                    &meta_machines[osd], true))
                        .ok());
        meta_nodes[osd] = managers[osd]->Route(meta0).node;
        ASSERT_NE(meta_nodes[osd], nullptr);

        NodeConfig data_cfg =
            MakeNodeConfig(osd + 1, data_ports, osd, 120ms, 240ms, 40ms, 100ms);
        ASSERT_TRUE(managers[osd]->CreateGroup(
                                   data1,
                                   MakeGroupOptions(std::move(data_cfg), false, 0,
                                                    &data_machines[osd], true))
                        .ok());
        data_nodes[osd] = managers[osd]->Route(data1).node;
        ASSERT_NE(data_nodes[osd], nullptr);
      }

      std::shared_ptr<RaftNode> meta_leader;
      std::shared_ptr<RaftNode> data_leader;
      ASSERT_TRUE(WaitForStableLeader(meta_nodes, &meta_leader, 8s));
      ASSERT_TRUE(WaitForStableLeader(data_nodes, &data_leader, 8s));

      ASSERT_TRUE(ProposeText(*meta_leader, "meta-before").Ok());
      ASSERT_TRUE(ProposeText(*data_leader, "data-before").Ok());
      ASSERT_TRUE(WaitUntil([&]
                            {
                              for (int i = 0; i < 3; ++i)
                              {
                                if (!meta_machines[i]->ContainsPayload("meta-before") ||
                                    !data_machines[i]->ContainsPayload("data-before"))
                                {
                                  return false;
                                }
                              }
                              return true;
                            },
                            5s));

      // 注入 A 组故障：停止 osd2/osd3 上的 META/0 组（两组失去多数派），B 组三节点毫发无损。
      ASSERT_TRUE(managers[1]->StopGroup(meta0).ok());
      ASSERT_TRUE(managers[2]->StopGroup(meta0).ok());

      const std::shared_ptr<RaftNode> surviving_meta = meta_nodes[0];
      const NodeStatusSnapshot meta_before_outage = surviving_meta->GetStatusSnapshot();
      const std::vector<AppliedRecord> meta_records_before_outage =
          meta_machines[0]->Records();
      const ProposeResult outage_result =
          ProposeText(*surviving_meta, "meta-during-outage");
      EXPECT_FALSE(outage_result.Ok());
      const NodeStatusSnapshot meta_after_outage = surviving_meta->GetStatusSnapshot();
      EXPECT_EQ(meta_after_outage.commit_index, meta_before_outage.commit_index);
      EXPECT_EQ(meta_after_outage.last_applied, meta_before_outage.last_applied);
      EXPECT_EQ(meta_machines[0]->Records().size(), meta_records_before_outage.size());
      EXPECT_FALSE(meta_machines[0]->ContainsPayload("meta-during-outage"));

      // A 组故障期间 B 组继续提交与应用两条新日志。
      ASSERT_TRUE(ProposeOnLeader(data_nodes, "data-after-1", 3s));
      ASSERT_TRUE(ProposeOnLeader(data_nodes, "data-after-2", 3s));
      ASSERT_TRUE(WaitUntil([&]
                            {
                              for (int i = 0; i < 3; ++i)
                              {
                                if (!data_machines[i]->ContainsPayload("data-after-1") ||
                                    !data_machines[i]->ContainsPayload("data-after-2"))
                                {
                                  return false;
                                }
                              }
                              return true;
                            },
                            5s));
      for (const auto &record : data_machines[0]->Records())
      {
        EXPECT_EQ(record.payload.rfind("data-", 0), 0U);
      }
      for (const auto &record : meta_machines[0]->Records())
      {
        EXPECT_EQ(record.payload.rfind("meta-", 0), 0U);
      }
    }

    TEST(RaftMultiGroupTest, SameOsdLeaderInOneGroupFollowerInAnother)
    {
      const std::string root = MakeTempDir("same_osd_roles");
      const GroupId meta0{kGroupTypeMeta, 0};
      const GroupId data1{kGroupTypeData, 1};

      const std::vector<int> ports = ReserveLoopbackPorts(6);
      ASSERT_EQ(ports.size(), 6U);
      const std::vector<int> meta_ports = {ports[0], ports[1], ports[2]};
      const std::vector<int> data_ports = {ports[3], ports[4], ports[5]};

      std::vector<std::unique_ptr<RaftGroupManager>> managers;
      for (int osd = 1; osd <= 3; ++osd)
      {
        managers.push_back(std::make_unique<RaftGroupManager>(
            (std::filesystem::path(root) / ("osd_" + std::to_string(osd))).string()));
      }

      std::vector<std::shared_ptr<RaftNode>> meta_nodes(3);
      std::vector<std::shared_ptr<RaftNode>> data_nodes(3);
      std::vector<RecordingStateMachine *> meta_machines(3, nullptr);
      std::vector<RecordingStateMachine *> data_machines(3, nullptr);

      for (int osd = 0; osd < 3; ++osd)
      {
        // 组 A：osd1 选举超时短，其余节点长，保证 osd1 成为 A 组 Leader。
        const bool meta_preferred = (osd == 0);
        NodeConfig meta_cfg = MakeNodeConfig(
            osd + 1, meta_ports, osd,
            meta_preferred ? 80ms : 900ms,
            meta_preferred ? 120ms : 1100ms, 40ms, 120ms);
        ASSERT_TRUE(managers[osd]->CreateGroup(
                                   meta0,
                                   MakeGroupOptions(std::move(meta_cfg), false, 0,
                                                    &meta_machines[osd], false))
                        .ok());
        meta_nodes[osd] = managers[osd]->Route(meta0).node;
        ASSERT_NE(meta_nodes[osd], nullptr);

        // 组 B：osd2 选举超时短，osd1/osd3 长，保证 osd2 成为 B 组 Leader，
        // 因此同一 OSD1 在 A 组为 Leader、在 B 组为 Follower。
        const bool data_preferred = (osd == 1);
        NodeConfig data_cfg = MakeNodeConfig(
            osd + 1, data_ports, osd,
            data_preferred ? 80ms : 900ms,
            data_preferred ? 120ms : 1100ms, 40ms, 120ms);
        ASSERT_TRUE(managers[osd]->CreateGroup(
                                   data1,
                                   MakeGroupOptions(std::move(data_cfg), false, 0,
                                                    &data_machines[osd], false))
                        .ok());
        data_nodes[osd] = managers[osd]->Route(data1).node;
        ASSERT_NE(data_nodes[osd], nullptr);
      }

      // 先启动各组偏好节点所在组，再启动其余节点。
      ASSERT_TRUE(managers[0]->StartGroup(meta0).ok());
      ASSERT_TRUE(managers[1]->StartGroup(meta0).ok());
      ASSERT_TRUE(managers[2]->StartGroup(meta0).ok());
      ASSERT_TRUE(managers[1]->StartGroup(data1).ok());
      ASSERT_TRUE(managers[0]->StartGroup(data1).ok());
      ASSERT_TRUE(managers[2]->StartGroup(data1).ok());

      std::shared_ptr<RaftNode> meta_leader;
      std::shared_ptr<RaftNode> data_leader;
      ASSERT_TRUE(WaitForStableLeader(meta_nodes, &meta_leader, 10s));
      ASSERT_TRUE(WaitForStableLeader(data_nodes, &data_leader, 10s));

      const NodeStatusSnapshot osd1_meta = meta_nodes[0]->GetStatusSnapshot();
      const NodeStatusSnapshot osd1_data = data_nodes[0]->GetStatusSnapshot();
      const NodeStatusSnapshot osd2_data = data_nodes[1]->GetStatusSnapshot();
      EXPECT_EQ(osd1_meta.role, "Leader");
      EXPECT_EQ(osd1_meta.leader_id, 1);
      EXPECT_EQ(osd1_data.role, "Follower");
      EXPECT_EQ(osd1_data.leader_id, 2);
      EXPECT_EQ(osd2_data.role, "Leader");
      EXPECT_EQ(osd2_data.leader_id, 2);
      EXPECT_NE(osd1_meta.term, 0U);
      EXPECT_NE(osd1_data.term, 0U);

      // 两个组分别写入并应用，OSD1 同时承担 A 组 Leader 与 B 组 Follower 的职责互不干扰。
      ASSERT_TRUE(ProposeText(*meta_nodes[0], "same-osd-meta").Ok());
      ASSERT_TRUE(ProposeText(*data_nodes[1], "same-osd-data").Ok());
      ASSERT_TRUE(WaitUntil([&]
                            {
                              for (int i = 0; i < 3; ++i)
                              {
                                if (!meta_machines[i]->ContainsPayload("same-osd-meta") ||
                                    !data_machines[i]->ContainsPayload("same-osd-data"))
                                {
                                  return false;
                                }
                              }
                              return true;
                            },
                            5s));
      EXPECT_TRUE(meta_machines[0]->ContainsPayload("same-osd-meta"));
      EXPECT_FALSE(meta_machines[0]->ContainsPayload("same-osd-data"));
      EXPECT_TRUE(data_machines[0]->ContainsPayload("same-osd-data"));
      EXPECT_FALSE(data_machines[0]->ContainsPayload("same-osd-meta"));
    }

  } // namespace
} // namespace raftdemo
