#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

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
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "raft/common/command.h"
#include "raft/common/config.h"
#include "raft/common/log_entry.h"
#include "raft/core/raft_node.h"
#include "raft/group/group_id.h"
#include "raft/group/raft_group_manager.h"
#include "raft/snapshot/snapshot_storage.h"
#include "raft/state_machine/state_machine_interface.h"
#include "raft/storage/raft_storage.h"

namespace raftdemo
{
  namespace
  {
    using namespace std::chrono_literals;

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

    void AppendBytes(std::string *out, const std::string &bytes)
    {
      AppendPod(out, static_cast<std::uint64_t>(bytes.size()));
      out->append(bytes);
    }

    bool ReadBytes(const std::string &in, std::size_t *offset, std::string *out)
    {
      std::uint64_t length = 0;
      if (!ReadPod(in, offset, &length) || length > in.size() - *offset)
      {
        return false;
      }
      out->assign(in.data() + *offset, static_cast<std::size_t>(length));
      *offset += static_cast<std::size_t>(length);
      return true;
    }

    std::vector<std::uint8_t> ToPayload(const std::string &bytes)
    {
      return std::vector<std::uint8_t>(bytes.begin(), bytes.end());
    }

    bool ReadFileToString(const std::string &file_path, std::string *out)
    {
      std::ifstream in(file_path, std::ios::binary);
      if (!in.is_open())
      {
        return false;
      }
      out->assign((std::istreambuf_iterator<char>(in)),
                  std::istreambuf_iterator<char>());
      return static_cast<bool>(in) || in.eof();
    }

    bool WriteStringToFile(const std::string &file_path, const std::string &bytes)
    {
      std::error_code ec;
      const std::filesystem::path path(file_path);
      if (!path.parent_path().empty())
      {
        std::filesystem::create_directories(path.parent_path(), ec);
      }
      std::ofstream out(file_path, std::ios::binary | std::ios::trunc);
      if (!out.is_open())
      {
        return false;
      }
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
      out.flush();
      return static_cast<bool>(out);
    }

    // 仅实现 IStateMachine 的 Mock 元数据状态机：PUT/DELETE 键值操作 + 自有 "MMDS1" 快照格式。
    class MockMetadataStateMachine final : public IStateMachine
    {
    public:
      static constexpr std::string_view kSnapshotMagic = "MMDS1";

      static std::vector<std::uint8_t> PutCommand(const std::string &key,
                                                  const std::string &value)
      {
        std::string bytes;
        bytes.push_back('P');
        AppendBytes(&bytes, key);
        AppendBytes(&bytes, value);
        return ToPayload(bytes);
      }

      static std::vector<std::uint8_t> DeleteCommand(const std::string &key)
      {
        std::string bytes;
        bytes.push_back('D');
        AppendBytes(&bytes, key);
        return ToPayload(bytes);
      }

      static SnapshotFormatValidator MakeSnapshotValidator()
      {
        return [](const std::string &data_path,
                  std::uint64_t /*last_included_index*/,
                  std::uint64_t /*last_included_term*/,
                  std::string *error)
        {
          std::string bytes;
          if (!ReadFileToString(data_path, &bytes) ||
              bytes.size() < kSnapshotMagic.size() ||
              bytes.compare(0, kSnapshotMagic.size(), kSnapshotMagic) != 0)
          {
            if (error != nullptr)
            {
              *error = "not a mock metadata snapshot (MMDS1)";
            }
            return false;
          }
          return true;
        };
      }

      ApplyResult Apply(std::uint64_t index,
                        std::uint64_t term,
                        std::span<const std::uint8_t> payload) override
      {
        const std::string bytes(payload.begin(), payload.end());
        if (bytes.empty())
        {
          return {false, "empty mock metadata payload"};
        }
        const char op = bytes[0];
        std::size_t offset = 1;
        std::string key;
        std::string value;
        if (!ReadBytes(bytes, &offset, &key))
        {
          return {false, "truncated mock metadata key"};
        }
        if (op == 'P')
        {
          if (!ReadBytes(bytes, &offset, &value) || offset != bytes.size())
          {
            return {false, "truncated mock metadata value"};
          }
        }
        else if (op == 'D')
        {
          if (offset != bytes.size())
          {
            return {false, "unexpected trailing bytes in mock metadata delete"};
          }
        }
        else
        {
          return {false, "unknown mock metadata op"};
        }

        std::lock_guard<std::mutex> lk(mu_);
        if (op == 'P')
        {
          entries_[key] = value;
        }
        else
        {
          entries_.erase(key);
        }
        boundary_index_ = index;
        boundary_term_ = term;
        ++business_applies_;
        return {true, "mock metadata applied"};
      }

      void OnInternalEntryApplied(std::uint64_t index, std::uint64_t term) override
      {
        std::lock_guard<std::mutex> lk(mu_);
        boundary_index_ = index;
        boundary_term_ = term;
      }

      SnapshotResult SaveSnapshot(const std::string &file_path) const override
      {
        std::string bytes(kSnapshotMagic);
        {
          std::lock_guard<std::mutex> lk(mu_);
          AppendPod(&bytes, boundary_index_);
          AppendPod(&bytes, boundary_term_);
          AppendPod(&bytes, static_cast<std::uint64_t>(entries_.size()));
          for (const auto &[key, value] : entries_)
          {
            AppendBytes(&bytes, key);
            AppendBytes(&bytes, value);
          }
        }
        if (!WriteStringToFile(file_path, bytes))
        {
          return {SnapshotStatus::kIoError, "cannot write mock metadata snapshot"};
        }
        return {SnapshotStatus::kOk, "ok"};
      }

      SnapshotResult LoadSnapshot(const std::string &file_path) override
      {
        std::string bytes;
        if (!ReadFileToString(file_path, &bytes))
        {
          return {SnapshotStatus::kNotFound, "mock metadata snapshot missing"};
        }
        if (bytes.size() < kSnapshotMagic.size() ||
            bytes.compare(0, kSnapshotMagic.size(), kSnapshotMagic) != 0)
        {
          return {SnapshotStatus::kCorruptedData, "mock metadata snapshot magic mismatch"};
        }
        std::size_t offset = kSnapshotMagic.size();
        std::uint64_t boundary_index = 0;
        std::uint64_t boundary_term = 0;
        std::uint64_t count = 0;
        if (!ReadPod(bytes, &offset, &boundary_index) ||
            !ReadPod(bytes, &offset, &boundary_term) ||
            !ReadPod(bytes, &offset, &count) || count > 1000000U)
        {
          return {SnapshotStatus::kCorruptedData, "mock metadata snapshot header corrupted"};
        }
        std::unordered_map<std::string, std::string> restored;
        for (std::uint64_t i = 0; i < count; ++i)
        {
          std::string key;
          std::string value;
          if (!ReadBytes(bytes, &offset, &key) || !ReadBytes(bytes, &offset, &value))
          {
            return {SnapshotStatus::kCorruptedData, "mock metadata snapshot record corrupted"};
          }
          restored[std::move(key)] = std::move(value);
        }
        if (offset != bytes.size())
        {
          return {SnapshotStatus::kCorruptedData, "mock metadata snapshot trailing bytes"};
        }

        std::lock_guard<std::mutex> lk(mu_);
        entries_ = std::move(restored);
        boundary_index_ = boundary_index;
        boundary_term_ = boundary_term;
        business_applies_ = 0;
        return {SnapshotStatus::kOk, "ok"};
      }

      std::optional<AppliedBoundary> GetAppliedBoundary() const override
      {
        std::lock_guard<std::mutex> lk(mu_);
        return AppliedBoundary{boundary_index_, boundary_term_};
      }

      std::optional<std::string> Get(const std::string &key) const
      {
        std::lock_guard<std::mutex> lk(mu_);
        const auto it = entries_.find(key);
        if (it == entries_.end())
        {
          return std::nullopt;
        }
        return it->second;
      }

      std::size_t KeyCount() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return entries_.size();
      }

      std::uint64_t BusinessApplyCount() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return business_applies_;
      }

    private:
      mutable std::mutex mu_;
      std::unordered_map<std::string, std::string> entries_;
      std::uint64_t boundary_index_{0};
      std::uint64_t boundary_term_{0};
      std::uint64_t business_applies_{0};
    };

    // 仅实现 IStateMachine 的 Mock 数据状态机：按 chunk_id 写入/删除数据块 + 自有 "MDAT1" 快照格式。
    class MockDataStateMachine final : public IStateMachine
    {
    public:
      static constexpr std::string_view kSnapshotMagic = "MDAT1";

      static std::vector<std::uint8_t> WriteCommand(std::uint64_t chunk_id,
                                                    const std::string &data)
      {
        std::string bytes;
        bytes.push_back('W');
        AppendPod(&bytes, chunk_id);
        bytes.append(data);
        return ToPayload(bytes);
      }

      static std::vector<std::uint8_t> DeleteCommand(std::uint64_t chunk_id)
      {
        std::string bytes;
        bytes.push_back('X');
        AppendPod(&bytes, chunk_id);
        return ToPayload(bytes);
      }

      static SnapshotFormatValidator MakeSnapshotValidator()
      {
        return [](const std::string &data_path,
                  std::uint64_t /*last_included_index*/,
                  std::uint64_t /*last_included_term*/,
                  std::string *error)
        {
          std::string bytes;
          if (!ReadFileToString(data_path, &bytes) ||
              bytes.size() < kSnapshotMagic.size() ||
              bytes.compare(0, kSnapshotMagic.size(), kSnapshotMagic) != 0)
          {
            if (error != nullptr)
            {
              *error = "not a mock data snapshot (MDAT1)";
            }
            return false;
          }
          return true;
        };
      }

      ApplyResult Apply(std::uint64_t index,
                        std::uint64_t term,
                        std::span<const std::uint8_t> payload) override
      {
        const std::string bytes(payload.begin(), payload.end());
        if (bytes.size() < 9)
        {
          return {false, "truncated mock data payload"};
        }
        const char op = bytes[0];
        std::size_t offset = 1;
        std::uint64_t chunk_id = 0;
        if (!ReadPod(bytes, &offset, &chunk_id))
        {
          return {false, "truncated mock data chunk id"};
        }
        if (op != 'W' && op != 'X')
        {
          return {false, "unknown mock data op"};
        }
        std::string data(bytes.data() + offset, bytes.size() - offset);

        std::lock_guard<std::mutex> lk(mu_);
        if (op == 'W')
        {
          chunks_[chunk_id] = std::move(data);
        }
        else
        {
          chunks_.erase(chunk_id);
        }
        boundary_index_ = index;
        boundary_term_ = term;
        ++business_applies_;
        return {true, "mock data applied"};
      }

      void OnInternalEntryApplied(std::uint64_t index, std::uint64_t term) override
      {
        std::lock_guard<std::mutex> lk(mu_);
        boundary_index_ = index;
        boundary_term_ = term;
      }

      SnapshotResult SaveSnapshot(const std::string &file_path) const override
      {
        std::string bytes(kSnapshotMagic);
        {
          std::lock_guard<std::mutex> lk(mu_);
          AppendPod(&bytes, boundary_index_);
          AppendPod(&bytes, boundary_term_);
          AppendPod(&bytes, static_cast<std::uint64_t>(chunks_.size()));
          for (const auto &[chunk_id, data] : chunks_)
          {
            AppendPod(&bytes, chunk_id);
            AppendBytes(&bytes, data);
          }
        }
        if (!WriteStringToFile(file_path, bytes))
        {
          return {SnapshotStatus::kIoError, "cannot write mock data snapshot"};
        }
        return {SnapshotStatus::kOk, "ok"};
      }

      SnapshotResult LoadSnapshot(const std::string &file_path) override
      {
        std::string bytes;
        if (!ReadFileToString(file_path, &bytes))
        {
          return {SnapshotStatus::kNotFound, "mock data snapshot missing"};
        }
        if (bytes.size() < kSnapshotMagic.size() ||
            bytes.compare(0, kSnapshotMagic.size(), kSnapshotMagic) != 0)
        {
          return {SnapshotStatus::kCorruptedData, "mock data snapshot magic mismatch"};
        }
        std::size_t offset = kSnapshotMagic.size();
        std::uint64_t boundary_index = 0;
        std::uint64_t boundary_term = 0;
        std::uint64_t count = 0;
        if (!ReadPod(bytes, &offset, &boundary_index) ||
            !ReadPod(bytes, &offset, &boundary_term) ||
            !ReadPod(bytes, &offset, &count) || count > 1000000U)
        {
          return {SnapshotStatus::kCorruptedData, "mock data snapshot header corrupted"};
        }
        std::unordered_map<std::uint64_t, std::string> restored;
        for (std::uint64_t i = 0; i < count; ++i)
        {
          std::uint64_t chunk_id = 0;
          std::string data;
          if (!ReadPod(bytes, &offset, &chunk_id) || !ReadBytes(bytes, &offset, &data))
          {
            return {SnapshotStatus::kCorruptedData, "mock data snapshot record corrupted"};
          }
          restored[chunk_id] = std::move(data);
        }
        if (offset != bytes.size())
        {
          return {SnapshotStatus::kCorruptedData, "mock data snapshot trailing bytes"};
        }

        std::lock_guard<std::mutex> lk(mu_);
        chunks_ = std::move(restored);
        boundary_index_ = boundary_index;
        boundary_term_ = boundary_term;
        business_applies_ = 0;
        return {SnapshotStatus::kOk, "ok"};
      }

      std::optional<AppliedBoundary> GetAppliedBoundary() const override
      {
        std::lock_guard<std::mutex> lk(mu_);
        return AppliedBoundary{boundary_index_, boundary_term_};
      }

      std::optional<std::string> ReadChunk(std::uint64_t chunk_id) const
      {
        std::lock_guard<std::mutex> lk(mu_);
        const auto it = chunks_.find(chunk_id);
        if (it == chunks_.end())
        {
          return std::nullopt;
        }
        return it->second;
      }

      std::size_t ChunkCount() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return chunks_.size();
      }

      std::uint64_t BusinessApplyCount() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return business_applies_;
      }

    private:
      mutable std::mutex mu_;
      std::unordered_map<std::uint64_t, std::string> chunks_;
      std::uint64_t boundary_index_{0};
      std::uint64_t boundary_term_{0};
      std::uint64_t business_applies_{0};
    };

    struct TempDir
    {
      std::filesystem::path path;

      explicit TempDir(const std::string &name)
      {
        static std::atomic<std::uint64_t> counter{0};
        const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        path = std::filesystem::temp_directory_path() /
               ("raft_stage8_" + name + "_" + std::to_string(stamp) + "_" +
                std::to_string(counter.fetch_add(1)));
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
        std::filesystem::create_directories(path, ec);
      }

      ~TempDir()
      {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
      }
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

    template <typename Predicate>
    bool WaitFor(Predicate predicate, std::chrono::milliseconds timeout = 5s)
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

    NodeConfig MakeSingleNodeConfig(int port)
    {
      NodeConfig config;
      config.node_id = 1;
      config.address = "127.0.0.1:" + std::to_string(port);
      config.election_timeout_min = 20ms;
      config.election_timeout_max = 40ms;
      config.heartbeat_interval = 10ms;
      config.rpc_deadline = 80ms;
      return config;
    }

    GroupOptions MakeGroupOptions(NodeConfig config,
                                  std::unique_ptr<IStateMachine> state_machine,
                                  bool snapshot_enabled,
                                  std::uint64_t snapshot_threshold)
    {
      GroupOptions options;
      options.node_config = std::move(config);
      options.snapshot_config.enabled = snapshot_enabled;
      if (snapshot_enabled)
      {
        options.snapshot_config.log_threshold = snapshot_threshold;
        options.snapshot_config.snapshot_interval = std::chrono::hours(1);
        options.snapshot_config.max_snapshot_count = 2;
        options.snapshot_config.load_on_startup = true;
      }
      else
      {
        options.snapshot_config.load_on_startup = false;
      }
      options.state_machine = std::move(state_machine);
      options.auto_start = true;
      return options;
    }

    ProposeResult ProposePayload(RaftNode &node, std::vector<std::uint8_t> payload)
    {
      Command command;
      command.payload = std::move(payload);
      return node.Propose(command);
    }

    bool WaitLeader(const std::shared_ptr<RaftNode> &node,
                    std::chrono::milliseconds timeout = 5s)
    {
      return WaitFor([&node]
                     { return node->GetStatusSnapshot().role == "Leader"; },
                     timeout);
    }

    std::string ReadNewestSnapshotHeader(const RaftGroupManager &manager,
                                         const GroupId &group_id)
    {
      const GroupPaths paths = manager.GetGroupPaths(group_id);
      std::error_code ec;
      if (!std::filesystem::exists(paths.snapshot_dir, ec))
      {
        return "";
      }
      for (const auto &entry : std::filesystem::directory_iterator(paths.snapshot_dir, ec))
      {
        if (ec || !entry.is_directory())
        {
          continue;
        }
        const std::filesystem::path data_path = entry.path() / "data.bin";
        std::string bytes;
        if (ReadFileToString(data_path.string(), &bytes))
        {
          return bytes.substr(0, 5);
        }
      }
      return "";
    }

    // 最小 Application 装配验证：只覆写 RegisterApplicationServices 注册业务 gRPC 服务。
    class MockApplicationService final : public grpc::Service
    {
    };

    class MockApplicationNode final : public RaftNode
    {
    public:
      MockApplicationNode(NodeConfig config,
                          snapshotConfig snapshot_config,
                          std::unique_ptr<IStateMachine> state_machine)
          : RaftNode(std::move(config), std::move(snapshot_config), std::move(state_machine))
      {
        SetSnapshotFormatValidator(MockMetadataStateMachine::MakeSnapshotValidator());
      }

      bool ApplicationHookCalled() const { return application_hook_called_.load(); }
      int ApplicationServiceRegistrations() const
      {
        return application_service_registrations_.load();
      }

      void RegisterApplicationServices(grpc::ServerBuilder &builder) override
      {
        application_hook_called_.store(true);
        builder.RegisterService(&application_service_);
        application_service_registrations_.fetch_add(1);
      }

    private:
      MockApplicationService application_service_;
      std::atomic<bool> application_hook_called_{false};
      std::atomic<int> application_service_registrations_{0};
    };

    TEST(Stage8MockMetaDataTest, MockMetaAndDataShareCoreAndRunIsolated)
    {
      TempDir dir("mock_isolation");
      const std::vector<int> ports = ReserveLoopbackPorts(2);
      ASSERT_EQ(ports.size(), 2U);

      const GroupId meta_group{kGroupTypeMeta, 0};
      const GroupId data_group{kGroupTypeData, 1};
      const std::string root = dir.path.string();

      auto meta_machine = std::make_unique<MockMetadataStateMachine>();
      auto data_machine = std::make_unique<MockDataStateMachine>();
      MockMetadataStateMachine *meta_state = meta_machine.get();
      MockDataStateMachine *data_state = data_machine.get();

      RaftGroupManager manager(root);
      ASSERT_TRUE(manager.CreateGroup(
                             meta_group,
                             MakeGroupOptions(MakeSingleNodeConfig(ports[0]),
                                              std::move(meta_machine), false, 0))
                      .ok());
      ASSERT_TRUE(manager.CreateGroup(
                             data_group,
                             MakeGroupOptions(MakeSingleNodeConfig(ports[1]),
                                              std::move(data_machine), false, 0))
                      .ok());

      const auto meta_node = manager.Route(meta_group).node;
      const auto data_node = manager.Route(data_group).node;
      ASSERT_NE(meta_node, nullptr);
      ASSERT_NE(data_node, nullptr);
      EXPECT_EQ(meta_node->GetStateMachine(), meta_state);
      EXPECT_EQ(data_node->GetStateMachine(), data_state);

      ASSERT_TRUE(WaitLeader(meta_node));
      ASSERT_TRUE(WaitLeader(data_node));

      // Meta 组只提交元数据 PUT/DELETE（值包含 NUL，按不透明二进制处理）。
      const std::string binary_value("al\0pha", 6);
      ASSERT_TRUE(ProposePayload(*meta_node,
                                 MockMetadataStateMachine::PutCommand("bucket/a", binary_value))
                      .Ok());
      ASSERT_TRUE(ProposePayload(*meta_node,
                                 MockMetadataStateMachine::PutCommand("bucket/b", "beta"))
                      .Ok());
      ASSERT_TRUE(ProposePayload(*meta_node,
                                 MockMetadataStateMachine::DeleteCommand("bucket/a"))
                      .Ok());
      EXPECT_EQ(meta_state->KeyCount(), 1U);
      EXPECT_EQ(meta_state->Get("bucket/b"), std::optional<std::string>("beta"));
      EXPECT_FALSE(meta_state->Get("bucket/a").has_value());
      EXPECT_EQ(meta_state->BusinessApplyCount(), 3U);

      const std::uint64_t meta_applied_before_data =
          meta_node->GetStatusSnapshot().last_applied;

      // Data 组只提交 chunk 写入/删除。
      ASSERT_TRUE(ProposePayload(*data_node,
                                 MockDataStateMachine::WriteCommand(7, "chunk-seven"))
                      .Ok());
      ASSERT_TRUE(ProposePayload(*data_node,
                                 MockDataStateMachine::WriteCommand(9, "chunk-nine-data"))
                      .Ok());
      ASSERT_TRUE(ProposePayload(*data_node,
                                 MockDataStateMachine::DeleteCommand(7))
                      .Ok());
      EXPECT_EQ(data_state->ChunkCount(), 1U);
      EXPECT_EQ(data_state->ReadChunk(9), std::optional<std::string>("chunk-nine-data"));
      EXPECT_FALSE(data_state->ReadChunk(7).has_value());
      EXPECT_EQ(data_state->BusinessApplyCount(), 3U);

      // 两组状态机、日志进度、存储/快照命名空间互不共享。
      EXPECT_EQ(meta_node->GetStatusSnapshot().last_applied, meta_applied_before_data);
      EXPECT_NE(static_cast<const void *>(meta_state),
                static_cast<const void *>(data_state));
      const GroupPaths meta_paths = manager.GetGroupPaths(meta_group);
      const GroupPaths data_paths = manager.GetGroupPaths(data_group);
      EXPECT_NE(meta_paths.data_dir, data_paths.data_dir);
      EXPECT_NE(meta_paths.snapshot_dir, data_paths.snapshot_dir);
      EXPECT_TRUE(std::filesystem::exists(meta_paths.data_dir));
      EXPECT_TRUE(std::filesystem::exists(data_paths.data_dir));

      // 未知 GroupId 明确拒绝，不落到任何已存在组。
      const GroupRouteResult unknown = manager.Route(GroupId{kGroupTypeData, 99});
      EXPECT_FALSE(unknown.ok());
      EXPECT_EQ(unknown.status, GroupManagerStatus::kGroupNotFound);
      EXPECT_EQ(unknown.node, nullptr);

      // 停止 Meta 组不影响 Data 组继续提交与应用。
      ASSERT_TRUE(manager.StopGroup(meta_group).ok());
      EXPECT_EQ(manager.Route(meta_group).status, GroupManagerStatus::kGroupStopped);
      ASSERT_TRUE(ProposePayload(*data_node,
                                 MockDataStateMachine::WriteCommand(11, "chunk-eleven"))
                      .Ok());
      EXPECT_EQ(data_state->BusinessApplyCount(), 4U);
      EXPECT_EQ(data_state->ReadChunk(11), std::optional<std::string>("chunk-eleven"));

      manager.StopAll();
    }

    TEST(Stage8MockMetaDataTest, MockMetaAndDataSnapshotsSurviveRestart)
    {
      TempDir dir("mock_snapshot");
      const std::vector<int> ports = ReserveLoopbackPorts(2);
      ASSERT_EQ(ports.size(), 2U);

      const GroupId meta_group{kGroupTypeMeta, 0};
      const GroupId data_group{kGroupTypeData, 0};
      const std::string root = dir.path.string();

      std::vector<std::uint64_t> meta_put_indices;
      std::vector<std::uint64_t> data_write_indices;
      std::uint64_t meta_snapshot_index = 0;
      std::uint64_t data_snapshot_index = 0;

      {
        auto meta_machine = std::make_unique<MockMetadataStateMachine>();
        auto data_machine = std::make_unique<MockDataStateMachine>();
        MockMetadataStateMachine *meta_state = meta_machine.get();
        MockDataStateMachine *data_state = data_machine.get();

        RaftGroupManager manager(root);
        ASSERT_TRUE(manager.CreateGroup(
                               meta_group,
                               MakeGroupOptions(MakeSingleNodeConfig(ports[0]),
                                                std::move(meta_machine), true, 2))
                        .ok());
        ASSERT_TRUE(manager.CreateGroup(
                               data_group,
                               MakeGroupOptions(MakeSingleNodeConfig(ports[1]),
                                                std::move(data_machine), true, 2))
                        .ok());

        const auto meta_node = manager.Route(meta_group).node;
        const auto data_node = manager.Route(data_group).node;
        ASSERT_NE(meta_node, nullptr);
        ASSERT_NE(data_node, nullptr);
        meta_node->SetSnapshotFormatValidator(MockMetadataStateMachine::MakeSnapshotValidator());
        data_node->SetSnapshotFormatValidator(MockDataStateMachine::MakeSnapshotValidator());

        ASSERT_TRUE(WaitLeader(meta_node));
        ASSERT_TRUE(WaitLeader(data_node));

        for (int i = 0; i < 3; ++i)
        {
          const ProposeResult result = ProposePayload(
              *meta_node,
              MockMetadataStateMachine::PutCommand("meta-" + std::to_string(i),
                                                   "value-" + std::to_string(i)));
          ASSERT_TRUE(result.Ok());
          meta_put_indices.push_back(result.log_index);
        }
        for (int i = 0; i < 3; ++i)
        {
          const ProposeResult result = ProposePayload(
              *data_node,
              MockDataStateMachine::WriteCommand(
                  static_cast<std::uint64_t>(100 + i), "data-block-" + std::to_string(i)));
          ASSERT_TRUE(result.Ok());
          data_write_indices.push_back(result.log_index);
        }

        // 等待两组各自生成快照，并核对快照文件使用各自的自定义格式。
        ASSERT_TRUE(WaitFor([&meta_node]
                            { return meta_node->GetStatusSnapshot().snapshot_index > 0; },
                            10s));
        ASSERT_TRUE(WaitFor([&data_node]
                            { return data_node->GetStatusSnapshot().snapshot_index > 0; },
                            10s));

        // 快照后继续提交少量尾日志（走 WAL，不进入快照）。
        const ProposeResult meta_tail = ProposePayload(
            *meta_node, MockMetadataStateMachine::PutCommand("meta-tail", "tail-value"));
        ASSERT_TRUE(meta_tail.Ok());
        meta_put_indices.push_back(meta_tail.log_index);
        const ProposeResult data_tail = ProposePayload(
            *data_node, MockDataStateMachine::WriteCommand(999, "tail-block"));
        ASSERT_TRUE(data_tail.Ok());
        data_write_indices.push_back(data_tail.log_index);

        EXPECT_EQ(meta_state->KeyCount(), 4U);
        EXPECT_EQ(data_state->ChunkCount(), 4U);

        manager.StopGroup(meta_group);
        manager.StopGroup(data_group);
        manager.StopAll();
      }

      // 从磁盘读取实际快照边界，用于核对重启后仅重放快照之后的 WAL 尾。
      std::uint64_t meta_snapshot_boundary = 0;
      std::uint64_t data_snapshot_boundary = 0;
      {
        RaftGroupManager probe(root);
        const GroupPaths meta_paths = probe.GetGroupPaths(meta_group);
        const GroupPaths data_paths = probe.GetGroupPaths(data_group);
        EXPECT_EQ(ReadNewestSnapshotHeader(probe, meta_group), "MMDS1");
        EXPECT_EQ(ReadNewestSnapshotHeader(probe, data_group), "MDAT1");

        auto meta_snapshot_storage =
            CreateFileSnapshotStorage(meta_paths.snapshot_dir, "snapshot");
        auto data_snapshot_storage =
            CreateFileSnapshotStorage(data_paths.snapshot_dir, "snapshot");
        SnapshotMeta meta_meta;
        SnapshotMeta data_meta;
        bool has_meta_snapshot = false;
        bool has_data_snapshot = false;
        std::string error;
        ASSERT_TRUE(meta_snapshot_storage->LoadLatestValidSnapshot(&meta_meta,
                                                                    &has_meta_snapshot,
                                                                    &error));
        ASSERT_TRUE(data_snapshot_storage->LoadLatestValidSnapshot(&data_meta,
                                                                    &has_data_snapshot,
                                                                    &error));
        ASSERT_TRUE(has_meta_snapshot);
        ASSERT_TRUE(has_data_snapshot);
        meta_snapshot_boundary = meta_meta.last_included_index;
        data_snapshot_boundary = data_meta.last_included_index;
        EXPECT_GT(meta_snapshot_boundary, 0U);
        EXPECT_GT(data_snapshot_boundary, 0U);
        EXPECT_GT(meta_snapshot_boundary, meta_put_indices.front());
        EXPECT_GT(data_snapshot_boundary, data_write_indices.front());
      }

      // 重启：新状态机实例仅通过 IStateMachine 快照/Apply 接口恢复各自业务状态。
      {
        auto meta_machine = std::make_unique<MockMetadataStateMachine>();
        auto data_machine = std::make_unique<MockDataStateMachine>();
        MockMetadataStateMachine *meta_state = meta_machine.get();
        MockDataStateMachine *data_state = data_machine.get();

        RaftGroupManager manager(root);
        ASSERT_TRUE(manager.CreateGroup(
                               meta_group,
                               MakeGroupOptions(MakeSingleNodeConfig(ports[0]),
                                                std::move(meta_machine), true, 2))
                        .ok());
        ASSERT_TRUE(manager.CreateGroup(
                               data_group,
                               MakeGroupOptions(MakeSingleNodeConfig(ports[1]),
                                                std::move(data_machine), true, 2))
                        .ok());
        const auto meta_node = manager.Route(meta_group).node;
        const auto data_node = manager.Route(data_group).node;
        ASSERT_NE(meta_node, nullptr);
        ASSERT_NE(data_node, nullptr);
        ASSERT_TRUE(WaitLeader(meta_node));
        ASSERT_TRUE(WaitLeader(data_node));

        for (int i = 0; i < 3; ++i)
        {
          EXPECT_EQ(meta_state->Get("meta-" + std::to_string(i)),
                    std::optional<std::string>("value-" + std::to_string(i)));
          EXPECT_EQ(data_state->ReadChunk(static_cast<std::uint64_t>(100 + i)),
                    std::optional<std::string>("data-block-" + std::to_string(i)));
        }
        EXPECT_EQ(meta_state->Get("meta-tail"),
                  std::optional<std::string>("tail-value"));
        EXPECT_EQ(data_state->ReadChunk(999),
                  std::optional<std::string>("tail-block"));
        EXPECT_EQ(meta_state->KeyCount(), 4U);
        EXPECT_EQ(data_state->ChunkCount(), 4U);

        std::uint64_t meta_replayed = 0;
        for (const std::uint64_t index : meta_put_indices)
        {
          if (index > meta_snapshot_boundary)
          {
            ++meta_replayed;
          }
        }
        std::uint64_t data_replayed = 0;
        for (const std::uint64_t index : data_write_indices)
        {
          if (index > data_snapshot_boundary)
          {
            ++data_replayed;
          }
        }
        EXPECT_EQ(meta_state->BusinessApplyCount(), meta_replayed);
        EXPECT_EQ(data_state->BusinessApplyCount(), data_replayed);
        manager.StopAll();
      }
    }

    TEST(Stage8MockMetaDataTest, RaftStorageInterfaceSupportsStandaloneAssembly)
    {
      TempDir dir("storage_iface");
      const std::string data_dir = (dir.path / "data").string();
      auto storage = CreateFileRaftStorage(data_dir);

      std::vector<LogEntry> entries;
      for (std::uint64_t i = 1; i <= 4; ++i)
      {
        LogEntry entry;
        entry.index = i;
        entry.term = 2;
        entry.entry_type = LogEntryType::kBusiness;
        entry.encoding_version = kLogEntryEncodingVersion;
        const std::string payload = "storage-payload-" + std::to_string(i);
        entry.payload.assign(payload.begin(), payload.end());
        entries.push_back(std::move(entry));
      }
      RaftStorageError error;
      ASSERT_TRUE(storage->Append(entries, &error));
      ASSERT_TRUE(storage->SyncThrough(4, &error));
      RaftHardState hard_state;
      hard_state.current_term = 2;
      hard_state.voted_for = 1;
      hard_state.commit_index = 4;
      ASSERT_TRUE(storage->SaveHardState(hard_state, &error));

      std::vector<LogEntry> range;
      ASSERT_TRUE(storage->ReadRange(2, 0, &range, &error));
      ASSERT_EQ(range.size(), 3U);
      EXPECT_EQ(range.front().index, 2U);
      EXPECT_EQ(std::string(range.back().payload.begin(), range.back().payload.end()),
                "storage-payload-4");

      ASSERT_TRUE(storage->TruncateSuffix(4, &error));
      hard_state.commit_index = 3;
      ASSERT_TRUE(storage->SaveHardState(hard_state, &error));
      range.clear();
      ASSERT_TRUE(storage->ReadRange(1, 0, &range, &error));
      ASSERT_EQ(range.size(), 3U);
      EXPECT_EQ(range.back().index, 3U);

      // 未登记安全边界时拒绝压缩；登记快照安全边界后允许压缩前缀。
      EXPECT_FALSE(storage->CompactPrefix(2, &error));
      EXPECT_EQ(error.kind, RaftStorageErrorKind::kCompactUnsafe);
      storage->SetSnapshotSafeIndex(2);
      ASSERT_TRUE(storage->CompactPrefix(2, &error));
      EXPECT_EQ(storage->SnapshotSafeIndex(), 2U);
      storage.reset();

      auto reloaded = CreateFileRaftStorage(data_dir);
      RaftHardState loaded_state;
      std::vector<LogEntry> loaded_log;
      RaftStorageRecoveryReport report;
      RaftStorageError load_error;
      ASSERT_TRUE(reloaded->Load(&loaded_state, &loaded_log, &report, &load_error));
      EXPECT_TRUE(report.hard_state_loaded);
      EXPECT_EQ(loaded_state.current_term, 2U);
      EXPECT_EQ(loaded_state.voted_for, 1);
      ASSERT_EQ(loaded_log.size(), 1U);
      EXPECT_EQ(loaded_log.front().index, 3U);
    }

    TEST(Stage8MockMetaDataTest, ApplicationAssemblyHookRegistersServiceWithoutCoreChanges)
    {
      TempDir dir("application_hook");
      const std::vector<int> ports = ReserveLoopbackPorts(1);
      ASSERT_EQ(ports.size(), 1U);

      NodeConfig config = MakeSingleNodeConfig(ports[0]);
      config.data_dir = (dir.path / "data").string();
      snapshotConfig snapshot_config;
      snapshot_config.enabled = false;
      snapshot_config.snapshot_dir = (dir.path / "snapshots").string();
      snapshot_config.load_on_startup = false;

      auto machine = std::make_unique<MockMetadataStateMachine>();
      MockMetadataStateMachine *state = machine.get();
      auto node = std::make_shared<MockApplicationNode>(
          std::move(config), snapshot_config, std::move(machine));
      node->Start();

      ASSERT_TRUE(WaitFor([&node]
                          { return node->GetStatusSnapshot().role == "Leader"; }));
      EXPECT_TRUE(node->ApplicationHookCalled());
      EXPECT_EQ(node->ApplicationServiceRegistrations(), 1);
      EXPECT_EQ(node->GetStateMachine(), state);

      ASSERT_TRUE(ProposePayload(
                      *node, MockMetadataStateMachine::PutCommand("app/key", "app-value"))
                      .Ok());
      EXPECT_EQ(state->Get("app/key"), std::optional<std::string>("app-value"));

      node->Stop();
    }

  } // namespace
} // namespace raftdemo
