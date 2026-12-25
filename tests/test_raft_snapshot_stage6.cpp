#include <gtest/gtest.h>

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
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "raft/common/command.h"
#include "raft/common/config.h"
#include "raft/common/log_entry.h"
#include "raft/core/raft_node.h"
#include "raft/snapshot/snapshot_storage.h"
#include "raft/state_machine/state_machine_interface.h"
#include "raft/storage/raft_storage.h"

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
               ("raft_stage6_" + name + "_" + std::to_string(stamp) + "_" +
                std::to_string(counter.fetch_add(1)));
        std::filesystem::create_directories(path);
      }

      ~TempDir()
      {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
      }
    };

    struct TestRecord
    {
      std::uint64_t index{0};
      std::uint64_t term{0};
      std::string payload;
    };

    struct SnapshotContent
    {
      std::uint64_t boundary_index{0};
      std::uint64_t boundary_term{0};
      std::vector<TestRecord> records;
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
      out.append("SST6", 4);
      AppendPod(&out, content.boundary_index);
      AppendPod(&out, content.boundary_term);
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
      if (content == nullptr || bytes.size() < 4 || bytes.compare(0, 4, "SST6") != 0)
      {
        return false;
      }
      std::size_t offset = 4;
      SnapshotContent parsed;
      if (!ReadPod(bytes, &offset, &parsed.boundary_index) ||
          !ReadPod(bytes, &offset, &parsed.boundary_term))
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
        TestRecord record;
        std::uint64_t length = 0;
        if (!ReadPod(bytes, &offset, &record.index) ||
            !ReadPod(bytes, &offset, &record.term) ||
            !ReadPod(bytes, &offset, &length) ||
            length > bytes.size() - offset)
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

    bool WriteSnapshotFile(const std::filesystem::path &path,
                           const SnapshotContent &content)
    {
      std::error_code ec;
      if (!path.parent_path().empty())
      {
        std::filesystem::create_directories(path.parent_path(), ec);
      }
      std::ofstream out(path, std::ios::binary | std::ios::trunc);
      if (!out.is_open())
      {
        return false;
      }
      const std::string bytes = SerializeSnapshotContent(content);
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
      out.flush();
      return static_cast<bool>(out);
    }

    // 不依赖任何业务类型的通用状态机：支持业务 Apply、内部条目通知、快照保存/加载与
    // GetAppliedBoundary 边界核对，用来验证 Core 只通过 IStateMachine 协调快照。
    class TestStateMachine final : public IStateMachine
    {
    public:
      ApplyResult Apply(std::uint64_t index,
                        std::uint64_t term,
                        std::span<const std::uint8_t> payload) override
      {
        std::lock_guard<std::mutex> lk(mu_);
        TestRecord record{index, term,
                          std::string(payload.begin(), payload.end())};
        state_records_.push_back(record);
        apply_history_.push_back(std::move(record));
        boundary_index_ = index;
        boundary_term_ = term;
        return {true, "ok"};
      }

      void OnInternalEntryApplied(std::uint64_t index,
                                  std::uint64_t term) override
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
          content.boundary_index = boundary_index_;
          content.boundary_term = boundary_term_;
          content.records = state_records_;
        }
        if (!WriteSnapshotFile(file_path, content))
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
        std::string bytes((std::istreambuf_iterator<char>(in)),
                          std::istreambuf_iterator<char>());
        SnapshotContent content;
        if (!DeserializeSnapshotContent(bytes, &content))
        {
          return {SnapshotStatus::kCorruptedData, "snapshot content corrupted"};
        }
        std::lock_guard<std::mutex> lk(mu_);
        state_records_ = std::move(content.records);
        boundary_index_ = content.boundary_index;
        boundary_term_ = content.boundary_term;
        return {SnapshotStatus::kOk, "ok"};
      }

      std::optional<AppliedBoundary> GetAppliedBoundary() const override
      {
        std::lock_guard<std::mutex> lk(mu_);
        return AppliedBoundary{boundary_index_, boundary_term_};
      }

      void SeedRecoveredState(std::vector<TestRecord> records,
                              std::uint64_t boundary_index,
                              std::uint64_t boundary_term)
      {
        std::lock_guard<std::mutex> lk(mu_);
        state_records_ = std::move(records);
        boundary_index_ = boundary_index;
        boundary_term_ = boundary_term;
        apply_history_.clear();
      }

      std::vector<TestRecord> StateRecords() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return state_records_;
      }

      std::vector<TestRecord> ApplyHistory() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return apply_history_;
      }

      AppliedBoundary Boundary() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return {boundary_index_, boundary_term_};
      }

    private:
      mutable std::mutex mu_;
      std::vector<TestRecord> state_records_;
      std::vector<TestRecord> apply_history_;
      std::uint64_t boundary_index_{0};
      std::uint64_t boundary_term_{0};
    };

    LogEntry MakeBusinessEntry(std::uint64_t index,
                               std::uint64_t term,
                               const std::string &payload)
    {
      LogEntry entry;
      entry.index = index;
      entry.term = term;
      entry.entry_type = LogEntryType::kBusiness;
      entry.encoding_version = kLogEntryEncodingVersion;
      entry.payload.assign(payload.begin(), payload.end());
      return entry;
    }

    bool SeedWal(const std::string &data_dir,
                 const std::vector<LogEntry> &entries,
                 std::uint64_t term,
                 std::uint64_t commit_index)
    {
      auto storage = CreateFileRaftStorage(data_dir);
      RaftStorageError error;
      if (!entries.empty())
      {
        if (!storage->Append(entries, &error))
        {
          return false;
        }
        if (!storage->SyncThrough(entries.back().index, &error))
        {
          return false;
        }
      }
      RaftHardState hard_state;
      hard_state.current_term = term;
      hard_state.voted_for = -1;
      hard_state.commit_index = commit_index;
      return storage->SaveHardState(hard_state, &error);
    }

    bool PublishSnapshot(const std::string &snapshot_dir,
                         const std::filesystem::path &work_dir,
                         const SnapshotContent &content,
                         std::uint64_t meta_index,
                         std::uint64_t meta_term)
    {
      const auto input_path = work_dir / "input_snapshot.bin";
      if (!WriteSnapshotFile(input_path, content))
      {
        return false;
      }
      auto storage = CreateFileSnapshotStorage(snapshot_dir, "snapshot");
      SnapshotMeta meta;
      std::string error;
      return storage->SaveSnapshotFile(input_path.string(), meta_index, meta_term,
                                       &meta, &error);
    }

    NodeConfig MakeConfig(const TempDir &dir, int node_id = 1)
    {
      NodeConfig config;
      config.node_id = node_id;
      config.address = "127.0.0.1:" + std::to_string(41000 + node_id);
      config.election_timeout_min = 20ms;
      config.election_timeout_max = 40ms;
      config.heartbeat_interval = 10ms;
      config.rpc_deadline = 50ms;
      config.data_dir = (dir.path / "data").string();
      return config;
    }

    snapshotConfig MakeSnapshotConfig(const TempDir &dir,
                                      std::uint64_t log_threshold)
    {
      snapshotConfig config;
      config.enabled = true;
      config.snapshot_dir = (dir.path / "snapshots").string();
      config.log_threshold = log_threshold;
      config.snapshot_interval = std::chrono::hours(1);
      config.max_snapshot_count = 3;
      config.load_on_startup = true;
      config.file_prefix = "snapshot";
      return config;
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
        std::this_thread::sleep_for(5ms);
      }
      return predicate();
    }

    Command MakeCommand(const std::string &payload)
    {
      Command command;
      command.payload.assign(payload.begin(), payload.end());
      return command;
    }

    TEST(Stage6SnapshotTest, UnsafeWalCompactionIsRefusedUntilSafeBoundaryRegistered)
    {
      TempDir dir("wal_gate");
      const std::string data_dir = (dir.path / "data").string();
      auto storage = CreateFileRaftStorage(data_dir);

      std::vector<LogEntry> entries;
      for (std::uint64_t i = 1; i <= 5; ++i)
      {
        entries.push_back(MakeBusinessEntry(i, 1, "entry-" + std::to_string(i)));
      }
      RaftStorageError error;
      ASSERT_TRUE(storage->Append(entries, &error));
      ASSERT_TRUE(storage->SyncThrough(5, &error));
      RaftHardState hard_state;
      hard_state.current_term = 1;
      hard_state.voted_for = 1;
      hard_state.commit_index = 5;
      ASSERT_TRUE(storage->SaveHardState(hard_state, &error));

      EXPECT_FALSE(storage->CompactPrefix(5, &error));
      EXPECT_EQ(error.kind, RaftStorageErrorKind::kCompactUnsafe);
      EXPECT_FALSE(storage->CompactPrefix(0, &error));
      EXPECT_EQ(error.kind, RaftStorageErrorKind::kCompactUnsafe);

      storage->SetSnapshotSafeIndex(3);
      EXPECT_FALSE(storage->CompactPrefix(5, &error));
      EXPECT_EQ(error.kind, RaftStorageErrorKind::kCompactUnsafe);

      // 被拒绝的压缩不能删除 WAL 前缀。
      {
        auto check = CreateFileRaftStorage(data_dir);
        RaftHardState loaded_state;
        std::vector<LogEntry> loaded_log;
        RaftStorageRecoveryReport report;
        RaftStorageError load_error;
        ASSERT_TRUE(check->Load(&loaded_state, &loaded_log, &report, &load_error));
        ASSERT_EQ(loaded_log.size(), 5U);
        EXPECT_EQ(loaded_log.front().index, 1U);
        EXPECT_EQ(loaded_log.back().index, 5U);
      }

      storage->SetSnapshotSafeIndex(5);
      ASSERT_TRUE(storage->CompactPrefix(5, &error));
      storage.reset();

      auto reloaded = CreateFileRaftStorage(data_dir);
      RaftHardState loaded_state;
      std::vector<LogEntry> loaded_log;
      RaftStorageRecoveryReport report;
      RaftStorageError load_error;
      ASSERT_TRUE(reloaded->Load(&loaded_state, &loaded_log, &report, &load_error));
      EXPECT_TRUE(loaded_log.empty());
      EXPECT_TRUE(report.hard_state_loaded);
      EXPECT_EQ(loaded_state.commit_index, 5U);
    }

    TEST(Stage6SnapshotTest, GenericSnapshotCompactionAndRestartReplaysOnlyWalTail)
    {
      TempDir dir("generic_compact");
      const NodeConfig config = MakeConfig(dir);
      const snapshotConfig snapshot_config = MakeSnapshotConfig(dir, 5);

      std::vector<std::string> expected_payloads;
      for (int i = 1; i <= 5; ++i)
      {
        expected_payloads.push_back("base-" + std::to_string(i));
      }
      for (int i = 1; i <= 3; ++i)
      {
        expected_payloads.push_back("tail-" + std::to_string(i));
      }

      std::uint64_t snapshot_index = 0;
      std::uint64_t last_applied_before_stop = 0;
      TestStateMachine *first_state_machine = nullptr;
      {
        auto state_machine = std::make_unique<TestStateMachine>();
        first_state_machine = state_machine.get();
        auto node = std::make_shared<RaftNode>(config, snapshot_config,
                                               std::move(state_machine));
        node->Start();

        ASSERT_TRUE(WaitFor([&node]
                            { return node->GetStatusSnapshot().role == "Leader"; }));
        for (int i = 0; i < 5; ++i)
        {
          ASSERT_TRUE(node->Propose(MakeCommand(expected_payloads[static_cast<std::size_t>(i)])).Ok());
        }
        ASSERT_TRUE(WaitFor([first_state_machine]
                            { return first_state_machine->StateRecords().size() == 5U; }));

        // 阈值触发异步快照；等待 worker 完成持久化与日志前缀压缩。
        ASSERT_TRUE(WaitFor([&node]
                            { return node->GetStatusSnapshot().snapshot_index > 0; }, 10s));
        {
          const NodeStatusSnapshot status = node->GetStatusSnapshot();
          snapshot_index = status.snapshot_index;
          EXPECT_GE(snapshot_index, 5U);
          EXPECT_EQ(status.commit_index, status.last_applied);
          EXPECT_GE(status.commit_index, snapshot_index);
        }

        for (int i = 5; i < 8; ++i)
        {
          ASSERT_TRUE(node->Propose(MakeCommand(expected_payloads[static_cast<std::size_t>(i)])).Ok());
        }
        ASSERT_TRUE(WaitFor([first_state_machine]
                            { return first_state_machine->StateRecords().size() == 8U; }));
        last_applied_before_stop = node->GetStatusSnapshot().last_applied;
        node->Stop();
      }

      // 快照已持久化，且 WAL 只保留快照覆盖点之后的连续后缀。
      {
        auto snapshot_storage = CreateFileSnapshotStorage(snapshot_config.snapshot_dir, "snapshot");
        std::vector<SnapshotMeta> snapshots;
        std::string error;
        ASSERT_TRUE(snapshot_storage->ListSnapshots(&snapshots, &error));
        ASSERT_FALSE(snapshots.empty());
        bool found_snapshot = false;
        for (const auto &meta : snapshots)
        {
          if (meta.last_included_index == snapshot_index)
          {
            found_snapshot = true;
            break;
          }
        }
        EXPECT_TRUE(found_snapshot);
      }
      {
        auto storage = CreateFileRaftStorage(config.data_dir);
        RaftHardState hard_state;
        std::vector<LogEntry> log;
        RaftStorageRecoveryReport report;
        RaftStorageError error;
        ASSERT_TRUE(storage->Load(&hard_state, &log, &report, &error));
        ASSERT_FALSE(log.empty());
        EXPECT_EQ(log.front().index, snapshot_index + 1);
        for (const auto &entry : log)
        {
          EXPECT_GT(entry.index, snapshot_index);
        }
        EXPECT_GE(log.back().index, last_applied_before_stop);
      }

      // 重启：先加载快照，再从 WAL 后缀衔接 Apply，不重放快照覆盖点及之前的条目。
      {
        auto restored_state_machine = std::make_unique<TestStateMachine>();
        TestStateMachine *restored = restored_state_machine.get();
        RaftNode restarted(config, snapshot_config, std::move(restored_state_machine));

        const AppliedBoundary boundary = restored->Boundary();
        EXPECT_EQ(boundary.index, last_applied_before_stop);
        const auto state_records = restored->StateRecords();
        ASSERT_EQ(state_records.size(), expected_payloads.size());
        for (std::size_t i = 0; i < expected_payloads.size(); ++i)
        {
          EXPECT_EQ(state_records[i].payload, expected_payloads[i]);
        }

        const auto apply_history = restored->ApplyHistory();
        ASSERT_FALSE(apply_history.empty());
        for (const auto &record : apply_history)
        {
          EXPECT_GT(record.index, snapshot_index);
        }
        const NodeStatusSnapshot status = restarted.GetStatusSnapshot();
        EXPECT_EQ(status.snapshot_index, snapshot_index);
        EXPECT_EQ(status.last_applied, last_applied_before_stop);
      }
    }

    TEST(Stage6SnapshotTest, StartupRecoverySnapshot1000ThenWal1001To1003)
    {
      TempDir dir("snapshot_1000");
      const NodeConfig config = MakeConfig(dir);
      const snapshotConfig snapshot_config = MakeSnapshotConfig(dir, 1000);

      SnapshotContent content;
      content.boundary_index = 1000;
      content.boundary_term = 2;
      content.records.reserve(1000);
      for (std::uint64_t i = 1; i <= 1000; ++i)
      {
        content.records.push_back(TestRecord{i, 2, "snap-" + std::to_string(i)});
      }
      ASSERT_TRUE(PublishSnapshot(snapshot_config.snapshot_dir, dir.path, content, 1000, 2));

      std::vector<LogEntry> wal_entries;
      wal_entries.push_back(MakeBusinessEntry(1001, 2, "wal-1001"));
      wal_entries.push_back(MakeBusinessEntry(1002, 2, "wal-1002"));
      wal_entries.push_back(MakeBusinessEntry(1003, 2, "wal-1003"));
      ASSERT_TRUE(SeedWal(config.data_dir, wal_entries, 2, 1003));

      auto state_machine = std::make_unique<TestStateMachine>();
      TestStateMachine *sm = state_machine.get();
      RaftNode node(config, snapshot_config, std::move(state_machine));

      const AppliedBoundary boundary = sm->Boundary();
      EXPECT_EQ(boundary.index, 1003U);
      EXPECT_EQ(boundary.term, 2U);

      const auto apply_history = sm->ApplyHistory();
      ASSERT_EQ(apply_history.size(), 3U);
      EXPECT_EQ(apply_history[0].index, 1001U);
      EXPECT_EQ(apply_history[1].index, 1002U);
      EXPECT_EQ(apply_history[2].index, 1003U);

      const auto state_records = sm->StateRecords();
      ASSERT_EQ(state_records.size(), 1003U);
      EXPECT_EQ(state_records.front().index, 1U);
      EXPECT_EQ(state_records.front().payload, "snap-1");
      EXPECT_EQ(state_records[1000].index, 1001U);
      EXPECT_EQ(state_records[1000].payload, "wal-1001");
      EXPECT_EQ(state_records[1002].payload, "wal-1003");

      const NodeStatusSnapshot status = node.GetStatusSnapshot();
      EXPECT_EQ(status.snapshot_index, 1000U);
      EXPECT_EQ(status.commit_index, 1003U);
      EXPECT_EQ(status.last_applied, 1003U);
      EXPECT_EQ(status.last_log_index, 1003U);
    }

    TEST(Stage6SnapshotTest, StartupRejectsSnapshotBoundaryMismatch)
    {
      for (int case_index = 0; case_index < 2; ++case_index)
      {
        TempDir dir(case_index == 0 ? "startup_boundary_index" : "startup_boundary_term");
        const NodeConfig config = MakeConfig(dir);
        const snapshotConfig snapshot_config = MakeSnapshotConfig(dir, 1000);

        SnapshotContent content;
        content.boundary_index = case_index == 0 ? 999U : 1000U;
        content.boundary_term = case_index == 0 ? 2U : 3U;
        content.records.push_back(TestRecord{1000, 2, "snap-state"});
        ASSERT_TRUE(PublishSnapshot(snapshot_config.snapshot_dir, dir.path, content, 1000, 2));

        std::vector<LogEntry> wal_entries;
        wal_entries.push_back(MakeBusinessEntry(1001, 2, "wal-1001"));
        wal_entries.push_back(MakeBusinessEntry(1002, 2, "wal-1002"));
        wal_entries.push_back(MakeBusinessEntry(1003, 2, "wal-1003"));
        ASSERT_TRUE(SeedWal(config.data_dir, wal_entries, 2, 1003));

        auto state_machine = std::make_unique<TestStateMachine>();
        std::string failure_message;
        try
        {
          RaftNode node(config, snapshot_config, std::move(state_machine));
          FAIL() << "boundary mismatch snapshot must not be accepted";
        }
        catch (const std::runtime_error &error)
        {
          failure_message = error.what();
        }
        EXPECT_NE(failure_message.find("boundary"), std::string::npos) << failure_message;

        // 被拒绝的快照不得推进恢复位置或裁剪 WAL。
        auto storage = CreateFileRaftStorage(config.data_dir);
        RaftHardState hard_state;
        std::vector<LogEntry> log;
        RaftStorageRecoveryReport report;
        RaftStorageError error;
        ASSERT_TRUE(storage->Load(&hard_state, &log, &report, &error));
        ASSERT_EQ(log.size(), 3U);
        EXPECT_EQ(log.front().index, 1001U);
        EXPECT_EQ(log.back().index, 1003U);
        EXPECT_EQ(hard_state.commit_index, 1003U);
      }
    }

    TEST(Stage6SnapshotTest, StartupRejectsCompactedWalWithoutTrustedSnapshot)
    {
      TempDir dir("startup_missing_snapshot");
      const NodeConfig config = MakeConfig(dir);
      const snapshotConfig snapshot_config = MakeSnapshotConfig(dir, 1000);

      std::vector<LogEntry> wal_entries;
      wal_entries.push_back(MakeBusinessEntry(1001, 2, "wal-1001"));
      wal_entries.push_back(MakeBusinessEntry(1002, 2, "wal-1002"));
      wal_entries.push_back(MakeBusinessEntry(1003, 2, "wal-1003"));
      ASSERT_TRUE(SeedWal(config.data_dir, wal_entries, 2, 1003));

      auto state_machine = std::make_unique<TestStateMachine>();
      std::string failure_message;
      try
      {
        RaftNode node(config, snapshot_config, std::move(state_machine));
        FAIL() << "compacted WAL without a valid snapshot must not start";
      }
      catch (const std::runtime_error &error)
      {
        failure_message = error.what();
      }
      EXPECT_NE(failure_message.find("snapshot"), std::string::npos) << failure_message;
    }

    TEST(Stage6SnapshotTest, OnlineInstallRejectsBoundaryMismatchAndRollsBackState)
    {
      for (int case_index = 0; case_index < 2; ++case_index)
      {
        TempDir dir(case_index == 0 ? "install_boundary_index" : "install_boundary_term");
        const NodeConfig config = MakeConfig(dir);
        const snapshotConfig snapshot_config = MakeSnapshotConfig(dir, 1000);

        auto state_machine = std::make_unique<TestStateMachine>();
        TestStateMachine *sm = state_machine.get();
        std::vector<TestRecord> seeded;
        for (std::uint64_t i = 1; i <= 5; ++i)
        {
          seeded.push_back(TestRecord{i, 1, "seed-" + std::to_string(i)});
        }
        sm->SeedRecoveredState(seeded, 5, 1);

        RaftNode node(config, snapshot_config, std::move(state_machine));

        SnapshotContent bad_content;
        bad_content.boundary_index = case_index == 0 ? 999U : 1000U;
        bad_content.boundary_term = case_index == 0 ? 2U : 3U;
        bad_content.records.push_back(TestRecord{1000, 2, "bad-install"});
        const std::string bad_snapshot = SerializeSnapshotContent(bad_content);

        raft::InstallSnapshotRequest bad_request;
        bad_request.set_term(2);
        bad_request.set_leader_id(2);
        bad_request.set_last_included_index(1000);
        bad_request.set_last_included_term(2);
        bad_request.set_snapshot_data(bad_snapshot);

        raft::InstallSnapshotResponse bad_response;
        node.OnInstallSnapshot(bad_request, &bad_response);
        EXPECT_FALSE(bad_response.success());
        EXPECT_NE(bad_response.message().find("boundary"), std::string::npos)
            << bad_response.message();

        // 拒绝安装：不推进 commit/last_applied/snapshot 边界，状态机与快照目录保持原样。
        {
          const NodeStatusSnapshot status = node.GetStatusSnapshot();
          EXPECT_EQ(status.snapshot_index, 0U);
          EXPECT_EQ(status.commit_index, 0U);
          EXPECT_EQ(status.last_applied, 0U);
          EXPECT_EQ(status.last_log_index, 0U);
        }
        {
          const auto records = sm->StateRecords();
          ASSERT_EQ(records.size(), 5U);
          for (std::size_t i = 0; i < records.size(); ++i)
          {
            EXPECT_EQ(records[i].payload, "seed-" + std::to_string(i + 1));
          }
          EXPECT_EQ(sm->Boundary().index, 5U);
          EXPECT_EQ(sm->Boundary().term, 1U);
        }
        {
          auto snapshot_storage = CreateFileSnapshotStorage(snapshot_config.snapshot_dir, "snapshot");
          std::vector<SnapshotMeta> snapshots;
          std::string error;
          ASSERT_TRUE(snapshot_storage->ListSnapshots(&snapshots, &error));
          EXPECT_TRUE(snapshots.empty());
        }

        // 同一请求换为边界一致的快照后应安装成功。
        SnapshotContent good_content;
        good_content.boundary_index = 1000;
        good_content.boundary_term = 2;
        good_content.records.push_back(TestRecord{1000, 2, "good-install"});
        raft::InstallSnapshotRequest good_request = bad_request;
        good_request.set_snapshot_data(SerializeSnapshotContent(good_content));

        raft::InstallSnapshotResponse good_response;
        node.OnInstallSnapshot(good_request, &good_response);
        EXPECT_TRUE(good_response.success()) << good_response.message();

        const NodeStatusSnapshot status = node.GetStatusSnapshot();
        EXPECT_EQ(status.snapshot_index, 1000U);
        EXPECT_EQ(status.commit_index, 1000U);
        EXPECT_EQ(status.last_applied, 1000U);
        EXPECT_EQ(sm->Boundary().index, 1000U);
        EXPECT_EQ(sm->Boundary().term, 2U);
        const auto restored_records = sm->StateRecords();
        ASSERT_EQ(restored_records.size(), 1U);
        EXPECT_EQ(restored_records[0].payload, "good-install");
      }
    }

  } // namespace
} // namespace raftdemo
