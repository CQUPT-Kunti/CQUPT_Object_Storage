#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include "raft/common/log_entry.h"
#include "raft/storage/raft_storage.h"

namespace raftdemo
{
  namespace
  {

    std::string MakeUniqueDataDir(const std::string &name)
    {
      const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
      const std::filesystem::path dir =
          std::filesystem::temp_directory_path() /
          ("cqupt_raft_wal_" + name + "_" + std::to_string(stamp));
      std::error_code ec;
      std::filesystem::remove_all(dir, ec);
      std::filesystem::create_directories(dir, ec);
      return dir.string();
    }

    void CleanupDataDir(const std::string &dir)
    {
      std::error_code ec;
      std::filesystem::remove_all(dir, ec);
    }

    LogEntry MakeEntry(std::uint64_t index,
                       std::uint64_t term,
                       std::vector<std::uint8_t> payload,
                       LogEntryType type = LogEntryType::kBusiness)
    {
      LogEntry entry;
      entry.index = index;
      entry.term = term;
      entry.entry_type = type;
      entry.encoding_version = kLogEntryEncodingVersion;
      entry.payload = std::move(payload);
      return entry;
    }

    std::vector<std::uint8_t> Bytes(const std::string &text)
    {
      return std::vector<std::uint8_t>(text.begin(), text.end());
    }

    std::vector<std::string> SegmentFiles(const std::string &data_dir)
    {
      std::vector<std::string> names;
      const std::filesystem::path log_dir =
          std::filesystem::path(data_dir) / "log";
      std::error_code ec;
      if (!std::filesystem::exists(log_dir, ec))
      {
        return names;
      }
      for (const auto &entry : std::filesystem::directory_iterator(log_dir, ec))
      {
        if (ec)
        {
          break;
        }
        const std::string filename = entry.path().filename().string();
        if (filename.rfind("segment_", 0) == 0 &&
            filename.size() > 4 &&
            filename.substr(filename.size() - 4) == ".wal")
        {
          names.push_back(filename);
        }
      }
      return names;
    }

    bool LoadFresh(const std::string &dir,
                   std::size_t wal_segment_bytes,
                   RaftHardState *hard_state,
                   std::vector<LogEntry> *log,
                   RaftStorageRecoveryReport *report,
                   RaftStorageError *error)
    {
      auto storage = CreateFileRaftStorage(dir, wal_segment_bytes);
      *report = RaftStorageRecoveryReport{};
      error->Reset();
      return storage->Load(hard_state, log, report, error);
    }

    TEST(RaftWalHardStateTest, AppendReadRangeAndReloadRoundTrip)
    {
      const std::string dir = MakeUniqueDataDir("roundtrip");
      auto storage = CreateFileRaftStorage(dir);

      RaftStorageError error;
      EXPECT_TRUE(storage->SaveHardState(RaftHardState{2, 1, 0}, &error))
          << FormatRaftStorageError(error);

      std::vector<LogEntry> entries;
      entries.push_back(MakeEntry(1, 2, {})); // 0 字节合法
      std::string binary("a\0b\xff", 4);
      entries.push_back(MakeEntry(2, 2, Bytes(binary)));
      entries.push_back(MakeEntry(3, 2, Bytes("opaque-payload")));
      EXPECT_TRUE(storage->Append(entries, &error)) << FormatRaftStorageError(error);
      EXPECT_TRUE(storage->SyncThrough(3, &error)) << FormatRaftStorageError(error);

      std::vector<LogEntry> range;
      EXPECT_TRUE(storage->ReadRange(1, 0, &range, &error))
          << FormatRaftStorageError(error);
      ASSERT_EQ(range.size(), 3U);
      EXPECT_EQ(range[0].index, 1U);
      EXPECT_TRUE(range[0].payload.empty());
      EXPECT_EQ(range[1].payload, Bytes(binary));
      EXPECT_EQ(range[2].payload, Bytes("opaque-payload"));

      range.clear();
      EXPECT_TRUE(storage->ReadRange(2, 0, &range, &error))
          << FormatRaftStorageError(error);
      ASSERT_EQ(range.size(), 2U);
      EXPECT_EQ(range[0].index, 2U);

      range.clear();
      EXPECT_TRUE(storage->ReadRange(2, 4, &range, &error))
          << FormatRaftStorageError(error);
      ASSERT_EQ(range.size(), 1U);
      EXPECT_EQ(range[0].index, 2U);

      RaftHardState hard_state;
      std::vector<LogEntry> loaded;
      RaftStorageRecoveryReport report;
      ASSERT_TRUE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                            &report, &error))
          << FormatRaftStorageError(error);
      EXPECT_TRUE(report.hard_state_loaded);
      EXPECT_FALSE(report.torn_tail_truncated);
      EXPECT_FALSE(report.index_rebuilt);
      EXPECT_EQ(hard_state.current_term, 2U);
      EXPECT_EQ(hard_state.voted_for, 1);
      EXPECT_EQ(hard_state.commit_index, 0U);
      ASSERT_EQ(loaded.size(), 3U);
      EXPECT_EQ(loaded[1].payload, Bytes(binary));
      EXPECT_EQ(report.first_log_index, 1U);
      EXPECT_EQ(report.last_log_index, 3U);

      CleanupDataDir(dir);
    }

    TEST(RaftWalHardStateTest, WalSegmentRolloverByBytes)
    {
      const std::string dir = MakeUniqueDataDir("rollover");
      // 16B 段头 + 40B 帧头 + 32B payload = 88B/帧；128B 阈值下每段只容纳 1 帧。
      auto storage = CreateFileRaftStorage(dir, 128);

      RaftStorageError error;
      EXPECT_TRUE(storage->SaveHardState(RaftHardState{1, -1, 0}, &error))
          << FormatRaftStorageError(error);
      std::vector<LogEntry> entries;
      for (std::uint64_t index = 1; index <= 3; ++index)
      {
        entries.push_back(MakeEntry(index, 1, Bytes(std::string(32, 'x'))));
      }
      EXPECT_TRUE(storage->Append(entries, &error)) << FormatRaftStorageError(error);
      EXPECT_TRUE(storage->SyncThrough(3, &error)) << FormatRaftStorageError(error);
      EXPECT_EQ(SegmentFiles(dir).size(), 3U);

      RaftHardState hard_state;
      std::vector<LogEntry> loaded;
      RaftStorageRecoveryReport report;
      ASSERT_TRUE(LoadFresh(dir, 128, &hard_state, &loaded, &report, &error))
          << FormatRaftStorageError(error);
      EXPECT_FALSE(report.index_rebuilt);
      ASSERT_EQ(loaded.size(), 3U);

      auto reopened = CreateFileRaftStorage(dir, 128);
      ASSERT_TRUE(reopened->Load(&hard_state, &loaded, &report, &error))
          << FormatRaftStorageError(error);
      loaded.clear();
      ASSERT_TRUE(reopened->Load(&hard_state, &loaded, &report, &error))
          << FormatRaftStorageError(error);
      EXPECT_TRUE(reopened->Append({MakeEntry(4, 1, Bytes("fourth"))}, &error))
          << FormatRaftStorageError(error);
      EXPECT_TRUE(reopened->SyncThrough(4, &error)) << FormatRaftStorageError(error);
      ASSERT_TRUE(LoadFresh(dir, 128, &hard_state, &loaded, &report, &error))
          << FormatRaftStorageError(error);
      ASSERT_EQ(loaded.size(), 4U);
      EXPECT_EQ(loaded.back().index, 4U);

      CleanupDataDir(dir);
    }

    TEST(RaftWalHardStateTest, TornTailIsTruncatedOnRecovery)
    {
      const std::string dir = MakeUniqueDataDir("torn");
      auto storage = CreateFileRaftStorage(dir);
      RaftStorageError error;
      ASSERT_TRUE(storage->SaveHardState(RaftHardState{1, -1, 0}, &error));
      ASSERT_TRUE(storage->Append({MakeEntry(1, 1, Bytes("first")),
                                   MakeEntry(2, 1, Bytes("second"))},
                                  &error));
      ASSERT_TRUE(storage->SyncThrough(2, &error));
      storage.reset();

      const auto segments = SegmentFiles(dir);
      ASSERT_EQ(segments.size(), 1U);
      const std::filesystem::path segment_path =
          std::filesystem::path(dir) / "log" / segments.front();
      const auto good_size = std::filesystem::file_size(segment_path);
      {
        std::ofstream out(segment_path, std::ios::binary | std::ios::app);
        ASSERT_TRUE(out.is_open());
        const char garbage[7] = {'t', 'o', 'r', 'n', '!', '\x7f', '\x01'};
        out.write(garbage, sizeof(garbage));
        out.flush();
        ASSERT_TRUE(out.good());
      }
      ASSERT_EQ(std::filesystem::file_size(segment_path), good_size + 7U);

      RaftHardState hard_state;
      std::vector<LogEntry> loaded;
      RaftStorageRecoveryReport report;
      ASSERT_TRUE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                            &report, &error))
          << FormatRaftStorageError(error);
      EXPECT_TRUE(report.torn_tail_truncated);
      EXPECT_EQ(report.truncated_to_index, 2U);
      ASSERT_EQ(loaded.size(), 2U);
      EXPECT_EQ(std::filesystem::file_size(segment_path), good_size);
      EXPECT_FALSE(report.diagnostics.empty());

      ASSERT_TRUE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                            &report, &error))
          << FormatRaftStorageError(error);
      EXPECT_FALSE(report.torn_tail_truncated);
      ASSERT_EQ(loaded.size(), 2U);

      CleanupDataDir(dir);
    }

    TEST(RaftWalHardStateTest, CorruptedFrameFailsWithCorruptedFrameKind)
    {
      const std::string dir = MakeUniqueDataDir("crc");
      auto storage = CreateFileRaftStorage(dir);
      RaftStorageError error;
      ASSERT_TRUE(storage->SaveHardState(RaftHardState{1, -1, 0}, &error));
      ASSERT_TRUE(storage->Append({MakeEntry(1, 1, Bytes("first")),
                                   MakeEntry(2, 1, Bytes("second"))},
                                  &error));
      ASSERT_TRUE(storage->SyncThrough(2, &error));
      storage.reset();

      const auto segments = SegmentFiles(dir);
      ASSERT_EQ(segments.size(), 1U);
      const std::filesystem::path segment_path =
          std::filesystem::path(dir) / "log" / segments.front();
      {
        std::fstream io(segment_path, std::ios::binary | std::ios::in | std::ios::out);
        ASSERT_TRUE(io.is_open());
        io.seekg(-1, std::ios::end);
        char byte = 0;
        io.read(&byte, 1);
        byte ^= 0xFF;
        io.clear();
        io.seekp(-1, std::ios::end);
        io.write(&byte, 1);
        io.flush();
        ASSERT_TRUE(io.good());
      }

      RaftHardState hard_state;
      std::vector<LogEntry> loaded;
      RaftStorageRecoveryReport report;
      EXPECT_FALSE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                             &report, &error));
      EXPECT_EQ(error.kind, RaftStorageErrorKind::kCorruptedFrame)
          << FormatRaftStorageError(error);
      EXPECT_NE(error.message.find("CRC"), std::string::npos) << error.message;

      CleanupDataDir(dir);
    }

    TEST(RaftWalHardStateTest, HardStateSavedAtomicallyAndCorruptionRejected)
    {
      const std::string dir = MakeUniqueDataDir("hardstate");
      RaftStorageError error;
      {
        auto storage = CreateFileRaftStorage(dir);
        ASSERT_TRUE(storage->SaveHardState(RaftHardState{7, 3, 0}, &error))
            << FormatRaftStorageError(error);
      }

      RaftHardState hard_state;
      std::vector<LogEntry> loaded;
      RaftStorageRecoveryReport report;
      ASSERT_TRUE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                            &report, &error))
          << FormatRaftStorageError(error);
      EXPECT_TRUE(report.hard_state_loaded);
      EXPECT_EQ(hard_state.current_term, 7U);
      EXPECT_EQ(hard_state.voted_for, 3);
      EXPECT_EQ(hard_state.commit_index, 0U);
      EXPECT_TRUE(loaded.empty());

      const std::filesystem::path hs_path =
          std::filesystem::path(dir) / "hard_state.bin";
      {
        std::fstream io(hs_path, std::ios::binary | std::ios::in | std::ios::out);
        ASSERT_TRUE(io.is_open());
        io.seekp(8, std::ios::beg);
        const char corrupted = '\x7f';
        io.write(&corrupted, 1);
        io.flush();
        ASSERT_TRUE(io.good());
      }
      EXPECT_FALSE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                             &report, &error));
      EXPECT_EQ(error.kind, RaftStorageErrorKind::kHardStateInconsistent)
          << FormatRaftStorageError(error);

      CleanupDataDir(dir);
    }

    TEST(RaftWalHardStateTest, HardStateCommitBeyondWalRejected)
    {
      const std::string dir = MakeUniqueDataDir("hscommit");
      RaftStorageError error;
      {
        auto storage = CreateFileRaftStorage(dir);
        ASSERT_TRUE(storage->SaveHardState(RaftHardState{1, -1, 0}, &error));
        ASSERT_TRUE(storage->Append({MakeEntry(1, 1, Bytes("only"))}, &error));
        ASSERT_TRUE(storage->SyncThrough(1, &error));
        ASSERT_TRUE(storage->SaveHardState(RaftHardState{1, -1, 5}, &error));
      }
      RaftHardState hard_state;
      std::vector<LogEntry> loaded;
      RaftStorageRecoveryReport report;
      EXPECT_FALSE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                             &report, &error));
      EXPECT_EQ(error.kind, RaftStorageErrorKind::kHardStateInconsistent)
          << FormatRaftStorageError(error);
      CleanupDataDir(dir);
    }

    TEST(RaftWalHardStateTest, CorruptedOrMissingIndexRebuildsFromScan)
    {
      const std::string dir = MakeUniqueDataDir("index");
      RaftStorageError error;
      {
        auto storage = CreateFileRaftStorage(dir);
        ASSERT_TRUE(storage->SaveHardState(RaftHardState{1, -1, 0}, &error));
        ASSERT_TRUE(storage->Append({MakeEntry(1, 1, Bytes("one")),
                                     MakeEntry(2, 1, Bytes("two"))},
                                    &error));
        ASSERT_TRUE(storage->SyncThrough(2, &error));
      }

      const std::filesystem::path index_path =
          std::filesystem::path(dir) / "log" / "wal.index";
      {
        std::ofstream out(index_path, std::ios::binary | std::ios::trunc);
        ASSERT_TRUE(out.is_open());
        out << "broken-index";
      }

      RaftHardState hard_state;
      std::vector<LogEntry> loaded;
      RaftStorageRecoveryReport report;
      ASSERT_TRUE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                            &report, &error))
          << FormatRaftStorageError(error);
      EXPECT_TRUE(report.index_rebuilt);
      ASSERT_EQ(loaded.size(), 2U);
      ASSERT_FALSE(report.diagnostics.empty());
      EXPECT_NE(report.diagnostics.front().find("rebuilt"), std::string::npos)
          << report.diagnostics.front();

      ASSERT_TRUE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                            &report, &error))
          << FormatRaftStorageError(error);
      EXPECT_FALSE(report.index_rebuilt);
      ASSERT_EQ(loaded.size(), 2U);

      std::filesystem::remove(index_path);
      ASSERT_TRUE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                            &report, &error))
          << FormatRaftStorageError(error);
      EXPECT_TRUE(report.index_rebuilt);
      ASSERT_EQ(loaded.size(), 2U);

      CleanupDataDir(dir);
    }

    TEST(RaftWalHardStateTest, MissingMiddleSegmentFailsExplicitly)
    {
      const std::string dir = MakeUniqueDataDir("missingseg");
      RaftStorageError error;
      {
        auto storage = CreateFileRaftStorage(dir, 128);
        ASSERT_TRUE(storage->SaveHardState(RaftHardState{1, -1, 0}, &error));
        std::vector<LogEntry> entries;
        for (std::uint64_t index = 1; index <= 3; ++index)
        {
          entries.push_back(MakeEntry(index, 1, Bytes(std::string(32, 'y'))));
        }
        ASSERT_TRUE(storage->Append(entries, &error));
        ASSERT_TRUE(storage->SyncThrough(3, &error));
      }
      const auto segments = SegmentFiles(dir);
      ASSERT_EQ(segments.size(), 3U);
      std::filesystem::remove(std::filesystem::path(dir) / "log" / segments[1]);

      RaftHardState hard_state;
      std::vector<LogEntry> loaded;
      RaftStorageRecoveryReport report;
      EXPECT_FALSE(LoadFresh(dir, 128, &hard_state, &loaded, &report, &error));
      EXPECT_EQ(error.kind, RaftStorageErrorKind::kMissingSegment)
          << FormatRaftStorageError(error);

      CleanupDataDir(dir);
    }

    TEST(RaftWalHardStateTest, TruncateSuffixRewritesTailAndAllowsReappend)
    {
      const std::string dir = MakeUniqueDataDir("truncate");
      RaftStorageError error;
      {
        auto storage = CreateFileRaftStorage(dir);
        ASSERT_TRUE(storage->SaveHardState(RaftHardState{1, -1, 0}, &error));
        std::vector<LogEntry> entries;
        for (std::uint64_t index = 1; index <= 5; ++index)
        {
          entries.push_back(MakeEntry(index, 1, Bytes("v1-" + std::to_string(index))));
        }
        ASSERT_TRUE(storage->Append(entries, &error));
        ASSERT_TRUE(storage->SyncThrough(5, &error));
        ASSERT_TRUE(storage->TruncateSuffix(3, &error))
            << FormatRaftStorageError(error);
        ASSERT_TRUE(storage->Append({MakeEntry(3, 2, Bytes("v2-3")),
                                     MakeEntry(4, 2, Bytes("v2-4"))},
                                    &error))
            << FormatRaftStorageError(error);
        ASSERT_TRUE(storage->SyncThrough(4, &error));
      }

      RaftHardState hard_state;
      std::vector<LogEntry> loaded;
      RaftStorageRecoveryReport report;
      ASSERT_TRUE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                            &report, &error))
          << FormatRaftStorageError(error);
      ASSERT_EQ(loaded.size(), 4U);
      EXPECT_EQ(loaded[1].payload, Bytes("v1-2"));
      EXPECT_EQ(loaded[2].term, 2U);
      EXPECT_EQ(loaded[2].payload, Bytes("v2-3"));
      EXPECT_EQ(loaded[3].payload, Bytes("v2-4"));

      auto storage = CreateFileRaftStorage(dir);
      ASSERT_TRUE(storage->Load(&hard_state, &loaded, &report, &error));
      loaded.clear();
      EXPECT_TRUE(storage->ReadRange(5, 0, &loaded, &error))
          << FormatRaftStorageError(error);
      EXPECT_TRUE(loaded.empty());
      loaded.clear();
      EXPECT_TRUE(storage->ReadRange(1, 0, &loaded, &error))
          << FormatRaftStorageError(error);
      ASSERT_EQ(loaded.size(), 4U);

      CleanupDataDir(dir);
    }

    TEST(RaftWalHardStateTest, CompactPrefixRefusesUnsafeAndCompactsSafely)
    {
      const std::string dir = MakeUniqueDataDir("compact");
      RaftStorageError error;
      auto storage = CreateFileRaftStorage(dir);
      ASSERT_TRUE(storage->SaveHardState(RaftHardState{1, -1, 0}, &error));
      std::vector<LogEntry> entries;
      for (std::uint64_t index = 1; index <= 5; ++index)
      {
        entries.push_back(MakeEntry(index, 1, Bytes(std::string(16, 'z'))));
      }
      ASSERT_TRUE(storage->Append(entries, &error));
      ASSERT_TRUE(storage->SyncThrough(5, &error));

      // 没有持久化快照边界时拒绝压缩。
      EXPECT_FALSE(storage->CompactPrefix(2, &error));
      EXPECT_EQ(error.kind, RaftStorageErrorKind::kCompactUnsafe)
          << FormatRaftStorageError(error);
      EXPECT_FALSE(storage->CompactPrefix(0, &error));
      EXPECT_EQ(error.kind, RaftStorageErrorKind::kCompactUnsafe);

      // 快照边界小于请求压缩点时拒绝。
      storage->SetSnapshotSafeIndex(3);
      EXPECT_EQ(storage->SnapshotSafeIndex(), 3U);
      EXPECT_FALSE(storage->CompactPrefix(4, &error));
      EXPECT_EQ(error.kind, RaftStorageErrorKind::kCompactUnsafe)
          << FormatRaftStorageError(error);

      // 满足安全条件：只保留 > 3 的日志（同一段内触发边界段重写）。
      ASSERT_TRUE(storage->CompactPrefix(3, &error))
          << FormatRaftStorageError(error);
      RaftHardState hard_state;
      std::vector<LogEntry> loaded;
      RaftStorageRecoveryReport report;
      ASSERT_TRUE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                            &report, &error))
          << FormatRaftStorageError(error);
      EXPECT_FALSE(report.index_rebuilt);
      ASSERT_EQ(loaded.size(), 2U);
      EXPECT_EQ(loaded.front().index, 4U);
      EXPECT_EQ(loaded.back().index, 5U);

      // 压缩后低于前缀边界的读取被拒绝，范围内读取正常。
      EXPECT_FALSE(storage->ReadRange(1, 0, &loaded, &error));
      EXPECT_EQ(error.kind, RaftStorageErrorKind::kInvalidArgument);
      loaded.clear();
      ASSERT_TRUE(storage->ReadRange(4, 0, &loaded, &error))
          << FormatRaftStorageError(error);
      ASSERT_EQ(loaded.size(), 2U);

      // 压缩后继续追加，恢复后仍连续。
      ASSERT_TRUE(storage->Append({MakeEntry(6, 2, Bytes("six"))}, &error))
          << FormatRaftStorageError(error);
      ASSERT_TRUE(storage->SyncThrough(6, &error));
      ASSERT_TRUE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                            &report, &error))
          << FormatRaftStorageError(error);
      ASSERT_EQ(loaded.size(), 3U);
      EXPECT_EQ(loaded.back().index, 6U);

      // 全部日志被快照覆盖后 WAL 清空，之后仍可重新追加。
      storage->SetSnapshotSafeIndex(6);
      ASSERT_TRUE(storage->CompactPrefix(6, &error))
          << FormatRaftStorageError(error);
      ASSERT_TRUE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                            &report, &error))
          << FormatRaftStorageError(error);
      EXPECT_TRUE(loaded.empty());

      auto appended = CreateFileRaftStorage(dir);
      ASSERT_TRUE(appended->Load(&hard_state, &loaded, &report, &error))
          << FormatRaftStorageError(error);
      ASSERT_TRUE(appended->Append({MakeEntry(7, 2, Bytes("seven"))}, &error))
          << FormatRaftStorageError(error);
      ASSERT_TRUE(appended->SyncThrough(7, &error));
      ASSERT_TRUE(LoadFresh(dir, 4U * 1024U * 1024U, &hard_state, &loaded,
                            &report, &error))
          << FormatRaftStorageError(error);
      ASSERT_EQ(loaded.size(), 1U);
      EXPECT_EQ(loaded.front().index, 7U);

      CleanupDataDir(dir);
    }

  } // namespace
} // namespace raftdemo
