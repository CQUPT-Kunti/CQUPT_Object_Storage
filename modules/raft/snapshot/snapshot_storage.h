#pragma once

#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace raftdemo {

struct SnapshotMeta {
  // Path of the state-machine snapshot data file. In the new directory layout
  // this points to snapshot_<index>/data.bin.
  std::string snapshot_path;

  // Path of the snapshot meta file. In the new directory layout this points
  // to snapshot_<index>/__raft_snapshot_meta.
  std::string meta_path;

  // Snapshot directory path, for example snapshot_00000000000000000120.
  // Older flat-file snapshots leave this empty.
  std::string snapshot_dir;

  std::uint64_t last_included_index{0};
  std::uint64_t last_included_term{0};
  std::uint64_t created_unix_ms{0};

  // Checksum of snapshot_path. A zero value is allowed only for legacy flat
  // snapshots that did not record checksums.
  std::uint32_t data_checksum{0};
};

struct SnapshotValidationIssue {
  std::string path;
  std::string reason;
};

struct SnapshotListResult {
  std::vector<SnapshotMeta> snapshots;
  std::vector<SnapshotValidationIssue> validation_issues;
};

// 可选格式校验器：由业务侧注册，参数为（数据文件路径、元数据声明的 index/term、错误输出）。
using SnapshotFormatValidator =
    std::function<bool(const std::string& data_path,
                       std::uint64_t last_included_index,
                       std::uint64_t last_included_term,
                       std::string* error)>;

class ISnapshotStorage {
 public:
  virtual ~ISnapshotStorage() = default;

  // Persist a completed state-machine snapshot file. The implementation
  // publishes snapshot_<last_included_index>/data.bin and
  // __raft_snapshot_meta under the configured snapshot directory.
  virtual bool SaveSnapshotFile(const std::string& input_snapshot_file,
                                std::uint64_t last_included_index,
                                std::uint64_t last_included_term,
                                SnapshotMeta* out_meta,
                                std::string* error) = 0;

  // List valid snapshots, newest/highest-index first. Corrupted snapshots are ignored.
  virtual bool ListSnapshots(std::vector<SnapshotMeta>* out,
                             std::string* error) = 0;

  // List valid snapshots and report why snapshot-like entries were not trusted.
  virtual bool ListSnapshotsWithDiagnostics(SnapshotListResult* out,
                                            std::string* error) = 0;

  virtual bool LoadLatestValidSnapshot(SnapshotMeta* out_meta,
                                       bool* has_snapshot,
                                       std::string* error) = 0;

  virtual bool PruneSnapshots(std::size_t max_keep,
                              std::string* error) = 0;

  virtual const std::string& SnapshotDir() const = 0;

  // 注册业务快照格式校验器；Core 本身不识别任何具体业务格式。
  virtual void SetFormatValidator(SnapshotFormatValidator validator) = 0;
};

class FileSnapshotStorage final : public ISnapshotStorage {
 public:
  FileSnapshotStorage(std::string snapshot_dir, std::string file_prefix);

  bool SaveSnapshotFile(const std::string& input_snapshot_file,
                        std::uint64_t last_included_index,
                        std::uint64_t last_included_term,
                        SnapshotMeta* out_meta,
                        std::string* error) override;

  bool ListSnapshots(std::vector<SnapshotMeta>* out,
                     std::string* error) override;

  bool ListSnapshotsWithDiagnostics(SnapshotListResult* out,
                                    std::string* error) override;

  bool LoadLatestValidSnapshot(SnapshotMeta* out_meta,
                               bool* has_snapshot,
                               std::string* error) override;

  bool PruneSnapshots(std::size_t max_keep,
                      std::string* error) override;

  const std::string& SnapshotDir() const override;

  void SetFormatValidator(SnapshotFormatValidator validator) override;

 private:
  bool WriteMeta(const std::filesystem::path& meta_path,
                 std::uint64_t last_included_index,
                 std::uint64_t last_included_term,
                 std::uint64_t created_unix_ms,
                 const std::string& data_file_name,
                 std::uint32_t checksum,
                 std::string* error);

  bool ReadDirectorySnapshot(const std::filesystem::path& snapshot_dir,
                             SnapshotMeta* out_meta,
                             std::string* error);

  bool ReadLegacyFlatSnapshot(const std::filesystem::path& meta_path,
                              SnapshotMeta* out_meta,
                              std::string* error);

  bool ValidateFormatIfConfigured(const std::filesystem::path& data_path,
                                  std::uint64_t expected_index,
                                  std::uint64_t expected_term,
                                  std::string* error) const;

  std::string snapshot_dir_;
  std::string file_prefix_;
  SnapshotFormatValidator format_validator_;
};

std::unique_ptr<ISnapshotStorage> CreateFileSnapshotStorage(std::string snapshot_dir,
                                                            std::string file_prefix);

}  // namespace raftdemo
