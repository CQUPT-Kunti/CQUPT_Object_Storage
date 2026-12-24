#pragma once

#include <cstdint>
#include <vector>

namespace raftdemo
{
  // 日志条目的显式类型：内部条目（NoOp / 成员变更 / 快照边界）不得进入业务 Apply 计数。
  enum class LogEntryType : std::uint32_t
  {
    kBusiness = 0,
    kNoOp = 1,
    kMembership = 2,
    kSnapshotMarker = 3,
  };

  // 当前二进制日志协议版本。
  inline constexpr std::uint32_t kLogEntryEncodingVersion = 1U;

  inline bool IsKnownLogEntryType(std::uint32_t value)
  {
    return value <= static_cast<std::uint32_t>(LogEntryType::kSnapshotMarker);
  }

  inline bool IsSupportedLogEntryEncoding(std::uint32_t version)
  {
    return version == kLogEntryEncodingVersion;
  }

  inline const char *LogEntryTypeName(LogEntryType type)
  {
    switch (type)
    {
    case LogEntryType::kBusiness:
      return "business";
    case LogEntryType::kNoOp:
      return "noop";
    case LogEntryType::kMembership:
      return "membership";
    case LogEntryType::kSnapshotMarker:
      return "snapshot_marker";
    }
    return "unknown";
  }

  // Raft 日志条目：payload 为不透明二进制字节，支持 0 字节、非法 UTF-8 与任意内容。
  struct LogEntry
  {
    std::uint64_t index{0};
    std::uint64_t term{0};
    LogEntryType entry_type{LogEntryType::kBusiness};
    std::uint32_t encoding_version{kLogEntryEncodingVersion};
    std::vector<std::uint8_t> payload;

    [[nodiscard]] bool IsInternal() const
    {
      return entry_type != LogEntryType::kBusiness;
    }
  };

} // namespace raftdemo
