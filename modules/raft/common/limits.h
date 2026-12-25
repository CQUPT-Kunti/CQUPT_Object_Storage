#pragma once

#include <cstddef>
#include <limits>
#include <string>

namespace raftdemo
{
  // Raft 日志与复制大小限制的唯一配置来源。
  // Core 准入、Replicator 批量预算、gRPC 消息大小与外部配置解析都必须引用这里，
  // 不得在各模块内重复硬编码数值；未来每个 Group 通过各自 NodeConfig::limits 持有独立阈值。
  struct RaftLimits
  {
    // 单条日志 payload 硬上限（默认 4 MiB）。
    std::size_t max_entry_bytes{4U * 1024U * 1024U};

    // AppendEntries 单次复制请求可携带的日志总字节预算（与单条上限独立）。
    std::size_t max_append_entries_bytes{512U * 1024U};

    // AppendEntries 单次最多携带的日志条数（防止极小条目构造超大请求）。
    std::size_t max_append_entries_count{256U};

    // 每个 Peer 允许的在途复制窗口（条目数与 payload 字节数）。
    // 超出预算时不再构造/发送新的复制批次，由 Replicator 按 Peer 独立执行。
    std::size_t max_inflight_entries{512U};
    std::size_t max_inflight_bytes{8U * 1024U * 1024U};

    // WAL 段文件按字节 rollover 的阈值（默认 4 MiB），每个 Group 独立配置。
    std::size_t wal_segment_bytes{4U * 1024U * 1024U};
  };

  // 存储层读取损坏数据时单条 payload 的安全上限：仅用于识别损坏 header、避免超大分配，
  // 不是准入限制（准入限制始终来自 RaftLimits::max_entry_bytes）。
  inline constexpr std::size_t kRaftStorageEntrySizeSanityLimitBytes =
      64ULL * 1024ULL * 1024ULL;

  // gRPC 单条消息需要在内容之外预留的协议/其他字段开销。
  inline constexpr std::size_t kRaftGrpcMessageEnvelopeOverheadBytes =
      1ULL * 1024ULL * 1024ULL;

  inline int ResolveRaftGrpcMessageLimitBytes(const RaftLimits &limits)
  {
    const std::size_t content =
        limits.max_entry_bytes > limits.max_append_entries_bytes
            ? limits.max_entry_bytes
            : limits.max_append_entries_bytes;
    const std::size_t total = content + kRaftGrpcMessageEnvelopeOverheadBytes;
    const std::size_t max_int =
        static_cast<std::size_t>(std::numeric_limits<int>::max());
    return static_cast<int>(total > max_int ? max_int : total);
  }

  inline std::string ValidateRaftLimits(const RaftLimits &limits)
  {
    if (limits.max_entry_bytes == 0)
    {
      return "max_entry_bytes must be greater than 0";
    }
    if (limits.max_append_entries_bytes == 0)
    {
      return "max_append_entries_bytes must be greater than 0";
    }
    if (limits.max_append_entries_count == 0)
    {
      return "max_append_entries_count must be greater than 0";
    }
    if (limits.max_inflight_entries == 0)
    {
      return "max_inflight_entries must be greater than 0";
    }
    if (limits.max_inflight_bytes == 0)
    {
      return "max_inflight_bytes must be greater than 0";
    }
    if (limits.wal_segment_bytes == 0)
    {
      return "wal_segment_bytes must be greater than 0";
    }
    const std::size_t max_int =
        static_cast<std::size_t>(std::numeric_limits<int>::max());
    if (limits.max_entry_bytes > kRaftStorageEntrySizeSanityLimitBytes)
    {
      return "max_entry_bytes exceeds storage entry sanity limit";
    }
    if (limits.max_entry_bytes > max_int ||
        limits.max_append_entries_bytes > max_int)
    {
      return "raft size limit exceeds supported maximum";
    }
    return {};
  }

} // namespace raftdemo
