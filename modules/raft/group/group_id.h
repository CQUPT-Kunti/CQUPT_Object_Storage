#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>

namespace raftdemo
{

  // 组类型：业务无关的命名空间标签（META/0、DATA/N 等）。
  using GroupType = std::uint32_t;
  inline constexpr GroupType kGroupTypeMeta = 1U;
  inline constexpr GroupType kGroupTypeData = 2U;

  // 一个 Raft Group 的全局唯一标识：类型 + 实例编号。
  // 同进程不同 Group 的全部共识状态、存储与快照目录都以该标识隔离。
  struct GroupId
  {
    GroupType type{0};
    std::uint64_t id{0};

    friend bool operator==(const GroupId &lhs, const GroupId &rhs) = default;
  };

  struct GroupIdHash
  {
    std::size_t operator()(const GroupId &group_id) const noexcept;
  };

  // type == 0 保留为非法值。
  bool IsValidGroupId(const GroupId &group_id);

  // "META" / "DATA" / "TYPE_<n>"。
  std::string GroupTypeName(GroupType type);

  // 规范字符串："META/0"、"DATA/1"、"TYPE_3/42"。
  std::string GroupIdToString(const GroupId &group_id);

  // 解析规范字符串；非法格式或溢出返回 nullopt。
  std::optional<GroupId> TryParseGroupId(std::string_view text);

  // 存储/快照目录安全名（不含路径分隔符）："META_0"、"DATA_1"。
  std::string GroupDirectoryName(const GroupId &group_id);

} // namespace raftdemo
