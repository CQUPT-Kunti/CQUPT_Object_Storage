#include "raft/group/group_id.h"

#include <charconv>
#include <limits>
#include <system_error>

namespace raftdemo
{
  namespace
  {
    template <typename T>
    bool ParseUnsignedDecimal(std::string_view text, T *out)
    {
      if (text.empty() || out == nullptr)
      {
        return false;
      }
      for (const char ch : text)
      {
        if (ch < '0' || ch > '9')
        {
          return false;
        }
      }
      T value{};
      const char *begin = text.data();
      const char *end = begin + text.size();
      const auto result = std::from_chars(begin, end, value);
      if (result.ec != std::errc() || result.ptr != end)
      {
        return false;
      }
      *out = value;
      return true;
    }

    bool StartsWith(std::string_view text, std::string_view prefix)
    {
      return text.size() >= prefix.size() && text.substr(0, prefix.size()) == prefix;
    }
  } // namespace

  std::size_t GroupIdHash::operator()(const GroupId &group_id) const noexcept
  {
    const std::uint64_t mixed_type =
        static_cast<std::uint64_t>(group_id.type) * 0x9E3779B97F4A7C15ULL;
    const std::uint64_t mixed_id = group_id.id * 0xBF58476D1CE4E5B9ULL;
    const std::uint64_t combined = mixed_type ^ (mixed_id + 0x9E3779B97F4A7C15ULL +
                                                 (mixed_type << 6U) + (mixed_type >> 2U));
    return static_cast<std::size_t>(combined);
  }

  bool IsValidGroupId(const GroupId &group_id)
  {
    return group_id.type != 0;
  }

  std::string GroupTypeName(GroupType type)
  {
    if (type == kGroupTypeMeta)
    {
      return "META";
    }
    if (type == kGroupTypeData)
    {
      return "DATA";
    }
    return "TYPE_" + std::to_string(type);
  }

  std::string GroupIdToString(const GroupId &group_id)
  {
    return GroupTypeName(group_id.type) + "/" + std::to_string(group_id.id);
  }

  std::optional<GroupId> TryParseGroupId(std::string_view text)
  {
    const std::size_t slash = text.find('/');
    if (slash == std::string_view::npos || slash == 0 || slash + 1 >= text.size() ||
        text.find('/', slash + 1) != std::string_view::npos)
    {
      return std::nullopt;
    }

    const std::string_view type_text = text.substr(0, slash);
    const std::string_view id_text = text.substr(slash + 1);

    GroupId group_id;
    if (type_text == "META")
    {
      group_id.type = kGroupTypeMeta;
    }
    else if (type_text == "DATA")
    {
      group_id.type = kGroupTypeData;
    }
    else if (StartsWith(type_text, "TYPE_"))
    {
      GroupType parsed_type = 0;
      if (!ParseUnsignedDecimal(type_text.substr(5), &parsed_type) || parsed_type == 0)
      {
        return std::nullopt;
      }
      group_id.type = parsed_type;
    }
    else
    {
      return std::nullopt;
    }

    std::uint64_t parsed_id = 0;
    if (!ParseUnsignedDecimal(id_text, &parsed_id))
    {
      return std::nullopt;
    }
    group_id.id = parsed_id;

    if (!IsValidGroupId(group_id))
    {
      return std::nullopt;
    }
    return group_id;
  }

  std::string GroupDirectoryName(const GroupId &group_id)
  {
    return GroupTypeName(group_id.type) + "_" + std::to_string(group_id.id);
  }

} // namespace raftdemo
