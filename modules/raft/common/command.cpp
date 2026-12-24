#include "raft/common/command.h"

namespace raftdemo
{
    bool Command::IsValid() const
    {
        // 0 字节与任意二进制内容均为合法载荷；大小限制统一由 Core 的 RaftLimits 校验。
        return true;
    }

    std::vector<std::uint8_t> Command::Serialize() const
    {
        return payload;
    }

    bool Command::Deserialize(const std::vector<std::uint8_t> &data, Command *out)
    {
        if (out == nullptr)
        {
            return false;
        }

        out->payload = data;
        return out->IsValid();
    }

} // namespace raftdemo
