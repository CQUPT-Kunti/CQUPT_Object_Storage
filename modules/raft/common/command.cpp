#include "raft/common/command.h"

namespace raftdemo
{
    bool Command::IsValid() const
    {
        return !payload.empty();
    }

    std::string Command::Serialize() const
    {
        return payload;
    }

    bool Command::Deserialize(const std::string &data, Command *out)
    {
        if (out == nullptr || data.empty())
        {
            return false;
        }

        out->payload = data;
        return out->IsValid();
    }

} // namespace raftdemo
