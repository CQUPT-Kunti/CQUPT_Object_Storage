/*
 * Raft 提案的通用命令封装。
 * payload 为不透明二进制字节串，Raft Core 不解释其内容。
 */

#pragma once

#include <string>

namespace raftdemo
{
    struct Command
    {
        std::string payload;

        bool IsValid() const;
        std::string Serialize() const;
        static bool Deserialize(const std::string &data, Command *out);
    };

} // namespace raftdemo
