/*
 * Raft 提案的通用命令封装。
 * payload 为不透明二进制字节串（std::vector<std::uint8_t>），支持 0 字节与任意字节；
 * Raft Core 只校验大小上限，不解释其内容。
 */

#pragma once

#include <cstdint>
#include <vector>

namespace raftdemo
{
    struct Command
    {
        std::vector<std::uint8_t> payload;

        // 载荷内容本身没有格式限制（0 字节合法）；实际边界由 Core 按单条日志上限校验。
        bool IsValid() const;
        std::vector<std::uint8_t> Serialize() const;
        static bool Deserialize(const std::vector<std::uint8_t> &data, Command *out);
    };

} // namespace raftdemo
