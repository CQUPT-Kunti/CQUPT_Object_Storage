#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>

#include "store/common/store_types.h"

namespace storedemo
{
    enum class DataCommandType : std::uint8_t
    {
        kWriteChunk = 1,
    };

    inline constexpr std::uint8_t kDataCommandEncodingVersion = 1U;
    inline constexpr std::size_t kDataCommandMaxHeaderBytes = 4096U;
    inline constexpr std::size_t kDataCommandMaxRequestIdBytes = 128U;
    inline constexpr std::size_t kDataCommandMaxChecksumValueBytes = 128U;

    struct DataCommand
    {
        std::uint8_t encoding_version{kDataCommandEncodingVersion};
        DataCommandType type{DataCommandType::kWriteChunk};
        std::string request_id;
        ChunkIdentity identity;
        std::uint64_t expected_size{0};
        ChunkChecksum expected_checksum;
        std::string payload;
    };

    enum class DataCommandDecodeStatus : std::uint8_t
    {
        kOk = 0,
        kTruncated = 1,
        kBadMagic = 2,
        kUnsupportedVersion = 3,
        kUnsupportedType = 4,
        kInvalidField = 5,
        kTooLarge = 6,
        kTrailingBytes = 7,
    };

    DataCommandDecodeStatus EncodeDataCommand(const DataCommand &command,
                                              std::size_t max_chunk_bytes,
                                              std::string *out);
    DataCommandDecodeStatus DecodeDataCommand(std::span<const std::uint8_t> bytes,
                                              std::size_t max_chunk_bytes,
                                              DataCommand *out);
    std::string ToString(DataCommandDecodeStatus status);
} // namespace storedemo
