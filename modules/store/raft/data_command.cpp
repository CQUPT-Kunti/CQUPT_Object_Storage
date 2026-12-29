#include "store/raft/data_command.h"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

namespace storedemo
{
    namespace
    {
        constexpr char kDataCommandMagic[4] = {'D', 'C', 'M', 'D'};
        constexpr std::size_t kFixedHeaderBytes = 61U;

        void AppendU8(std::string *out, const std::uint8_t value)
        {
            out->push_back(static_cast<char>(value));
        }

        void AppendU16(std::string *out, const std::uint16_t value)
        {
            out->push_back(static_cast<char>(value & 0xffU));
            out->push_back(static_cast<char>((value >> 8U) & 0xffU));
        }

        void AppendU32(std::string *out, const std::uint32_t value)
        {
            for (std::size_t i = 0; i < 4U; ++i)
            {
                out->push_back(static_cast<char>((value >> (8U * i)) & 0xffU));
            }
        }

        void AppendU64(std::string *out, const std::uint64_t value)
        {
            for (std::size_t i = 0; i < 8U; ++i)
            {
                out->push_back(static_cast<char>((value >> (8U * i)) & 0xffU));
            }
        }

        void AppendBytes(std::string *out, const std::string_view bytes)
        {
            out->append(bytes.data(), bytes.size());
        }

        class ByteReader
        {
        public:
            explicit ByteReader(const std::span<const std::uint8_t> bytes)
                : bytes_(bytes)
            {
            }

            [[nodiscard]] std::size_t position() const { return position_; }
            [[nodiscard]] std::size_t remaining() const
            {
                return bytes_.size() - position_;
            }

            bool ReadU8(std::uint8_t *value)
            {
                if (remaining() < 1U)
                {
                    return false;
                }
                *value = bytes_[position_++];
                return true;
            }

            bool ReadU16(std::uint16_t *value)
            {
                if (remaining() < 2U)
                {
                    return false;
                }
                std::uint16_t result = 0;
                for (std::size_t i = 0; i < 2U; ++i)
                {
                    result |= static_cast<std::uint16_t>(bytes_[position_++]) << (8U * i);
                }
                *value = result;
                return true;
            }

            bool ReadU32(std::uint32_t *value)
            {
                if (remaining() < 4U)
                {
                    return false;
                }
                std::uint32_t result = 0;
                for (std::size_t i = 0; i < 4U; ++i)
                {
                    result |= static_cast<std::uint32_t>(bytes_[position_++]) << (8U * i);
                }
                *value = result;
                return true;
            }

            bool ReadU64(std::uint64_t *value)
            {
                if (remaining() < 8U)
                {
                    return false;
                }
                std::uint64_t result = 0;
                for (std::size_t i = 0; i < 8U; ++i)
                {
                    result |= static_cast<std::uint64_t>(bytes_[position_++]) << (8U * i);
                }
                *value = result;
                return true;
            }

            bool ReadBytes(const std::size_t length, std::string *out)
            {
                if (remaining() < length)
                {
                    return false;
                }
                out->assign(reinterpret_cast<const char *>(bytes_.data() + position_),
                            length);
                position_ += length;
                return true;
            }

        private:
            std::span<const std::uint8_t> bytes_;
            std::size_t position_{0};
        };

        bool ValidLengthPrefixed(const std::string &value,
                                 const std::size_t max_bytes)
        {
            return !value.empty() && value.size() <= max_bytes;
        }

        DataCommandDecodeStatus ValidateIdentity(const ChunkIdentity &identity)
        {
            if (identity.chunk_id.empty() || identity.object_id.empty())
            {
                return DataCommandDecodeStatus::kInvalidField;
            }
            if (ValidateChunkId(identity.chunk_id) != StorageNodeStatusCode::kOk)
            {
                return DataCommandDecodeStatus::kInvalidField;
            }
            if (ValidateChunkObjectId(identity.object_id) !=
                StorageNodeStatusCode::kOk)
            {
                return DataCommandDecodeStatus::kInvalidField;
            }
            ChunkIdentity parsed;
            if (ParseChunkId(identity.chunk_id, &parsed) !=
                StorageNodeStatusCode::kOk)
            {
                return DataCommandDecodeStatus::kInvalidField;
            }
            if (parsed.object_id != identity.object_id ||
                parsed.version != identity.version ||
                parsed.chunk_index != identity.chunk_index)
            {
                return DataCommandDecodeStatus::kInvalidField;
            }
            return DataCommandDecodeStatus::kOk;
        }

        DataCommandDecodeStatus ValidateChecksumCommandSide(
            const ChunkChecksum &checksum,
            const bool require_sha256)
        {
            if (checksum.algorithm != ChunkChecksumAlgorithm::kSha256)
            {
                if (require_sha256 || checksum.algorithm != ChunkChecksumAlgorithm::kUnknown)
                {
                    return DataCommandDecodeStatus::kInvalidField;
                }
            }
            if (!ValidLengthPrefixed(checksum.value,
                                    kDataCommandMaxChecksumValueBytes))
            {
                return DataCommandDecodeStatus::kInvalidField;
            }
            return DataCommandDecodeStatus::kOk;
        }
    } // namespace

    DataCommandDecodeStatus EncodeDataCommand(const DataCommand &command,
                                              const std::size_t max_chunk_bytes,
                                              std::string *out)
    {
        if (out == nullptr)
        {
            return DataCommandDecodeStatus::kInvalidField;
        }
        if (command.encoding_version != kDataCommandEncodingVersion)
        {
            return DataCommandDecodeStatus::kUnsupportedVersion;
        }
        if (command.type != DataCommandType::kWriteChunk)
        {
            return DataCommandDecodeStatus::kUnsupportedType;
        }
        if (!ValidLengthPrefixed(command.request_id,
                                 kDataCommandMaxRequestIdBytes))
        {
            return DataCommandDecodeStatus::kInvalidField;
        }
        const auto identity_status = ValidateIdentity(command.identity);
        if (identity_status != DataCommandDecodeStatus::kOk)
        {
            return identity_status;
        }
        if (command.expected_size == 0)
        {
            return DataCommandDecodeStatus::kInvalidField;
        }
        if (command.expected_size > max_chunk_bytes)
        {
            return DataCommandDecodeStatus::kTooLarge;
        }
        const auto checksum_status = ValidateChecksumCommandSide(
            command.expected_checksum, true);
        if (checksum_status != DataCommandDecodeStatus::kOk)
        {
            return checksum_status;
        }
        if (command.payload.empty())
        {
            return DataCommandDecodeStatus::kInvalidField;
        }
        if (command.payload.size() > max_chunk_bytes)
        {
            return DataCommandDecodeStatus::kTooLarge;
        }

        const std::size_t header_bytes =
            kFixedHeaderBytes + command.request_id.size() +
            command.identity.chunk_id.size() + command.identity.object_id.size() +
            command.expected_checksum.value.size();
        if (header_bytes > kDataCommandMaxHeaderBytes)
        {
            return DataCommandDecodeStatus::kTooLarge;
        }
        if (header_bytes + command.payload.size() >
            max_chunk_bytes + kDataCommandMaxHeaderBytes)
        {
            return DataCommandDecodeStatus::kTooLarge;
        }

        std::string encoded;
        encoded.reserve(header_bytes + command.payload.size());
        encoded.append(kDataCommandMagic, sizeof(kDataCommandMagic));
        AppendU8(&encoded, command.encoding_version);
        AppendU8(&encoded, static_cast<std::uint8_t>(command.type));
        AppendU16(&encoded, 0);
        AppendU16(&encoded, static_cast<std::uint16_t>(command.request_id.size()));
        AppendBytes(&encoded, command.request_id);
        AppendU16(&encoded,
                  static_cast<std::uint16_t>(command.identity.chunk_id.size()));
        AppendBytes(&encoded, command.identity.chunk_id);
        AppendU16(&encoded,
                  static_cast<std::uint16_t>(command.identity.object_id.size()));
        AppendBytes(&encoded, command.identity.object_id);
        AppendU64(&encoded, command.identity.version);
        AppendU32(&encoded, command.identity.chunk_index);
        AppendU64(&encoded, command.identity.offset);
        AppendU64(&encoded, command.expected_size);
        AppendU8(&encoded,
                 static_cast<std::uint8_t>(command.expected_checksum.algorithm));
        AppendU16(&encoded,
                  static_cast<std::uint16_t>(
                      command.expected_checksum.value.size()));
        AppendBytes(&encoded, command.expected_checksum.value);
        AppendU64(&encoded, command.expected_checksum.size_bytes);
        AppendU64(&encoded, static_cast<std::uint64_t>(command.payload.size()));
        AppendBytes(&encoded, command.payload);

        *out = std::move(encoded);
        return DataCommandDecodeStatus::kOk;
    }

    DataCommandDecodeStatus DecodeDataCommand(
        const std::span<const std::uint8_t> bytes,
        const std::size_t max_chunk_bytes,
        DataCommand *out)
    {
        if (out == nullptr)
        {
            return DataCommandDecodeStatus::kInvalidField;
        }
        if (bytes.size() < sizeof(kDataCommandMagic))
        {
            return DataCommandDecodeStatus::kTruncated;
        }
        if (std::memcmp(bytes.data(), kDataCommandMagic, sizeof(kDataCommandMagic)) != 0)
        {
            return DataCommandDecodeStatus::kBadMagic;
        }
        if (bytes.size() > max_chunk_bytes + kDataCommandMaxHeaderBytes)
        {
            return DataCommandDecodeStatus::kTooLarge;
        }
        if (bytes.size() < kFixedHeaderBytes)
        {
            return DataCommandDecodeStatus::kTruncated;
        }

        ByteReader reader(bytes.subspan(sizeof(kDataCommandMagic)));
        DataCommand command;

        std::uint8_t version = 0;
        std::uint8_t type = 0;
        std::uint16_t reserved = 0;
        std::uint16_t request_id_length = 0;
        if (!reader.ReadU8(&version) || !reader.ReadU8(&type) ||
            !reader.ReadU16(&reserved) || !reader.ReadU16(&request_id_length))
        {
            return DataCommandDecodeStatus::kTruncated;
        }
        if (version != kDataCommandEncodingVersion)
        {
            return DataCommandDecodeStatus::kUnsupportedVersion;
        }
        if (type != static_cast<std::uint8_t>(DataCommandType::kWriteChunk))
        {
            return DataCommandDecodeStatus::kUnsupportedType;
        }
        if (reserved != 0)
        {
            return DataCommandDecodeStatus::kInvalidField;
        }
        if (request_id_length == 0 ||
            request_id_length > kDataCommandMaxRequestIdBytes)
        {
            return DataCommandDecodeStatus::kInvalidField;
        }
        if (!reader.ReadBytes(request_id_length, &command.request_id))
        {
            return DataCommandDecodeStatus::kTruncated;
        }

        std::uint16_t chunk_id_length = 0;
        if (!reader.ReadU16(&chunk_id_length))
        {
            return DataCommandDecodeStatus::kTruncated;
        }
        if (chunk_id_length == 0 || chunk_id_length > kMaxChunkIdLength)
        {
            return DataCommandDecodeStatus::kInvalidField;
        }
        if (!reader.ReadBytes(chunk_id_length, &command.identity.chunk_id))
        {
            return DataCommandDecodeStatus::kTruncated;
        }

        std::uint16_t object_id_length = 0;
        if (!reader.ReadU16(&object_id_length))
        {
            return DataCommandDecodeStatus::kTruncated;
        }
        if (object_id_length == 0 ||
            object_id_length > kMaxChunkObjectIdLength)
        {
            return DataCommandDecodeStatus::kInvalidField;
        }
        if (!reader.ReadBytes(object_id_length, &command.identity.object_id))
        {
            return DataCommandDecodeStatus::kTruncated;
        }

        std::uint8_t checksum_algorithm = 0;
        std::uint16_t checksum_length = 0;
        if (!reader.ReadU64(&command.identity.version) ||
            !reader.ReadU32(&command.identity.chunk_index) ||
            !reader.ReadU64(&command.identity.offset) ||
            !reader.ReadU64(&command.expected_size) ||
            !reader.ReadU8(&checksum_algorithm) ||
            !reader.ReadU16(&checksum_length))
        {
            return DataCommandDecodeStatus::kTruncated;
        }
        if (checksum_length == 0 ||
            checksum_length > kDataCommandMaxChecksumValueBytes)
        {
            return DataCommandDecodeStatus::kInvalidField;
        }
        command.expected_checksum.algorithm =
            static_cast<ChunkChecksumAlgorithm>(checksum_algorithm);
        if (!reader.ReadBytes(checksum_length,
                              &command.expected_checksum.value) ||
            !reader.ReadU64(&command.expected_checksum.size_bytes))
        {
            return DataCommandDecodeStatus::kTruncated;
        }

        std::uint64_t payload_length = 0;
        if (!reader.ReadU64(&payload_length))
        {
            return DataCommandDecodeStatus::kTruncated;
        }
        if (payload_length == 0)
        {
            return DataCommandDecodeStatus::kInvalidField;
        }
        if (payload_length > max_chunk_bytes)
        {
            return DataCommandDecodeStatus::kTooLarge;
        }
        const std::size_t header_bytes =
            sizeof(kDataCommandMagic) + reader.position();
        if (header_bytes > kDataCommandMaxHeaderBytes)
        {
            return DataCommandDecodeStatus::kTooLarge;
        }
        if (!reader.ReadBytes(static_cast<std::size_t>(payload_length),
                              &command.payload))
        {
            return DataCommandDecodeStatus::kTruncated;
        }
        if (reader.remaining() != 0)
        {
            return DataCommandDecodeStatus::kTrailingBytes;
        }
        if (command.expected_size == 0)
        {
            return DataCommandDecodeStatus::kInvalidField;
        }
        if (command.expected_size > max_chunk_bytes)
        {
            return DataCommandDecodeStatus::kTooLarge;
        }
        const auto identity_status = ValidateIdentity(command.identity);
        if (identity_status != DataCommandDecodeStatus::kOk)
        {
            return identity_status;
        }
        const auto checksum_status = ValidateChecksumCommandSide(
            command.expected_checksum, false);
        if (checksum_status != DataCommandDecodeStatus::kOk)
        {
            return checksum_status;
        }

        command.encoding_version = version;
        command.type = DataCommandType::kWriteChunk;
        *out = std::move(command);
        return DataCommandDecodeStatus::kOk;
    }

    std::string ToString(const DataCommandDecodeStatus status)
    {
        switch (status)
        {
        case DataCommandDecodeStatus::kOk:
            return "OK";
        case DataCommandDecodeStatus::kTruncated:
            return "truncated DataCommand";
        case DataCommandDecodeStatus::kBadMagic:
            return "bad DataCommand magic";
        case DataCommandDecodeStatus::kUnsupportedVersion:
            return "unsupported DataCommand version";
        case DataCommandDecodeStatus::kUnsupportedType:
            return "unsupported DataCommand type";
        case DataCommandDecodeStatus::kInvalidField:
            return "invalid DataCommand field";
        case DataCommandDecodeStatus::kTooLarge:
            return "DataCommand exceeds size limit";
        case DataCommandDecodeStatus::kTrailingBytes:
            return "DataCommand has trailing bytes";
        default:
            return "unknown DataCommand status";
        }
    }
} // namespace storedemo
