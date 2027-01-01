#include "store/raft/data_state_machine.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "store/raft/data_command.h"

namespace storedemo
{
    namespace
    {
        constexpr char kSnapshotMagic[5] = {'P', 'G', 'D', 'S', '1'};
        constexpr std::uint32_t kSnapshotVersion = 1U;
        constexpr std::size_t kTrailerBytes = sizeof(std::uint64_t);

        std::uint64_t Fnv1a64(const std::uint8_t *data, const std::size_t size)
        {
            std::uint64_t hash = 0xcbf29ce484222325ULL;
            for (std::size_t i = 0; i < size; ++i)
            {
                hash ^= static_cast<std::uint64_t>(data[i]);
                hash *= 0x100000001b3ULL;
            }
            return hash;
        }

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

        void AppendString(std::string *out, const std::string &value)
        {
            AppendU16(out, static_cast<std::uint16_t>(value.size()));
            out->append(value);
        }

        class SnapshotReader
        {
        public:
            SnapshotReader(const std::uint8_t *data, const std::size_t size)
                : data_(data), size_(size)
            {
            }

            [[nodiscard]] std::size_t position() const { return position_; }
            [[nodiscard]] std::size_t remaining() const
            {
                return size_ - position_;
            }

            bool ReadU8(std::uint8_t *value)
            {
                if (remaining() < 1U)
                {
                    return false;
                }
                *value = data_[position_++];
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
                    result |= static_cast<std::uint16_t>(
                                  data_[position_++])
                              << (8U * i);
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
                    result |= static_cast<std::uint32_t>(
                                  data_[position_++])
                              << (8U * i);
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
                    result |= static_cast<std::uint64_t>(
                                  data_[position_++])
                              << (8U * i);
                }
                *value = result;
                return true;
            }

            bool ReadString(std::string *value)
            {
                std::uint16_t length = 0;
                if (!ReadU16(&length) || remaining() < length)
                {
                    return false;
                }
                value->assign(reinterpret_cast<const char *>(data_ + position_),
                              length);
                position_ += length;
                return true;
            }

        private:
            const std::uint8_t *data_{nullptr};
            std::size_t size_{0};
            std::size_t position_{0};
        };

        bool ChecksumsEqual(const ChunkChecksum &lhs, const ChunkChecksum &rhs)
        {
            return lhs.algorithm == rhs.algorithm && lhs.value == rhs.value &&
                   lhs.size_bytes == rhs.size_bytes;
        }

        bool ValidateSnapshotIdentity(const ChunkIdentity &identity)
        {
            if (identity.chunk_id.empty() || identity.object_id.empty())
            {
                return false;
            }
            ChunkIdentity parsed;
            if (ParseChunkId(identity.chunk_id, &parsed) !=
                StorageNodeStatusCode::kOk)
            {
                return false;
            }
            return parsed.object_id == identity.object_id &&
                   parsed.version == identity.version &&
                   parsed.chunk_index == identity.chunk_index;
        }
    } // namespace

    DataStateMachine::DataStateMachine(const std::uint32_t pg_id,
                                       std::shared_ptr<ChunkStore> chunk_store,
                                       const std::size_t max_chunk_bytes)
        : pg_id_(pg_id),
          chunk_store_(std::move(chunk_store)),
          max_chunk_bytes_(max_chunk_bytes)
    {
        if (chunk_store_ == nullptr)
        {
            throw std::invalid_argument("DataStateMachine requires a non-null ChunkStore");
        }
        if (max_chunk_bytes_ == 0)
        {
            throw std::invalid_argument("DataStateMachine requires max_chunk_bytes > 0");
        }
    }

    raftdemo::ApplyResult DataStateMachine::Apply(
        const std::uint64_t index,
        const std::uint64_t term,
        const std::span<const std::uint8_t> payload)
    {
        DataCommand command;
        const auto decode_status =
            DecodeDataCommand(payload, max_chunk_bytes_, &command);
        if (decode_status != DataCommandDecodeStatus::kOk)
        {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                ++apply_failure_count_;
            }
            return {false, ToString(decode_status)};
        }

        WriteChunkRequest request;
        request.request_id = command.request_id;
        request.identity = command.identity;
        request.expected_size = command.expected_size;
        request.expected_checksum = command.expected_checksum;
        request.payload = command.payload;

        const auto response = chunk_store_->WriteChunk(request);
        if (response.status != StorageNodeStatusCode::kOk || !response.durable)
        {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                ++apply_failure_count_;
            }
            std::string detail = response.error_detail;
            if (detail.empty())
            {
                detail = std::string("ChunkStore write failed: ") +
                         ToString(response.status);
            }
            return {false, std::move(detail)};
        }

        DataChunkCheckpoint checkpoint;
        checkpoint.identity = command.identity;
        checkpoint.size = response.metadata.size != 0
                              ? response.metadata.size
                              : static_cast<std::uint64_t>(command.payload.size());
        checkpoint.checksum = response.metadata.checksum.IsSet()
                                  ? response.metadata.checksum
                                  : command.expected_checksum;
        checkpoint.applied_index = index;
        checkpoint.applied_term = term;

        {
            std::lock_guard<std::mutex> lock(mutex_);
            chunks_[command.identity.chunk_id] = std::move(checkpoint);
            last_applied_index_ = index;
            last_applied_term_ = term;
        }
        return {true, "ok"};
    }

    void DataStateMachine::OnInternalEntryApplied(const std::uint64_t index,
                                                  const std::uint64_t term)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        last_applied_index_ = index;
        last_applied_term_ = term;
    }

    raftdemo::SnapshotStatus DataStateMachine::VerifyCheckpointAgainstStore(
        const DataChunkCheckpoint &checkpoint) const
    {
        StatChunkRequest request;
        request.request_id = "snapshot-check";
        request.chunk_id = checkpoint.identity.chunk_id;
        request.verify_checksum = true;

        const auto response = chunk_store_->StatChunk(request);
        if (response.status != StorageNodeStatusCode::kOk)
        {
            return raftdemo::SnapshotStatus::kCorruptedData;
        }
        if (response.metadata.size != checkpoint.size ||
            !ChecksumsEqual(response.metadata.checksum, checkpoint.checksum) ||
            !IsReadableChunkState(response.metadata.state))
        {
            return raftdemo::SnapshotStatus::kCorruptedData;
        }
        return raftdemo::SnapshotStatus::kOk;
    }

    raftdemo::SnapshotResult DataStateMachine::SaveSnapshot(
        const std::string &file_path) const
    {
        if (file_path.empty())
        {
            return {raftdemo::SnapshotStatus::kInvalidArgument,
                    "snapshot file path must not be empty"};
        }

        std::vector<DataChunkCheckpoint> records;
        std::uint64_t applied_index = 0;
        std::uint64_t applied_term = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            applied_index = last_applied_index_;
            applied_term = last_applied_term_;
            if (applied_index > 0 && chunks_.empty())
            {
                return {raftdemo::SnapshotStatus::kCorruptedData,
                        "snapshot has applied boundary without chunk checkpoints"};
            }
            records.reserve(chunks_.size());
            for (const auto &entry : chunks_)
            {
                if (entry.second.applied_index > applied_index)
                {
                    return {raftdemo::SnapshotStatus::kCorruptedData,
                            "chunk checkpoint applied_index exceeds boundary"};
                }
                records.push_back(entry.second);
            }
        }
        std::sort(records.begin(),
                  records.end(),
                  [](const DataChunkCheckpoint &lhs,
                     const DataChunkCheckpoint &rhs)
                  {
                      return lhs.identity.chunk_id < rhs.identity.chunk_id;
                  });
        for (const auto &record : records)
        {
            const auto verify_status = VerifyCheckpointAgainstStore(record);
            if (verify_status != raftdemo::SnapshotStatus::kOk)
            {
                return {verify_status,
                        "chunk checkpoint missing or mismatched in ChunkStore"};
            }
        }

        std::string encoded;
        encoded.append(kSnapshotMagic, sizeof(kSnapshotMagic));
        AppendU32(&encoded, kSnapshotVersion);
        AppendU64(&encoded, applied_index);
        AppendU64(&encoded, applied_term);
        AppendU64(&encoded, static_cast<std::uint64_t>(records.size()));
        for (const auto &record : records)
        {
            AppendString(&encoded, record.identity.chunk_id);
            AppendString(&encoded, record.identity.object_id);
            AppendU64(&encoded, record.identity.version);
            AppendU32(&encoded, record.identity.chunk_index);
            AppendU64(&encoded, record.identity.offset);
            AppendU64(&encoded, record.size);
            AppendU8(&encoded,
                     static_cast<std::uint8_t>(record.checksum.algorithm));
            AppendString(&encoded, record.checksum.value);
            AppendU64(&encoded, record.checksum.size_bytes);
            AppendU64(&encoded, record.applied_index);
            AppendU64(&encoded, record.applied_term);
        }
        const auto trailer = Fnv1a64(
            reinterpret_cast<const std::uint8_t *>(encoded.data()),
            encoded.size());
        AppendU64(&encoded, trailer);

        const std::filesystem::path target(file_path);
        const std::filesystem::path temp_path = file_path + ".tmp";
        {
            std::ofstream output(temp_path,
                                 std::ios::binary | std::ios::trunc);
            if (!output.is_open())
            {
                return {raftdemo::SnapshotStatus::kIoError,
                        "failed to open snapshot temp file: " + temp_path.string()};
            }
            output.write(encoded.data(),
                         static_cast<std::streamsize>(encoded.size()));
            output.flush();
            if (!output.good())
            {
                output.close();
                std::error_code ec;
                std::filesystem::remove(temp_path, ec);
                return {raftdemo::SnapshotStatus::kIoError,
                        "failed to write snapshot temp file: " + temp_path.string()};
            }
            output.close();
            if (!output.good())
            {
                std::error_code ec;
                std::filesystem::remove(temp_path, ec);
                return {raftdemo::SnapshotStatus::kIoError,
                        "failed to close snapshot temp file: " + temp_path.string()};
            }
        }

        std::error_code ec;
        std::filesystem::rename(temp_path, target, ec);
        if (ec)
        {
            std::error_code remove_ec;
            std::filesystem::remove(temp_path, remove_ec);
            return {raftdemo::SnapshotStatus::kIoError,
                    "failed to rename snapshot temp file: " + ec.message()};
        }
        return {raftdemo::SnapshotStatus::kOk, "ok"};
    }

    raftdemo::SnapshotResult DataStateMachine::LoadSnapshot(
        const std::string &file_path)
    {
        if (file_path.empty())
        {
            return {raftdemo::SnapshotStatus::kInvalidArgument,
                    "snapshot file path must not be empty"};
        }
        std::error_code ec;
        if (!std::filesystem::exists(file_path, ec))
        {
            return {raftdemo::SnapshotStatus::kNotFound,
                    "snapshot file not found: " + file_path};
        }
        std::ifstream input(file_path, std::ios::binary);
        if (!input.is_open())
        {
            return {raftdemo::SnapshotStatus::kIoError,
                    "failed to open snapshot file: " + file_path};
        }
        const std::string raw((std::istreambuf_iterator<char>(input)),
                              std::istreambuf_iterator<char>());
        if (!input.good() && !input.eof())
        {
            return {raftdemo::SnapshotStatus::kIoError,
                    "failed to read snapshot file: " + file_path};
        }
        const auto *bytes = reinterpret_cast<const std::uint8_t *>(raw.data());
        if (raw.size() < sizeof(kSnapshotMagic) + sizeof(std::uint32_t))
        {
            return {raftdemo::SnapshotStatus::kCorruptedData,
                    "snapshot is truncated"};
        }
        if (std::memcmp(bytes, kSnapshotMagic, sizeof(kSnapshotMagic)) != 0)
        {
            return {raftdemo::SnapshotStatus::kCorruptedData,
                    "snapshot magic mismatch"};
        }
        std::uint32_t version = 0;
        for (std::size_t i = 0; i < 4U; ++i)
        {
            version |= static_cast<std::uint32_t>(
                           bytes[sizeof(kSnapshotMagic) + i])
                       << (8U * i);
        }
        if (version != kSnapshotVersion)
        {
            return {raftdemo::SnapshotStatus::kVersionMismatch,
                    "unsupported snapshot version"};
        }
        if (raw.size() < sizeof(kSnapshotMagic) + 4U + 3U * 8U + kTrailerBytes)
        {
            return {raftdemo::SnapshotStatus::kCorruptedData,
                    "snapshot is truncated"};
        }

        const auto expected_trailer =
            Fnv1a64(bytes, raw.size() - kTrailerBytes);
        SnapshotReader trailer_reader(bytes + raw.size() - kTrailerBytes,
                                      kTrailerBytes);
        std::uint64_t stored_trailer = 0;
        if (!trailer_reader.ReadU64(&stored_trailer) ||
            stored_trailer != expected_trailer)
        {
            return {raftdemo::SnapshotStatus::kCorruptedData,
                    "snapshot trailer mismatch"};
        }

        SnapshotReader reader(bytes + sizeof(kSnapshotMagic),
                              raw.size() - sizeof(kSnapshotMagic) - kTrailerBytes);
        if (!reader.ReadU32(&version) || version != kSnapshotVersion)
        {
            return {raftdemo::SnapshotStatus::kCorruptedData,
                    "snapshot header is invalid"};
        }
        std::uint64_t applied_index = 0;
        std::uint64_t applied_term = 0;
        std::uint64_t chunk_count = 0;
        if (!reader.ReadU64(&applied_index) || !reader.ReadU64(&applied_term) ||
            !reader.ReadU64(&chunk_count))
        {
            return {raftdemo::SnapshotStatus::kCorruptedData,
                    "snapshot header is truncated"};
        }
        if (chunk_count > reader.remaining())
        {
            return {raftdemo::SnapshotStatus::kCorruptedData,
                    "snapshot chunk count exceeds payload size"};
        }

        std::unordered_map<std::string, DataChunkCheckpoint> chunks;
        for (std::uint64_t i = 0; i < chunk_count; ++i)
        {
            DataChunkCheckpoint checkpoint;
            std::uint8_t checksum_algorithm = 0;
            if (!reader.ReadString(&checkpoint.identity.chunk_id) ||
                !reader.ReadString(&checkpoint.identity.object_id) ||
                !reader.ReadU64(&checkpoint.identity.version) ||
                !reader.ReadU32(&checkpoint.identity.chunk_index) ||
                !reader.ReadU64(&checkpoint.identity.offset) ||
                !reader.ReadU64(&checkpoint.size) ||
                !reader.ReadU8(&checksum_algorithm) ||
                !reader.ReadString(&checkpoint.checksum.value) ||
                !reader.ReadU64(&checkpoint.checksum.size_bytes) ||
                !reader.ReadU64(&checkpoint.applied_index) ||
                !reader.ReadU64(&checkpoint.applied_term))
            {
                return {raftdemo::SnapshotStatus::kCorruptedData,
                        "snapshot record is truncated"};
            }
            if (checksum_algorithm > 1U || checkpoint.checksum.value.empty() ||
                checkpoint.checksum.value.size() >
                    kDataCommandMaxChecksumValueBytes ||
                !ValidateSnapshotIdentity(checkpoint.identity) ||
                checkpoint.applied_index > applied_index)
            {
                return {raftdemo::SnapshotStatus::kCorruptedData,
                        "snapshot record field is invalid"};
            }
            checkpoint.checksum.algorithm =
                static_cast<ChunkChecksumAlgorithm>(checksum_algorithm);
            if (!chunks.emplace(checkpoint.identity.chunk_id,
                                std::move(checkpoint)).second)
            {
                return {raftdemo::SnapshotStatus::kCorruptedData,
                        "snapshot has duplicate chunk record"};
            }
        }
        if (reader.remaining() != 0)
        {
            return {raftdemo::SnapshotStatus::kCorruptedData,
                    "snapshot has trailing bytes"};
        }
        if (applied_index > 0 && chunks.empty())
        {
            return {raftdemo::SnapshotStatus::kCorruptedData,
                    "snapshot has applied boundary without chunk checkpoints"};
        }
        for (const auto &entry : chunks)
        {
            const auto verify_status = VerifyCheckpointAgainstStore(entry.second);
            if (verify_status != raftdemo::SnapshotStatus::kOk)
            {
                return {verify_status,
                        "snapshot chunk checkpoint missing or mismatched in ChunkStore"};
            }
        }

        {
            std::lock_guard<std::mutex> lock(mutex_);
            chunks_ = std::move(chunks);
            last_applied_index_ = applied_index;
            last_applied_term_ = applied_term;
        }
        return {raftdemo::SnapshotStatus::kOk, "ok"};
    }

    std::optional<raftdemo::AppliedBoundary>
    DataStateMachine::GetAppliedBoundary() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return raftdemo::AppliedBoundary{last_applied_index_, last_applied_term_};
    }

    std::optional<DataChunkCheckpoint> DataStateMachine::FindChunk(
        const std::string &chunk_id) const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto found = chunks_.find(chunk_id);
        if (found == chunks_.end())
        {
            return std::nullopt;
        }
        return found->second;
    }

    std::size_t DataStateMachine::ChunkCount() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return chunks_.size();
    }

    std::uint64_t DataStateMachine::ApplyFailureCount() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return apply_failure_count_;
    }

    std::uint32_t DataStateMachine::PgId() const
    {
        return pg_id_;
    }
} // namespace storedemo
