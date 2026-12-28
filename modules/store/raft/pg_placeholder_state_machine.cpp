#include "store/raft/pg_placeholder_state_machine.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>

namespace storedemo
{
    namespace
    {
        constexpr std::array<char, 5> kSnapshotMagic{'P', 'G', 'P', 'H', '1'};
        constexpr std::size_t kU64Bytes = sizeof(std::uint64_t);
        constexpr std::size_t kIndexOffset = kSnapshotMagic.size();
        constexpr std::size_t kTermOffset = kIndexOffset + kU64Bytes;
        constexpr std::size_t kCountOffset = kTermOffset + kU64Bytes;
        constexpr std::size_t kSnapshotBytes = kCountOffset + kU64Bytes;

        void WriteU64(std::array<std::uint8_t, kSnapshotBytes> *buffer,
                      const std::size_t offset,
                      const std::uint64_t value)
        {
            for (std::size_t i = 0; i < kU64Bytes; ++i)
            {
                (*buffer)[offset + i] =
                    static_cast<std::uint8_t>((value >> (8U * i)) & 0xffU);
            }
        }

        std::uint64_t ReadU64(const std::array<std::uint8_t, kSnapshotBytes> &buffer,
                              const std::size_t offset)
        {
            std::uint64_t value = 0;
            for (std::size_t i = 0; i < kU64Bytes; ++i)
            {
                value |= static_cast<std::uint64_t>(buffer[offset + i]) << (8U * i);
            }
            return value;
        }
    } // namespace

    raftdemo::ApplyResult PgPlaceholderStateMachine::Apply(
        const std::uint64_t index,
        const std::uint64_t term,
        const std::span<const std::uint8_t> payload)
    {
        static_cast<void>(payload);
        std::lock_guard<std::mutex> lock(mutex_);
        last_applied_index_ = index;
        last_applied_term_ = term;
        ++apply_count_;
        return {true, "ok"};
    }

    void PgPlaceholderStateMachine::OnInternalEntryApplied(
        const std::uint64_t index,
        const std::uint64_t term)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        last_applied_index_ = index;
        last_applied_term_ = term;
    }

    raftdemo::SnapshotResult PgPlaceholderStateMachine::SaveSnapshot(
        const std::string &file_path) const
    {
        if (file_path.empty())
        {
            return {raftdemo::SnapshotStatus::kInvalidArgument,
                    "snapshot file path is empty"};
        }

        std::uint64_t index = 0;
        std::uint64_t term = 0;
        std::uint64_t count = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            index = last_applied_index_;
            term = last_applied_term_;
            count = apply_count_;
        }

        std::error_code ec;
        const std::filesystem::path path(file_path);
        if (!path.parent_path().empty())
        {
            std::filesystem::create_directories(path.parent_path(), ec);
        }

        std::ofstream out(file_path, std::ios::binary | std::ios::trunc);
        if (!out.is_open())
        {
            return {raftdemo::SnapshotStatus::kIoError,
                    "failed to open placeholder snapshot file"};
        }

        std::array<std::uint8_t, kSnapshotBytes> buffer{};
        for (std::size_t i = 0; i < kSnapshotMagic.size(); ++i)
        {
            buffer[i] = static_cast<std::uint8_t>(kSnapshotMagic[i]);
        }
        WriteU64(&buffer, kIndexOffset, index);
        WriteU64(&buffer, kTermOffset, term);
        WriteU64(&buffer, kCountOffset, count);
        out.write(reinterpret_cast<const char *>(buffer.data()),
                  static_cast<std::streamsize>(buffer.size()));
        out.flush();
        if (!out)
        {
            return {raftdemo::SnapshotStatus::kIoError,
                    "failed to write placeholder snapshot file"};
        }
        return {raftdemo::SnapshotStatus::kOk, "ok"};
    }

    raftdemo::SnapshotResult PgPlaceholderStateMachine::LoadSnapshot(
        const std::string &file_path)
    {
        if (file_path.empty())
        {
            return {raftdemo::SnapshotStatus::kInvalidArgument,
                    "snapshot file path is empty"};
        }

        std::error_code ec;
        if (!std::filesystem::exists(file_path, ec))
        {
            return {raftdemo::SnapshotStatus::kNotFound,
                    "placeholder snapshot file not found"};
        }

        std::ifstream in(file_path, std::ios::binary);
        if (!in.is_open())
        {
            return {raftdemo::SnapshotStatus::kIoError,
                    "failed to open placeholder snapshot file"};
        }

        std::array<std::uint8_t, kSnapshotBytes> buffer{};
        in.read(reinterpret_cast<char *>(buffer.data()),
                static_cast<std::streamsize>(buffer.size()));
        if (in.gcount() != static_cast<std::streamsize>(buffer.size()))
        {
            return {raftdemo::SnapshotStatus::kCorruptedData,
                    "truncated placeholder snapshot"};
        }
        for (std::size_t i = 0; i < kSnapshotMagic.size(); ++i)
        {
            if (buffer[i] != static_cast<std::uint8_t>(kSnapshotMagic[i]))
            {
                return {raftdemo::SnapshotStatus::kCorruptedData,
                        "invalid placeholder snapshot magic"};
            }
        }

        const std::uint64_t index = ReadU64(buffer, kIndexOffset);
        const std::uint64_t term = ReadU64(buffer, kTermOffset);
        const std::uint64_t count = ReadU64(buffer, kCountOffset);
        {
            std::lock_guard<std::mutex> lock(mutex_);
            last_applied_index_ = index;
            last_applied_term_ = term;
            apply_count_ = count;
        }
        return {raftdemo::SnapshotStatus::kOk, "ok"};
    }

    std::optional<raftdemo::AppliedBoundary>
    PgPlaceholderStateMachine::GetAppliedBoundary() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return raftdemo::AppliedBoundary{last_applied_index_, last_applied_term_};
    }

    std::uint64_t PgPlaceholderStateMachine::ApplyCount() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return apply_count_;
    }
} // namespace storedemo
