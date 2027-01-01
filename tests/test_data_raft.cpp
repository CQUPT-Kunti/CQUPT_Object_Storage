#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "cluster/pg_layout.h"
#include "raft/common/config.h"
#include "raft/core/raft_node.h"
#include "raft/group/group_id.h"
#include "raft/metadata_app/metadata_command.h"
#include "raft/metadata_app/metadata_node.h"
#include "store/chunk/chunk_store.h"
#include "store/chunk/local_disk_chunk_store.h"
#include "store/node/storage_node_client.h"
#include "store/node/storage_node_service.h"
#include "store/raft/data_command.h"
#include "store/raft/data_group_write_gateway.h"
#include "store/raft/data_state_machine.h"
#include "store/raft/pg_group_host.h"
#include "store/transfer/metadata_transfer_client.h"
#include "store/transfer/pg_object_transfer.h"
#include "store/transfer/storage_transfer_client.h"
#include "view/pg_directory.h"
#include "view/pg_route_resolver.h"
#include "view/view_client.h"
#include "view/view_service_impl.h"

namespace
{
    using storedemo::ChunkIdentity;
    using storedemo::ChunkChecksum;
    using storedemo::ReadChunkRequest;
    using storedemo::ReadChunkResponse;
    using storedemo::ChunkState;
    using storedemo::DataCommand;
    using storedemo::DataCommandDecodeStatus;
    using storedemo::DataChunkCheckpoint;
    using storedemo::DataGroupWriteGateway;
    using storedemo::DataStateMachine;
    using storedemo::DataWriteOutcome;
    using storedemo::LocalDiskChunkStore;
    using storedemo::LocalDiskChunkStoreConfig;
    using storedemo::PgGroupHost;
    using storedemo::PgGroupHostOptions;
    using storedemo::StorageNodeClient;
    using storedemo::StorageNodeClientWriteChunkOptions;
    using storedemo::StorageNodeService;
    using storedemo::StorageNodeStatusCode;
    using storedemo::StatChunkRequest;
    using storedemo::StatChunkResponse;
    using storedemo::WriteChunkRequest;
    using storedemo::WriteChunkResponse;

    constexpr std::size_t kFourMiB = 4U * 1024U * 1024U;

    ChunkIdentity MakeIdentity(const std::string &object_id,
                               const std::uint64_t version = 1,
                               const std::uint32_t chunk_index = 0,
                               const std::uint64_t offset = 0)
    {
        ChunkIdentity identity;
        identity.object_id = object_id;
        identity.version = version;
        identity.chunk_index = chunk_index;
        identity.offset = offset;
        const auto status = storedemo::MakeChunkId(object_id,
                                                   version,
                                                   chunk_index,
                                                   &identity.chunk_id);
        EXPECT_EQ(status, StorageNodeStatusCode::kOk);
        return identity;
    }

    ChunkChecksum ChecksumOf(const std::string &payload)
    {
        ChunkChecksum checksum;
        const auto status = storedemo::ComputeChunkChecksum(payload, &checksum);
        EXPECT_EQ(status, StorageNodeStatusCode::kOk);
        return checksum;
    }

    DataCommand MakeCommand(const ChunkIdentity &identity,
                            const std::string &payload,
                            const std::string &request_id = "req-1")
    {
        DataCommand command;
        command.request_id = request_id;
        command.identity = identity;
        command.expected_size = static_cast<std::uint64_t>(payload.size());
        command.expected_checksum = ChecksumOf(payload);
        command.payload = payload;
        return command;
    }

    std::string EncodeOrFail(const DataCommand &command,
                             const std::size_t max_chunk_bytes = kFourMiB,
                             const DataCommandDecodeStatus expected =
                                 DataCommandDecodeStatus::kOk)
    {
        std::string encoded;
        const auto status =
            storedemo::EncodeDataCommand(command, max_chunk_bytes, &encoded);
        EXPECT_EQ(status, expected);
        return encoded;
    }

    std::vector<std::uint8_t> BytesOf(const std::string &text)
    {
        return std::vector<std::uint8_t>(text.begin(), text.end());
    }

    std::string PayloadOf(const std::vector<std::uint8_t> &bytes)
    {
        return std::string(bytes.begin(), bytes.end());
    }

    std::vector<std::string> &TempDirs()
    {
        static std::vector<std::string> dirs;
        return dirs;
    }

    void CleanupTempDirs()
    {
        for (const auto &dir : TempDirs())
        {
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    }

    std::string MakeTempDir(const std::string &name)
    {
        static const bool cleanup_registered = []()
        {
            TempDirs();
            std::atexit(CleanupTempDirs);
            return true;
        }();
        static_cast<void>(cleanup_registered);
        static std::atomic<std::uint64_t> sequence{0};
        const auto stamp =
            std::chrono::steady_clock::now().time_since_epoch().count();
        const auto dir =
            std::filesystem::temp_directory_path() /
            ("cqupt_data_raft_" + name + "_" + std::to_string(stamp) + "_" +
             std::to_string(sequence.fetch_add(1)));
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
        std::filesystem::create_directories(dir, ec);
        TempDirs().push_back(dir.string());
        return dir.string();
    }

    template <typename Predicate>
    bool WaitUntil(Predicate predicate, const std::chrono::milliseconds timeout)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline)
        {
            if (predicate())
            {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return predicate();
    }

    std::vector<int> ReserveLoopbackPorts(const std::size_t count)
    {
        std::vector<int> fds;
        std::vector<int> ports;
        for (std::size_t i = 0; i < count; ++i)
        {
            const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
            if (fd < 0)
            {
                break;
            }
            sockaddr_in address{};
            address.sin_family = AF_INET;
            address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            address.sin_port = 0;
            socklen_t length = sizeof(address);
            if (::bind(fd,
                       reinterpret_cast<sockaddr *>(&address),
                       sizeof(address)) != 0 ||
                ::getsockname(fd,
                              reinterpret_cast<sockaddr *>(&address),
                              &length) != 0)
            {
                ::close(fd);
                break;
            }
            fds.push_back(fd);
            ports.push_back(ntohs(address.sin_port));
        }
        for (const int fd : fds)
        {
            ::close(fd);
        }
        return ports;
    }

    std::shared_ptr<LocalDiskChunkStore> MakeChunkStore(
        const std::string &dir,
        const std::string &node_id)
    {
        auto store = std::make_shared<LocalDiskChunkStore>(
            LocalDiskChunkStoreConfig{.data_dir = dir, .node_id = node_id});
        const auto init = store->Initialize();
        EXPECT_TRUE(init.ok()) << init.error_detail;
        return store;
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

    std::string MakeRawSnapshotWithEmptyChunks(const std::uint64_t applied_index,
                                               const std::uint64_t applied_term)
    {
        std::string encoded = "PGDS1";
        AppendU32(&encoded, 1U);
        AppendU64(&encoded, applied_index);
        AppendU64(&encoded, applied_term);
        AppendU64(&encoded, 0U);
        std::uint64_t hash = 0xcbf29ce484222325ULL;
        for (const char ch : encoded)
        {
            hash ^= static_cast<std::uint8_t>(ch);
            hash *= 0x100000001b3ULL;
        }
        AppendU64(&encoded, hash);
        return encoded;
    }

    void WriteFile(const std::string &path, const std::string &content)
    {
        std::ofstream output(path, std::ios::binary | std::ios::trunc);
        ASSERT_TRUE(output.is_open());
        output.write(content.data(),
                     static_cast<std::streamsize>(content.size()));
        output.close();
        ASSERT_TRUE(output.good());
    }

    // ---------------- DataCommand tests ----------------

    TEST(DataCommandTest, EncodeDecodeRoundTripWithBinaryAndFullChunkPayload)
    {
        const auto identity = MakeIdentity("objRoundTrip", 7, 3, 4096);
        std::string binary_payload;
        binary_payload.push_back('\0');
        binary_payload.push_back(static_cast<char>(0xff));
        binary_payload.push_back(static_cast<char>(0xfe));
        binary_payload += "text\x00tail";
        const auto command = MakeCommand(identity, binary_payload, "req-bin");
        const auto encoded = EncodeOrFail(command);
        ASSERT_LE(encoded.size(),
                  kFourMiB + storedemo::kDataCommandMaxHeaderBytes);

        DataCommand decoded;
        ASSERT_EQ(storedemo::DecodeDataCommand(BytesOf(encoded),
                                               kFourMiB,
                                               &decoded),
                  DataCommandDecodeStatus::kOk);
        EXPECT_EQ(decoded.encoding_version, 1U);
        EXPECT_EQ(decoded.type, storedemo::DataCommandType::kWriteChunk);
        EXPECT_EQ(decoded.request_id, "req-bin");
        EXPECT_EQ(decoded.identity.chunk_id, identity.chunk_id);
        EXPECT_EQ(decoded.identity.object_id, identity.object_id);
        EXPECT_EQ(decoded.identity.version, identity.version);
        EXPECT_EQ(decoded.identity.chunk_index, identity.chunk_index);
        EXPECT_EQ(decoded.identity.offset, identity.offset);
        EXPECT_EQ(decoded.expected_size,
                  static_cast<std::uint64_t>(binary_payload.size()));
        EXPECT_EQ(decoded.expected_checksum.algorithm,
                  storedemo::ChunkChecksumAlgorithm::kSha256);
        EXPECT_EQ(decoded.expected_checksum.value,
                  command.expected_checksum.value);
        EXPECT_EQ(decoded.expected_checksum.size_bytes,
                  binary_payload.size());
        EXPECT_EQ(decoded.payload, binary_payload);

        // 4 MiB 满块（PG0 与 DataCommand 无关，只按 chunk_id 内容校验）。
        std::string full_payload(kFourMiB, '\0');
        for (std::size_t i = 0; i < full_payload.size(); i += 4096U)
        {
            full_payload[i] = static_cast<char>((i / 4096U) & 0xffU);
        }
        const auto full_identity = MakeIdentity("objFullChunk", 2, 0, 0);
        const auto full_command =
            MakeCommand(full_identity, full_payload, "req-full");
        const auto full_encoded = EncodeOrFail(full_command);
        EXPECT_LE(full_encoded.size(),
                  kFourMiB + storedemo::kDataCommandMaxHeaderBytes);
        DataCommand full_decoded;
        ASSERT_EQ(storedemo::DecodeDataCommand(BytesOf(full_encoded),
                                               kFourMiB,
                                               &full_decoded),
                  DataCommandDecodeStatus::kOk);
        EXPECT_EQ(full_decoded.payload.size(), kFourMiB);
        EXPECT_EQ(full_decoded.payload, full_payload);
        EXPECT_EQ(full_decoded.identity.chunk_id, full_identity.chunk_id);
    }

    TEST(DataCommandTest, EncodeRejectsInvalidFieldsWithoutTouchingOutput)
    {
        const auto identity = MakeIdentity("objEncodeBad", 1, 0, 0);
        const std::string payload = "0123456789abcdef";
        const auto base = MakeCommand(identity, payload, "req-ok");
        constexpr std::size_t kMax = 16;
        ASSERT_EQ(storedemo::EncodeDataCommand(base, kMax, nullptr),
                  DataCommandDecodeStatus::kInvalidField);

        auto expect_rejected = [&](const DataCommand &command,
                                   const DataCommandDecodeStatus expected,
                                   const std::size_t max_bytes = 16U)
        {
            std::string out = "untouched";
            EXPECT_EQ(storedemo::EncodeDataCommand(command, max_bytes, &out),
                      expected);
            EXPECT_EQ(out, "untouched");
        };

        auto command = base;
        command.encoding_version = 2;
        expect_rejected(command, DataCommandDecodeStatus::kUnsupportedVersion);

        command = base;
        command.type = static_cast<storedemo::DataCommandType>(9);
        expect_rejected(command, DataCommandDecodeStatus::kUnsupportedType);

        command = base;
        command.request_id.clear();
        expect_rejected(command, DataCommandDecodeStatus::kInvalidField);

        command = base;
        command.request_id.assign(storedemo::kDataCommandMaxRequestIdBytes + 1U,
                                  'r');
        expect_rejected(command, DataCommandDecodeStatus::kInvalidField);

        command = base;
        command.identity.chunk_id = "not-a-chunk-id";
        expect_rejected(command, DataCommandDecodeStatus::kInvalidField);

        command = base;
        command.identity.object_id = "otherObject";
        expect_rejected(command, DataCommandDecodeStatus::kInvalidField);

        command = base;
        command.identity.version += 1;
        expect_rejected(command, DataCommandDecodeStatus::kInvalidField);

        command = base;
        command.identity.chunk_index += 1;
        expect_rejected(command, DataCommandDecodeStatus::kInvalidField);

        command = base;
        command.expected_size = 0;
        expect_rejected(command, DataCommandDecodeStatus::kInvalidField);

        command = base;
        command.expected_size = kMax + 1U;
        expect_rejected(command, DataCommandDecodeStatus::kTooLarge);

        command = base;
        command.expected_checksum.algorithm =
            storedemo::ChunkChecksumAlgorithm::kUnknown;
        expect_rejected(command, DataCommandDecodeStatus::kInvalidField);

        command = base;
        command.expected_checksum.value.clear();
        expect_rejected(command, DataCommandDecodeStatus::kInvalidField);

        command = base;
        command.expected_checksum.value.assign(
            storedemo::kDataCommandMaxChecksumValueBytes + 1U, 'a');
        expect_rejected(command, DataCommandDecodeStatus::kInvalidField);

        command = base;
        command.payload.clear();
        expect_rejected(command, DataCommandDecodeStatus::kInvalidField);

        command = base;
        command.payload.assign(kMax + 1U, 'x');
        expect_rejected(command, DataCommandDecodeStatus::kTooLarge);
    }

    TEST(DataCommandTest, DecodeRejectsMalformedBuffers)
    {
        const auto identity = MakeIdentity("objDecodeBad", 1, 0, 0);
        const std::string payload = "payload-for-decode";
        const auto command = MakeCommand(identity, payload, "req-decode");
        const auto encoded = EncodeOrFail(command, kFourMiB);
        auto bytes = BytesOf(encoded);

        auto expect_decode = [&](const std::vector<std::uint8_t> &input,
                                 const DataCommandDecodeStatus expected,
                                 const std::size_t max_bytes = kFourMiB)
        {
            DataCommand out;
            EXPECT_EQ(storedemo::DecodeDataCommand(input, max_bytes, &out),
                      expected);
        };

        expect_decode({}, DataCommandDecodeStatus::kTruncated);
        expect_decode({bytes.begin(), bytes.begin() + 4},
                      DataCommandDecodeStatus::kTruncated);

        auto mutated = bytes;
        mutated[0] = 'X';
        expect_decode(mutated, DataCommandDecodeStatus::kBadMagic);

        mutated = bytes;
        mutated[4] = 2;
        expect_decode(mutated, DataCommandDecodeStatus::kUnsupportedVersion);

        mutated = bytes;
        mutated[5] = static_cast<std::uint8_t>(
            storedemo::DataCommandType::kWriteChunk) +
            3U;
        expect_decode(mutated, DataCommandDecodeStatus::kUnsupportedType);

        mutated = bytes;
        mutated[6] = 1;
        expect_decode(mutated, DataCommandDecodeStatus::kInvalidField);

        mutated = bytes;
        mutated.push_back(0);
        expect_decode(mutated, DataCommandDecodeStatus::kTrailingBytes);

        expect_decode(bytes, DataCommandDecodeStatus::kTooLarge, 4);

        std::vector<std::uint8_t> truncated(bytes.begin(), bytes.end() - 1);
        expect_decode(truncated, DataCommandDecodeStatus::kTruncated);

        // 修改 chunk_id 中的 object 字符，使其与独立 object_id 字段不一致。
        mutated = bytes;
        const std::size_t request_id_len =
            static_cast<std::size_t>(mutated[8]) |
            (static_cast<std::size_t>(mutated[9]) << 8U);
        const std::size_t chunk_id_offset = 10U + request_id_len + 2U;
        ASSERT_LT(chunk_id_offset, mutated.size());
        mutated[chunk_id_offset] =
            mutated[chunk_id_offset] == 'z' ? 'y' : 'z';
        expect_decode(mutated, DataCommandDecodeStatus::kInvalidField);

        // 改末尾 payload 字节不破坏命令结构（只是 payload 内容变化）。
        mutated = bytes;
        mutated.back() ^= 0xffU;
        DataCommand decoded;
        EXPECT_EQ(storedemo::DecodeDataCommand(mutated,
                                               kFourMiB,
                                               &decoded),
                  DataCommandDecodeStatus::kOk);
        EXPECT_EQ(decoded.payload.back(),
                  static_cast<char>(
                      static_cast<std::uint8_t>(payload.back()) ^ 0xffU));
    }

    // ---------------- DataStateMachine tests ----------------

    TEST(DataStateMachineTest, ApplyUpdatesCheckpointAndBoundaryOnlyOnSuccess)
    {
        const auto dir = MakeTempDir("dsm_apply");
        auto store = MakeChunkStore(dir + "/chunks", "store-dsm");
        EXPECT_THROW(DataStateMachine(0, nullptr, kFourMiB),
                     std::invalid_argument);
        EXPECT_THROW(DataStateMachine(0, store, 0), std::invalid_argument);

        DataStateMachine sm(0, store, 64U * 1024U);
        ASSERT_TRUE(sm.GetAppliedBoundary().has_value());
        EXPECT_EQ(sm.GetAppliedBoundary()->index, 0U);
        EXPECT_EQ(sm.GetAppliedBoundary()->term, 0U);
        EXPECT_EQ(sm.PgId(), 0U);

        const auto identity = MakeIdentity("objDsm", 1, 0, 0);
        const std::string payload = "state-machine-payload";
        const auto encoded = EncodeOrFail(
            MakeCommand(identity, payload, "req-dsm-1"), 64U * 1024U);
        const auto bytes = BytesOf(encoded);
        const auto applied =
            sm.Apply(1, 2, std::span<const std::uint8_t>(bytes));
        ASSERT_TRUE(applied.Ok) << applied.message;
        EXPECT_EQ(sm.ChunkCount(), 1U);
        EXPECT_EQ(sm.ApplyFailureCount(), 0U);
        auto boundary = sm.GetAppliedBoundary();
        ASSERT_TRUE(boundary.has_value());
        EXPECT_EQ(boundary->index, 1U);
        EXPECT_EQ(boundary->term, 2U);
        auto checkpoint = sm.FindChunk(identity.chunk_id);
        ASSERT_TRUE(checkpoint.has_value());
        EXPECT_EQ(checkpoint->size, payload.size());
        EXPECT_EQ(checkpoint->checksum.value, ChecksumOf(payload).value);
        EXPECT_EQ(checkpoint->applied_index, 1U);
        EXPECT_EQ(checkpoint->applied_term, 2U);

        StatChunkRequest stat_request;
        stat_request.request_id = "stat-dsm";
        stat_request.chunk_id = identity.chunk_id;
        stat_request.verify_checksum = true;
        const auto stat = store->StatChunk(stat_request);
        ASSERT_EQ(stat.status, StorageNodeStatusCode::kOk);
        EXPECT_EQ(stat.metadata.size, payload.size());
        EXPECT_EQ(stat.metadata.state, ChunkState::kLive);

        // 重复写相同内容：幂等成功，检查点推进到新日志位置。
        const auto applied_again =
            sm.Apply(3, 3, std::span<const std::uint8_t>(bytes));
        ASSERT_TRUE(applied_again.Ok) << applied_again.message;
        EXPECT_EQ(sm.ChunkCount(), 1U);
        EXPECT_EQ(sm.ApplyFailureCount(), 0U);
        boundary = sm.GetAppliedBoundary();
        EXPECT_EQ(boundary->index, 3U);
        EXPECT_EQ(boundary->term, 3U);
        checkpoint = sm.FindChunk(identity.chunk_id);
        ASSERT_TRUE(checkpoint.has_value());
        EXPECT_EQ(checkpoint->applied_index, 3U);
        EXPECT_EQ(checkpoint->applied_term, 3U);

        // 同 chunk_id 不同内容：冲突失败，不推进边界/检查点，只累计失败次数。
        const auto conflict_encoded = EncodeOrFail(
            MakeCommand(identity, "different-content", "req-dsm-conflict"),
            64U * 1024U);
        const auto conflict_bytes = BytesOf(conflict_encoded);
        const auto conflict =
            sm.Apply(4, 4, std::span<const std::uint8_t>(conflict_bytes));
        EXPECT_FALSE(conflict.Ok);
        EXPECT_EQ(sm.ApplyFailureCount(), 1U);
        boundary = sm.GetAppliedBoundary();
        EXPECT_EQ(boundary->index, 3U);
        EXPECT_EQ(boundary->term, 3U);
        checkpoint = sm.FindChunk(identity.chunk_id);
        ASSERT_TRUE(checkpoint.has_value());
        EXPECT_EQ(checkpoint->size, payload.size());
        EXPECT_EQ(checkpoint->applied_index, 3U);

        // 非法 DataCommand：失败，不触达 ChunkStore。
        const std::vector<std::uint8_t> garbage = {1, 2, 3, 4, 5, 6, 7};
        const auto invalid =
            sm.Apply(5, 4, std::span<const std::uint8_t>(garbage));
        EXPECT_FALSE(invalid.Ok);
        EXPECT_EQ(sm.ApplyFailureCount(), 2U);
        EXPECT_EQ(sm.GetAppliedBoundary()->index, 3U);

        // 校验和不匹配：Encode 合法，但 Apply 被 ChunkStore 拒绝。
        const auto bad_identity = MakeIdentity("objDsmBadSum", 1, 0, 0);
        auto bad_command =
            MakeCommand(bad_identity, "bad-checksum-payload", "req-dsm-badsum");
        bad_command.expected_checksum.value.assign(64U, '0');
        const auto bad_encoded =
            EncodeOrFail(bad_command, 64U * 1024U);
        const auto bad_bytes = BytesOf(bad_encoded);
        const auto bad_applied =
            sm.Apply(6, 4, std::span<const std::uint8_t>(bad_bytes));
        EXPECT_FALSE(bad_applied.Ok);
        EXPECT_EQ(sm.ApplyFailureCount(), 3U);
        EXPECT_EQ(sm.GetAppliedBoundary()->index, 3U);
        EXPECT_FALSE(sm.FindChunk(bad_identity.chunk_id).has_value());

        // 内部条目只推进边界。
        sm.OnInternalEntryApplied(8, 5);
        boundary = sm.GetAppliedBoundary();
        EXPECT_EQ(boundary->index, 8U);
        EXPECT_EQ(boundary->term, 5U);
        EXPECT_EQ(sm.ChunkCount(), 1U);
        EXPECT_EQ(sm.ApplyFailureCount(), 3U);
    }

    TEST(DataStateMachineTest, SnapshotRoundTripAndCorruptionGates)
    {
        const auto dir = MakeTempDir("dsm_snapshot");
        auto store = MakeChunkStore(dir + "/chunks", "store-snap");
        DataStateMachine sm(3, store, 64U * 1024U);
        const auto snapshot_path = dir + "/pgds1.snapshot";

        // 空状态且 applied_index==0 的快照可保存。
        auto save_result = sm.SaveSnapshot(snapshot_path);
        ASSERT_TRUE(save_result.Ok()) << save_result.message;
        EXPECT_EQ(sm.SaveSnapshot("").status, raftdemo::SnapshotStatus::kInvalidArgument);
        EXPECT_EQ(sm.LoadSnapshot("").status,
                  raftdemo::SnapshotStatus::kInvalidArgument);
        EXPECT_EQ(sm.LoadSnapshot(dir + "/missing.snapshot").status,
                  raftdemo::SnapshotStatus::kNotFound);

        const auto identity = MakeIdentity("objSnap", 1, 0, 0);
        const std::string payload = "snapshot-payload";
        const auto encoded = EncodeOrFail(
            MakeCommand(identity, payload, "req-snap"), 64U * 1024U);
        const auto bytes = BytesOf(encoded);
        ASSERT_TRUE(
            sm.Apply(2, 4, std::span<const std::uint8_t>(bytes)).Ok);
        sm.OnInternalEntryApplied(5, 6);

        save_result = sm.SaveSnapshot(snapshot_path);
        ASSERT_TRUE(save_result.Ok()) << save_result.message;

        DataStateMachine restored(3, store, 64U * 1024U);
        const auto load_result = restored.LoadSnapshot(snapshot_path);
        ASSERT_EQ(load_result.status, raftdemo::SnapshotStatus::kOk)
            << load_result.message;
        const auto boundary = restored.GetAppliedBoundary();
        ASSERT_TRUE(boundary.has_value());
        EXPECT_EQ(boundary->index, 5U);
        EXPECT_EQ(boundary->term, 6U);
        EXPECT_EQ(restored.ChunkCount(), 1U);
        const auto checkpoint = restored.FindChunk(identity.chunk_id);
        ASSERT_TRUE(checkpoint.has_value());
        EXPECT_EQ(checkpoint->size, payload.size());
        EXPECT_EQ(checkpoint->applied_index, 2U);
        EXPECT_EQ(checkpoint->applied_term, 4U);

        // trailer 损坏：加载失败且不修改内存。
        std::ifstream input(snapshot_path, std::ios::binary);
        std::string raw((std::istreambuf_iterator<char>(input)),
                        std::istreambuf_iterator<char>());
        ASSERT_FALSE(raw.empty());
        std::string corrupted = raw;
        corrupted.back() = static_cast<char>(
            static_cast<std::uint8_t>(corrupted.back()) ^ 0xffU);
        const auto corrupted_path = dir + "/corrupted.snapshot";
        WriteFile(corrupted_path, corrupted);
        DataStateMachine empty_sm(3, store, 64U * 1024U);
        EXPECT_EQ(empty_sm.LoadSnapshot(corrupted_path).status,
                  raftdemo::SnapshotStatus::kCorruptedData);
        EXPECT_EQ(empty_sm.ChunkCount(), 0U);
        EXPECT_EQ(empty_sm.GetAppliedBoundary()->index, 0U);

        // 未知版本（不需要合法 trailer，先判版本）。
        std::string bad_version = "PGDS1";
        AppendU32(&bad_version, 2U);
        AppendU64(&bad_version, 0U);
        AppendU64(&bad_version, 0U);
        AppendU64(&bad_version, 0U);
        AppendU64(&bad_version, 0U);
        const auto bad_version_path = dir + "/bad_version.snapshot";
        WriteFile(bad_version_path, bad_version);
        EXPECT_EQ(empty_sm.LoadSnapshot(bad_version_path).status,
                  raftdemo::SnapshotStatus::kVersionMismatch);

        // 占位状态机格式 PGPH1 必须失败。
        const auto old_path = dir + "/placeholder.snapshot";
        WriteFile(old_path, "PGPH1-old-placeholder-snapshot");
        EXPECT_EQ(empty_sm.LoadSnapshot(old_path).status,
                  raftdemo::SnapshotStatus::kCorruptedData);

        // 有边界但没有完整检查点（chunk_count=0, applied_index>0）必须失败，
        // 且保存侧同样拒绝（空检查点 + applied_index>0）。
        const auto empty_chunks_path = dir + "/empty_chunks.snapshot";
        WriteFile(empty_chunks_path, MakeRawSnapshotWithEmptyChunks(5, 2));
        EXPECT_EQ(empty_sm.LoadSnapshot(empty_chunks_path).status,
                  raftdemo::SnapshotStatus::kCorruptedData);

        // 本机 ChunkStore 缺块时快照加载失败。
        const auto other_dir = MakeTempDir("dsm_snapshot_other");
        auto other_store =
            MakeChunkStore(other_dir + "/chunks", "store-snap-other");
        DataStateMachine other_sm(3, other_store, 64U * 1024U);
        EXPECT_EQ(other_sm.LoadSnapshot(snapshot_path).status,
                  raftdemo::SnapshotStatus::kCorruptedData);
        EXPECT_EQ(other_sm.ChunkCount(), 0U);
        EXPECT_EQ(other_sm.GetAppliedBoundary()->index, 0U);

        // 空快照 + applied_index>0 的 Save 门禁：仅内部条目推进边界后保存必须失败。
        DataStateMachine gate_sm(4, store, 64U * 1024U);
        gate_sm.OnInternalEntryApplied(9, 3);
        EXPECT_EQ(gate_sm.SaveSnapshot(dir + "/gate.snapshot").status,
                  raftdemo::SnapshotStatus::kCorruptedData);

        // 已有内存状态时加载坏快照失败，不得改动内存边界与检查点。
        EXPECT_EQ(restored.LoadSnapshot(corrupted_path).status,
                  raftdemo::SnapshotStatus::kCorruptedData);
        EXPECT_EQ(restored.GetAppliedBoundary()->index, 5U);
        EXPECT_EQ(restored.ChunkCount(), 1U);

        // 保存前 ChunkStore 缺块必须失败且不写出快照文件。
        storedemo::DeleteChunkRequest delete_request;
        delete_request.request_id = "delete-before-snapshot";
        delete_request.chunk_id = identity.chunk_id;
        delete_request.reason = "test-missing-chunk";
        ASSERT_EQ(store->DeleteChunk(delete_request).status,
                  StorageNodeStatusCode::kOk);
        const auto missing_snapshot_path = dir + "/missing_chunk.snapshot";
        EXPECT_EQ(restored.SaveSnapshot(missing_snapshot_path).status,
                  raftdemo::SnapshotStatus::kCorruptedData);
        EXPECT_FALSE(std::filesystem::exists(missing_snapshot_path));
    }

    // ---------------- US1 cluster integration helpers ----------------

    constexpr const char *kClusterId = "cluster_data_raft";
    constexpr std::uint64_t kMapEpoch = 11;
    constexpr std::uint32_t kPgCount = 2;
    constexpr std::uint32_t kReplicaCount = 3;
    constexpr std::size_t kClusterMaxChunkBytes = 64U * 1024U;

    clusterdemo::PgLayout MakeClusterLayout(const std::vector<int> &ports,
                                            const std::uint32_t pg_count)
    {
        clusterdemo::PgLayout layout;
        layout.cluster_id = kClusterId;
        layout.map_epoch = kMapEpoch;
        layout.pg_count = pg_count;
        layout.hash_version = clusterdemo::kPgHashVersionV1;
        for (std::uint32_t pg_id = 0; pg_id < pg_count; ++pg_id)
        {
            clusterdemo::PgGroupConfig group;
            group.pg_id = pg_id;
            for (std::uint32_t store_index = 0;
                 store_index < kReplicaCount;
                 ++store_index)
            {
                group.members.push_back(clusterdemo::PgMemberConfig{
                    .store_id = "store-" + std::to_string(store_index),
                    .raft_id = static_cast<std::int32_t>(store_index + 1U),
                    .data_endpoint =
                        "127.0.0.1:" +
                        std::to_string(ports[static_cast<std::size_t>(pg_count) *
                                                 kReplicaCount +
                                             store_index]),
                    .raft_address =
                        "127.0.0.1:" +
                        std::to_string(ports[static_cast<std::size_t>(pg_id) *
                                                 kReplicaCount +
                                             store_index])});
            }
            layout.groups.push_back(std::move(group));
        }
        return layout;
    }

    class RunningMonitor
    {
    public:
        explicit RunningMonitor(std::shared_ptr<viewdemo::PgDirectory> directory)
            : service_(nullptr,
                       viewdemo::ViewNodeServiceImplConfig{},
                       std::move(directory))
        {
            grpc::ServerBuilder builder;
            builder.AddListeningPort("127.0.0.1:0",
                                     grpc::InsecureServerCredentials(),
                                     &selected_port_);
            builder.RegisterService(&service_);
            server_ = builder.BuildAndStart();
            if (server_ == nullptr || selected_port_ <= 0)
            {
                throw std::runtime_error("failed to start monitor test service");
            }
            endpoint_ = "127.0.0.1:" + std::to_string(selected_port_);
            auto channel = grpc::CreateChannel(
                endpoint_, grpc::InsecureChannelCredentials());
            if (!channel->WaitForConnected(std::chrono::system_clock::now() +
                                           std::chrono::seconds(5)))
            {
                throw std::runtime_error("monitor test channel not connected");
            }
            client_ = std::make_shared<viewdemo::ViewNodeClient>(
                std::move(channel), endpoint_);
        }

        ~RunningMonitor()
        {
            if (server_ != nullptr)
            {
                server_->Shutdown();
                server_->Wait();
                server_.reset();
            }
        }

        viewdemo::ViewNodeClient &client() { return *client_; }
        std::shared_ptr<viewdemo::ViewNodeClient> client_ptr() { return client_; }

    private:
        viewdemo::ViewNodeServiceImpl service_;
        std::unique_ptr<grpc::Server> server_;
        int selected_port_{0};
        std::string endpoint_;
        std::shared_ptr<viewdemo::ViewNodeClient> client_;
    };

    viewdemo::PgGroupRole ToClientPgRole(const std::string &role)
    {
        if (role == "Leader")
        {
            return viewdemo::PgGroupRole::kLeader;
        }
        if (role == "Candidate")
        {
            return viewdemo::PgGroupRole::kCandidate;
        }
        if (role == "Follower")
        {
            return viewdemo::PgGroupRole::kFollower;
        }
        return viewdemo::PgGroupRole::kUnspecified;
    }

    std::string FindLeaderStoreId(const clusterdemo::PgLayout &layout,
                                  const std::uint32_t pg_id,
                                  const std::int32_t leader_id)
    {
        for (const auto &group : layout.groups)
        {
            if (group.pg_id != pg_id)
            {
                continue;
            }
            for (const auto &member : group.members)
            {
                if (member.raft_id == leader_id)
                {
                    return member.store_id;
                }
            }
        }
        return {};
    }

    ChunkIdentity MakeChunkForPg(const std::uint32_t pg_id,
                                 const std::string &tag)
    {
        for (std::uint32_t i = 0; i < 10000U; ++i)
        {
            ChunkIdentity identity;
            identity.object_id = tag + std::to_string(i);
            identity.version = 1;
            identity.chunk_index = 0;
            identity.offset = 0;
            if (storedemo::MakeChunkId(identity.object_id,
                                       identity.version,
                                       identity.chunk_index,
                                       &identity.chunk_id) !=
                StorageNodeStatusCode::kOk)
            {
                continue;
            }
            std::uint32_t computed = 0;
            if (clusterdemo::ComputePgId(identity.chunk_id,
                                         kPgCount,
                                         &computed) ==
                    clusterdemo::PgLayoutStatus::kOk &&
                computed == pg_id)
            {
                return identity;
            }
        }
        ADD_FAILURE() << "unable to find chunk id for pg " << pg_id;
        return {};
    }

    WriteChunkRequest MakeWriteRequest(const ChunkIdentity &identity,
                                       const std::string &payload,
                                       const std::string &request_id,
                                       const std::optional<std::uint32_t> pg_id,
                                       const bool with_checksum = true)
    {
        WriteChunkRequest request;
        request.request_id = request_id;
        request.identity = identity;
        request.expected_size = static_cast<std::uint64_t>(payload.size());
        if (with_checksum)
        {
            request.expected_checksum = ChecksumOf(payload);
        }
        request.payload = payload;
        request.pg_id = pg_id;
        return request;
    }

    struct ClusterNode
    {
        std::string store_id;
        std::shared_ptr<LocalDiskChunkStore> store;
        std::unique_ptr<PgGroupHost> host;
        std::shared_ptr<DataGroupWriteGateway> gateway;
        std::unique_ptr<StorageNodeService> service;
        std::unique_ptr<grpc::Server> server;
        std::unique_ptr<StorageNodeClient> client;
    };

    struct LeaderInfo
    {
        std::size_t node_index{0};
        std::string store_id;
        std::uint64_t term{0};
    };

    class Us1Cluster
    {
    public:
        explicit Us1Cluster(const std::uint32_t pg_count = kPgCount,
                            const std::size_t max_chunk_bytes =
                                kClusterMaxChunkBytes,
                            const std::uint64_t snapshot_log_threshold = 100)
            : pg_count_(pg_count),
              max_chunk_bytes_(max_chunk_bytes),
              snapshot_log_threshold_(snapshot_log_threshold)
        {
            const std::size_t port_count =
                static_cast<std::size_t>(pg_count_) * kReplicaCount +
                kReplicaCount;
            const auto ports = ReserveLoopbackPorts(port_count);
            if (ports.size() != port_count)
            {
                throw std::runtime_error("failed to reserve loopback ports");
            }
            layout_ = MakeClusterLayout(ports, pg_count_);
            base_dir_ = MakeTempDir("us1_cluster");

            for (std::size_t i = 0; i < kReplicaCount; ++i)
            {
                ClusterNode node;
                node.store_id = "store-" + std::to_string(i);
                node.store = MakeChunkStore(
                    base_dir_ + "/node-" + std::to_string(i) + "/chunks",
                    node.store_id);
                nodes_.push_back(std::move(node));
            }

            for (std::size_t i = 0; i < nodes_.size(); ++i)
            {
                InitHostAndService(i);
            }
            for (std::size_t i = 0; i < nodes_.size(); ++i)
            {
                InitServerAndClient(i);
            }
        }

        void RestartNode(const std::size_t index)
        {
            auto &node = nodes_.at(index);
            StopNode(&node);
            node.client.reset();
            node.service.reset();
            node.gateway.reset();
            node.host.reset();
            InitHostAndService(index);
            InitServerAndClient(index);
        }

        ~Us1Cluster()
        {
            for (auto &node : nodes_)
            {
                StopNode(&node);
            }
        }

        void StopNode(const std::size_t index)
        {
            StopNode(&nodes_.at(index));
        }

        static void StopNode(ClusterNode *node)
        {
            if (node == nullptr)
            {
                return;
            }
            if (node->host != nullptr)
            {
                node->host->Stop();
            }
            if (node->server != nullptr)
            {
                node->server->Shutdown();
                node->server->Wait();
                node->server.reset();
            }
        }

        clusterdemo::PgLayout &layout() { return layout_; }
        std::vector<ClusterNode> &nodes() { return nodes_; }

        std::filesystem::path SnapshotDir(const std::size_t index,
                                          const std::uint32_t pg_id) const
        {
            return std::filesystem::path(base_dir_) /
                   ("node-" + std::to_string(index)) / "raft" /
                   ("DATA_" + std::to_string(pg_id)) / "snapshots";
        }

        std::string EndpointForStore(const std::string &store_id) const
        {
            for (const auto &group : layout_.groups)
            {
                for (const auto &member : group.members)
                {
                    if (member.store_id == store_id)
                    {
                        return member.data_endpoint;
                    }
                }
            }
            return {};
        }

        std::optional<LeaderInfo> WaitForLeader(
            const std::uint32_t pg_id,
            const std::chrono::milliseconds timeout =
                std::chrono::milliseconds(10000))
        {
            std::optional<LeaderInfo> found;
            const bool ok = WaitUntil(
                [&]()
                {
                    found.reset();
                    for (std::size_t i = 0; i < nodes_.size(); ++i)
                    {
                        for (const auto &status :
                             nodes_[i].host->LocalStatuses())
                        {
                            if (status.pg_id != pg_id ||
                                status.role != "Leader")
                            {
                                continue;
                            }
                            if (found.has_value())
                            {
                                return false;
                            }
                            found = LeaderInfo{
                                i,
                                nodes_[i].store_id,
                                status.term};
                        }
                    }
                    return found.has_value();
                },
                timeout);
            return ok ? found : std::nullopt;
        }

        bool AllStoresHaveChunk(const std::string &chunk_id,
                                const std::uint64_t expected_size,
                                const std::string &expected_checksum)
        {
            for (const auto &node : nodes_)
            {
                StatChunkRequest request;
                request.request_id = "check-replicated";
                request.chunk_id = chunk_id;
                request.verify_checksum = true;
                const auto response = node.store->StatChunk(request);
                if (response.status != StorageNodeStatusCode::kOk ||
                    response.metadata.size != expected_size ||
                    response.metadata.checksum.value != expected_checksum ||
                    response.metadata.state != ChunkState::kLive)
                {
                    return false;
                }
            }
            return true;
        }

        static std::string DiagnosticText(
            const std::vector<storedemo::GroupHostDiagnostic> &diagnostics)
        {
            std::string text;
            for (const auto &diagnostic : diagnostics)
            {
                if (!text.empty())
                {
                    text += "; ";
                }
                text += "pg_id=" + std::to_string(diagnostic.pg_id) +
                        " phase=" + diagnostic.phase + ": " +
                        diagnostic.message;
            }
            return text;
        }

    private:
        void InitHostAndService(const std::size_t i)
        {
            auto &node = nodes_[i];
            const bool large_entries =
                max_chunk_bytes_ > (1024U * 1024U);
            const auto election_min =
                large_entries ? std::chrono::milliseconds(1200)
                              : std::chrono::milliseconds(200);
            const auto election_max =
                large_entries ? std::chrono::milliseconds(2000)
                              : std::chrono::milliseconds(400);
            const auto heartbeat =
                large_entries ? std::chrono::milliseconds(100)
                              : std::chrono::milliseconds(50);
            const auto rpc_deadline =
                large_entries ? std::chrono::milliseconds(3000)
                              : std::chrono::milliseconds(300);
            node.host = std::make_unique<PgGroupHost>(PgGroupHostOptions{
                .layout = layout_,
                .local_store_id = node.store_id,
                .data_root = std::filesystem::path(
                    base_dir_ + "/node-" + std::to_string(i) + "/raft"),
                .chunk_store = node.store,
                .max_chunk_bytes = max_chunk_bytes_,
                .snapshot_log_threshold = snapshot_log_threshold_,
                .heartbeat_interval = heartbeat,
                .election_timeout_min = election_min,
                .election_timeout_max = election_max,
                .rpc_deadline = rpc_deadline,
            });
            const auto start_result = node.host->Start();
            if (start_result.created_groups != pg_count_ ||
                !start_result.diagnostics.empty())
            {
                throw std::runtime_error(
                    "failed to start PG group host: " +
                    DiagnosticText(start_result.diagnostics));
            }
            node.gateway = std::make_shared<DataGroupWriteGateway>(
                node.host.get(),
                layout_,
                node.store_id,
                max_chunk_bytes_);
            node.service = std::make_unique<StorageNodeService>(
                node.store,
                node.store_id,
                nullptr,
                node.gateway);
        }

        void InitServerAndClient(const std::size_t i)
        {
            auto &node = nodes_[i];
            const auto endpoint = EndpointForStore(node.store_id);
            grpc::ServerBuilder builder;
            const int max_message_bytes = static_cast<int>(
                max_chunk_bytes_ + (1024U * 1024U));
            builder.SetMaxReceiveMessageSize(max_message_bytes);
            builder.SetMaxSendMessageSize(max_message_bytes);
            builder.AddListeningPort(endpoint,
                                     grpc::InsecureServerCredentials());
            builder.RegisterService(node.service.get());
            node.server = builder.BuildAndStart();
            if (node.server == nullptr)
            {
                throw std::runtime_error("failed to start data server " +
                                         endpoint);
            }
            node.client = std::make_unique<StorageNodeClient>(
                grpc::CreateChannel(endpoint,
                                    grpc::InsecureChannelCredentials()));
        }

        std::uint32_t pg_count_{0};
        std::size_t max_chunk_bytes_{0};
        std::uint64_t snapshot_log_threshold_{100};
        clusterdemo::PgLayout layout_;
        std::string base_dir_;
        std::vector<ClusterNode> nodes_;
    };

    using ReportSequenceMap = std::map<std::pair<std::size_t, std::uint32_t>, std::uint64_t>;

    std::int32_t FindMemberRaftId(const clusterdemo::PgLayout &layout,
                                  const std::uint32_t pg_id,
                                  const std::string &store_id)
    {
        for (const auto &group : layout.groups)
        {
            if (group.pg_id != pg_id)
            {
                continue;
            }
            for (const auto &member : group.members)
            {
                if (member.store_id == store_id)
                {
                    return member.raft_id;
                }
            }
        }
        return 0;
    }

    bool ReportAllGroupStatuses(const clusterdemo::PgLayout &layout,
                                std::vector<ClusterNode> &nodes,
                                viewdemo::ViewNodeClient &monitor,
                                ReportSequenceMap *sequences)
    {
        const auto now_ms = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count());
        for (std::size_t i = 0; i < nodes.size(); ++i)
        {
            const auto store_id = nodes[i].store_id;
            for (const auto &status : nodes[i].host->LocalStatuses())
            {
                const auto role = ToClientPgRole(status.role);
                if (role == viewdemo::PgGroupRole::kUnspecified)
                {
                    continue;
                }
                auto &sequence =
                    (*sequences)[{i, status.pg_id}];
                viewdemo::ReportGroupStatusRequest report_request;
                report_request.request_id =
                    "report-" + store_id + "-" + std::to_string(status.pg_id) +
                    "-" + std::to_string(sequence);
                report_request.report = viewdemo::PgGroupStatusReport{
                    .cluster_id = layout.cluster_id,
                    .store_id = store_id,
                    .raft_id =
                        FindMemberRaftId(layout, status.pg_id, store_id),
                    .incarnation_id = "inc-" + store_id,
                    .sequence = sequence++,
                    .pg_id = status.pg_id,
                    .role = role,
                    .term = status.term,
                    .leader_store_id = FindLeaderStoreId(
                        layout, status.pg_id, status.leader_id),
                    .leader_raft_id =
                        static_cast<std::int32_t>(status.leader_id),
                    .observed_at_unix_ms = now_ms};
                const auto report_result =
                    monitor.ReportGroupStatus(report_request);
                if (!report_result.transport_ok() ||
                    !report_result.result.ok())
                {
                    return false;
                }
            }
        }
        return true;
    }

    class StatusReporter
    {
    public:
        StatusReporter(const clusterdemo::PgLayout &layout,
                       std::vector<ClusterNode> &nodes,
                       viewdemo::ViewNodeClient &monitor)
            : layout_(layout), nodes_(nodes), monitor_(monitor)
        {
        }

        ~StatusReporter() { Stop(); }

        void Start()
        {
            if (running_)
            {
                return;
            }
            running_ = true;
            thread_ = std::thread([this]()
                                  {
                                      while (running_)
                                      {
                                          ReportAllGroupStatuses(layout_,
                                                                 nodes_,
                                                                 monitor_,
                                                                 &sequences_);
                                          std::this_thread::sleep_for(
                                              std::chrono::milliseconds(50));
                                      }
                                  });
        }

        void Stop()
        {
            running_ = false;
            if (thread_.joinable())
            {
                thread_.join();
            }
        }

    private:
        const clusterdemo::PgLayout &layout_;
        std::vector<ClusterNode> &nodes_;
        viewdemo::ViewNodeClient &monitor_;
        ReportSequenceMap sequences_;
        std::thread thread_;
        bool running_{false};
    };

    // ---------------- US2 fixture helpers ----------------

    std::string MakeBinaryPattern(const std::size_t size,
                                  const std::uint8_t seed)
    {
        std::string data(size, '\0');
        for (std::size_t i = 0; i < size; ++i)
        {
            data[i] = static_cast<char>(
                (static_cast<std::uint64_t>(i) * 131U + seed) & 0xffU);
        }
        return data;
    }

    std::uint64_t NowEpochMs()
    {
        return static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count());
    }

    class RunningMetadataNode
    {
    public:
        explicit RunningMetadataNode(const std::string &base_dir)
        {
            const auto ports = ReserveLoopbackPorts(1);
            if (ports.size() != 1U)
            {
                throw std::runtime_error("failed to reserve metadata port");
            }
            endpoint_ = "127.0.0.1:" + std::to_string(ports[0]);

            raftdemo::NodeConfig config;
            config.node_id = 1;
            config.address = endpoint_;
            config.election_timeout_min = std::chrono::milliseconds(120);
            config.election_timeout_max = std::chrono::milliseconds(240);
            config.heartbeat_interval = std::chrono::milliseconds(30);
            config.rpc_deadline = std::chrono::milliseconds(500);
            config.data_dir = base_dir + "/metadata/raft";

            raftdemo::snapshotConfig snapshot_config;
            snapshot_config.enabled = false;
            snapshot_config.snapshot_dir = base_dir + "/metadata/snapshots";
            snapshot_config.load_on_startup = false;

            node_ = std::make_shared<raftdemo::MetadataNode>(
                std::move(config), snapshot_config);
            thread_ = std::thread([this]()
                                  {
                                      node_->Start();
                                      node_->Wait();
                                  });
            if (!WaitUntil(
                    [&]()
                    {
                        return node_->GetStatusSnapshot().role == "Leader";
                    },
                    std::chrono::milliseconds(5000)))
            {
                Stop();
                throw std::runtime_error("metadata node did not become leader");
            }
        }

        ~RunningMetadataNode() { Stop(); }

        void Stop()
        {
            if (node_ != nullptr)
            {
                node_->Stop();
            }
            if (thread_.joinable())
            {
                thread_.join();
            }
        }

        const std::shared_ptr<raftdemo::MetadataNode> &node() const
        {
            return node_;
        }

        const std::string &endpoint() const { return endpoint_; }

    private:
        std::string endpoint_;
        std::shared_ptr<raftdemo::MetadataNode> node_;
        std::thread thread_;
    };

    struct RecordedWrite
    {
        std::string request_id;
        std::string node_id;
        std::string endpoint;
        std::optional<std::uint32_t> pg_id;
        std::string chunk_id;
    };

    class CountingRdmaWriteTransport final
        : public storedemo::StorageRdmaWriteTransport
    {
    public:
        storedemo::StorageRdmaWriteAttempt WriteChunkAttempt(
            const storedemo::StorageTransferWriteRequest &request,
            const std::string &rdma_endpoint) override
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++attempts_;
            last_endpoint_ = rdma_endpoint;
            storedemo::StorageRdmaWriteAttempt attempt;
            attempt.state =
                storedemo::StorageTransferAttemptState::kNotStarted;
            attempt.result.target = request.target;
            attempt.result.status =
                storedemo::StorageNodeStatusCode::kNodeUnavailable;
            attempt.result.error_detail = "rdma transport unavailable in test";
            return attempt;
        }

        int attempts() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return attempts_;
        }

        std::string last_endpoint() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return last_endpoint_;
        }

    private:
        mutable std::mutex mutex_;
        int attempts_{0};
        std::string last_endpoint_;
    };

    class RecordingStorageClient final : public storedemo::StorageTransferClient
    {
    public:
        explicit RecordingStorageClient(
            std::shared_ptr<storedemo::StorageTransferClient> inner)
            : inner_(std::move(inner))
        {
        }

        storedemo::StorageTransferWriteResult WriteChunk(
            const storedemo::StorageTransferWriteRequest &request) override
        {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                writes_.push_back(RecordedWrite{
                    .request_id = request.request_id,
                    .node_id = request.target.node_id,
                    .endpoint = request.target.endpoint,
                    .pg_id = request.pg_id,
                    .chunk_id = request.identity.chunk_id});
            }
            return inner_->WriteChunk(request);
        }

        storedemo::StorageTransferReadResult ReadChunk(
            const storedemo::StorageTransferReadRequest &request) override
        {
            return inner_->ReadChunk(request);
        }

        std::vector<RecordedWrite> writes() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return writes_;
        }

    private:
        std::shared_ptr<storedemo::StorageTransferClient> inner_;
        mutable std::mutex mutex_;
        std::vector<RecordedWrite> writes_;
    };

    class RecordingMetadataClient final
        : public storedemo::MetadataTransferClient
    {
    public:
        RecordingMetadataClient(std::shared_ptr<grpc::Channel> channel,
                                std::string target_endpoint,
                                storedemo::MetadataTransferClientConfig config = {})
            : storedemo::MetadataTransferClient(
                  std::move(channel), std::move(target_endpoint), config)
        {
        }

        storedemo::MetadataTransferClientCreateWritePlanCallResult CreateWritePlan(
            const storedemo::MetadataTransferCreateWritePlanRequest &request,
            storedemo::MetadataTransferClientCallOptions options = {}) override
        {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                ++create_write_plan_calls;
            }
            return storedemo::MetadataTransferClient::CreateWritePlan(
                request, options);
        }

        storedemo::MetadataTransferClientCommitObjectCallResult CommitObject(
            const storedemo::MetadataTransferCommitObjectRequest &request,
            storedemo::MetadataTransferClientCallOptions options = {}) override
        {
            std::function<void(const storedemo::MetadataTransferCommitObjectRequest &)>
                hook;
            bool fail = false;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                ++commit_calls;
                commit_requests.push_back(request);
                hook = before_commit;
                fail = force_commit_failure;
            }
            if (hook)
            {
                hook(request);
            }
            if (fail)
            {
                storedemo::MetadataTransferClientCommitObjectCallResult failed;
                failed.result.summary.status =
                    storedemo::MetadataTransferStatusCode::kInternalError;
                failed.result.summary.message = "forced CommitObject failure";
                return failed;
            }
            return storedemo::MetadataTransferClient::CommitObject(
                request, options);
        }

        int CreateWritePlanCalls() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return create_write_plan_calls;
        }

        int CommitCalls() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return commit_calls;
        }

        std::vector<storedemo::MetadataTransferCommitObjectRequest> Commits() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return commit_requests;
        }

        void SetBeforeCommit(
            std::function<void(const storedemo::MetadataTransferCommitObjectRequest &)>
                hook)
        {
            std::lock_guard<std::mutex> lock(mutex_);
            before_commit = std::move(hook);
        }

        void SetForceCommitFailure(const bool fail)
        {
            std::lock_guard<std::mutex> lock(mutex_);
            force_commit_failure = fail;
        }

    private:
        mutable std::mutex mutex_;
        int create_write_plan_calls{0};
        int commit_calls{0};
        std::vector<storedemo::MetadataTransferCommitObjectRequest> commit_requests;
        std::function<void(const storedemo::MetadataTransferCommitObjectRequest &)>
            before_commit;
        bool force_commit_failure{false};
    };

    constexpr const char *kUs2Bucket = "bucket-us2";
    constexpr std::uint64_t kUs2ChunkSize = 4U * 1024U * 1024U;

    class Us2Fixture
    {
    public:
        explicit Us2Fixture(const bool report_initial = true)
            : cluster_(1U, kUs2ChunkSize)
        {
            const auto leader = cluster_.WaitForLeader(0);
            if (!leader.has_value())
            {
                throw std::runtime_error("us2 pg0 leader not elected");
            }
            leader_ = *leader;

            metadata_dir_ = MakeTempDir("us2_metadata");
            metadata_node_ =
                std::make_unique<RunningMetadataNode>(metadata_dir_);
            raftdemo::MetadataCommand create_bucket;
            create_bucket.command_type =
                raftdemo::MetadataCommandType::kCreateBucket;
            create_bucket.request_id = "us2-create-bucket";
            raftdemo::BucketRecord bucket_record;
            bucket_record.bucket = kUs2Bucket;
            create_bucket.create_bucket =
                raftdemo::CreateBucketCommandPayload{bucket_record};
            create_bucket.request_context = raftdemo::RequestRecord{
                "us2-create-bucket",
                raftdemo::MetadataRequestType::kCreateBucket,
                kUs2Bucket,
                "",
                "accepted",
                0,
                0,
                std::nullopt};
            const auto bucket_result = metadata_node_->node()->ProposeMetadata(
                raftdemo::SerializeMetadataCommand(create_bucket));
            if (!bucket_result.Ok())
            {
                throw std::runtime_error("failed to create bucket: " +
                                         bucket_result.message);
            }

            directory_ =
                std::make_shared<viewdemo::PgDirectory>(cluster_.layout());
            monitor_ = std::make_unique<RunningMonitor>(directory_);
            if (report_initial)
            {
                if (!ReportAllGroupStatuses(cluster_.layout(),
                                            cluster_.nodes(),
                                            monitor_->client(),
                                            &report_sequences_))
                {
                    throw std::runtime_error("failed to report initial status");
                }
            }

            storedemo::MetadataTransferClientConfig metadata_config;
            metadata_config.create_write_plan_timeout =
                std::chrono::milliseconds(3000);
            metadata_config.commit_object_timeout =
                std::chrono::milliseconds(5000);
            metadata_config.head_object_timeout =
                std::chrono::milliseconds(3000);
            metadata_config.get_manifest_timeout =
                std::chrono::milliseconds(3000);
            auto channel = grpc::CreateChannel(
                metadata_node_->endpoint(),
                grpc::InsecureChannelCredentials());
            if (!channel->WaitForConnected(
                    std::chrono::system_clock::now() +
                    std::chrono::seconds(5)))
            {
                throw std::runtime_error("metadata channel not connected");
            }
            recording_metadata_ = std::make_shared<RecordingMetadataClient>(
                std::move(channel), metadata_node_->endpoint(), metadata_config);

            storedemo::StorageTransferClientConfig storage_config;
            storage_config.grpc_message_limit_bytes =
                kUs2ChunkSize + (1024ULL * 1024ULL);
            recording_storage_ = std::make_shared<RecordingStorageClient>(
                storedemo::CreateGrpcStorageTransferClient(storage_config));
        }

        ~Us2Fixture()
        {
            reporter_.reset();
            recording_storage_.reset();
            recording_metadata_.reset();
            monitor_.reset();
            directory_.reset();
            metadata_node_.reset();
        }

        Us1Cluster &cluster() { return cluster_; }
        const LeaderInfo &initial_leader() const { return leader_; }
        RunningMonitor &monitor() { return *monitor_; }
        std::shared_ptr<viewdemo::PgDirectory> directory() { return directory_; }
        raftdemo::MetadataNode &metadata_node()
        {
            return *metadata_node_->node();
        }
        std::shared_ptr<RecordingMetadataClient> recording_metadata()
        {
            return recording_metadata_;
        }
        std::shared_ptr<RecordingStorageClient> recording_storage()
        {
            return recording_storage_;
        }

        void StartReporter()
        {
            if (reporter_ == nullptr)
            {
                reporter_ = std::make_unique<StatusReporter>(
                    cluster_.layout(),
                    cluster_.nodes(),
                    monitor_->client());
                reporter_->Start();
            }
        }

        std::string MakeSourceFile(const std::string &name,
                                   const std::string &content)
        {
            const auto path = MakeTempDir("us2_file_" + name) + "/object.bin";
            WriteFile(path, content);
            return path;
        }

    private:
        Us1Cluster cluster_;
        LeaderInfo leader_;
        std::string metadata_dir_;
        std::unique_ptr<RunningMetadataNode> metadata_node_;
        std::shared_ptr<viewdemo::PgDirectory> directory_;
        std::unique_ptr<RunningMonitor> monitor_;
        ReportSequenceMap report_sequences_;
        std::shared_ptr<RecordingMetadataClient> recording_metadata_;
        std::shared_ptr<RecordingStorageClient> recording_storage_;
        std::unique_ptr<StatusReporter> reporter_;
    };

    // ---------------- US1 cluster integration ----------------

    TEST(DataRaftUs1Test, LeaderWriteReplicatesAndFollowersRejectWithoutWriting)
    {
        Us1Cluster cluster;
        auto &layout = cluster.layout();
        auto &nodes = cluster.nodes();

        auto pg0_leader = cluster.WaitForLeader(0);
        ASSERT_TRUE(pg0_leader.has_value()) << "pg0 leader not elected";
        auto pg1_leader = cluster.WaitForLeader(1);
        ASSERT_TRUE(pg1_leader.has_value()) << "pg1 leader not elected";
        ASSERT_NE(nodes[pg0_leader->node_index].host->NodeForPg(0), nullptr);
        ASSERT_NE(nodes[pg0_leader->node_index].host->StateMachineForPg(0),
                  nullptr);
        EXPECT_EQ(nodes[0].host->NodeForPg(99), nullptr);
        EXPECT_EQ(nodes[0].host->StateMachineForPg(99), nullptr);

        // 向 Monitor 上报当前组状态，再用 Resolver 解析出 Leader 目标。
        auto directory =
            std::make_shared<viewdemo::PgDirectory>(layout);
        RunningMonitor monitor(directory);
        ReportSequenceMap sequences;
        ASSERT_TRUE(ReportAllGroupStatuses(layout,
                                           nodes,
                                           monitor.client(),
                                           &sequences));

        const auto pg0_chunk = MakeChunkForPg(0, "leaderChunk");
        const auto layout_result = monitor.client().GetLayout(
            viewdemo::GetLayoutRequest{
                .request_id = "layout-us1", .cluster_id = kClusterId});
        ASSERT_TRUE(layout_result.transport_ok());
        ASSERT_TRUE(layout_result.result.ok())
            << layout_result.result.summary.message;
        const auto resolved = viewdemo::ResolveRouteByChunkId(
            monitor.client(),
            kClusterId,
            pg0_chunk.chunk_id,
            layout_result.result.layout);
        ASSERT_EQ(resolved.status, viewdemo::PgResolveStatus::kOk)
            << resolved.message;
        EXPECT_EQ(resolved.target.pg_id, 0U);
        EXPECT_EQ(resolved.target.store_id, pg0_leader->store_id);
        EXPECT_EQ(resolved.target.data_endpoint,
                  cluster.EndpointForStore(pg0_leader->store_id));

        const std::string pg0_payload = "pg0-leader-write-payload";
        const auto pg0_checksum = ChecksumOf(pg0_payload);
        auto &leader_node = nodes[pg0_leader->node_index];
        const auto write_response = leader_node.client->WriteChunk(
            MakeWriteRequest(pg0_chunk,
                             pg0_payload,
                             "req-pg0-leader",
                             0U));
        ASSERT_EQ(write_response.status, StorageNodeStatusCode::kOk)
            << write_response.error_detail;
        EXPECT_TRUE(write_response.durable);
        EXPECT_FALSE(write_response.already_exists);
        EXPECT_EQ(write_response.metadata.size, pg0_payload.size());
        EXPECT_EQ(write_response.metadata.checksum.value,
                  pg0_checksum.value);
        EXPECT_EQ(write_response.pg_id, 0U);
        EXPECT_EQ(write_response.group_id,
                  raftdemo::GroupIdToString(PgGroupHost::GroupIdForPg(0)));
        EXPECT_GT(write_response.log_index, 0U);
        EXPECT_GT(write_response.term, 0U);

        ASSERT_TRUE(WaitUntil(
            [&]()
            {
                return cluster.AllStoresHaveChunk(
                    pg0_chunk.chunk_id,
                    pg0_payload.size(),
                    pg0_checksum.value);
            },
            std::chrono::milliseconds(10000)))
            << "leader write did not replicate to all replicas";

        for (const auto &node : nodes)
        {
            const auto *sm = node.host->StateMachineForPg(0);
            ASSERT_NE(sm, nullptr);
            EXPECT_TRUE(WaitUntil(
                [&]()
                {
                    return sm->FindChunk(pg0_chunk.chunk_id).has_value();
                },
                std::chrono::milliseconds(5000)));
        }

        // Follower 写必须 NOT_LEADER，带 Leader hint，不产生业务日志也不写盘。
        std::size_t follower_index = 0;
        for (std::size_t i = 0; i < nodes.size(); ++i)
        {
            if (i != pg0_leader->node_index)
            {
                follower_index = i;
                break;
            }
        }
        auto &follower_node = nodes[follower_index];
        const auto follower_chunk = MakeChunkForPg(0, "followerReject");
        const auto follower_node_handle = follower_node.host->NodeForPg(0);
        ASSERT_NE(follower_node_handle, nullptr);
        const auto before_follower = follower_node_handle->GetStatusSnapshot();
        const auto follower_write = follower_node.client->WriteChunk(
            MakeWriteRequest(follower_chunk,
                             "follower-payload",
                             "req-follower-write",
                             0U));
        EXPECT_EQ(follower_write.status,
                  StorageNodeStatusCode::kNotLeader)
            << follower_write.error_detail;
        EXPECT_FALSE(follower_write.durable);
        EXPECT_EQ(follower_write.pg_id, 0U);
        EXPECT_EQ(follower_write.group_id,
                  raftdemo::GroupIdToString(PgGroupHost::GroupIdForPg(0)));
        EXPECT_EQ(follower_write.leader_store_id, pg0_leader->store_id);
        EXPECT_EQ(follower_write.leader_endpoint,
                  cluster.EndpointForStore(pg0_leader->store_id));

        StatChunkRequest follower_stat;
        follower_stat.request_id = "stat-follower";
        follower_stat.chunk_id = follower_chunk.chunk_id;
        const auto follower_stat_result =
            follower_node.store->StatChunk(follower_stat);
        EXPECT_EQ(follower_stat_result.status,
                  StorageNodeStatusCode::kNotFound);
        const auto after_follower = follower_node_handle->GetStatusSnapshot();
        EXPECT_EQ(after_follower.last_log_index, before_follower.last_log_index);
        EXPECT_EQ(after_follower.last_applied, before_follower.last_applied);
        EXPECT_EQ(follower_node.host->StateMachineForPg(0)->ChunkCount(), 1U);

        // 幂等重复写（同内容）返回 already_exists=true。
        const auto repeat_response = leader_node.client->WriteChunk(
            MakeWriteRequest(pg0_chunk,
                             pg0_payload,
                             "req-pg0-repeat",
                             0U));
        ASSERT_EQ(repeat_response.status, StorageNodeStatusCode::kOk)
            << repeat_response.error_detail;
        EXPECT_TRUE(repeat_response.durable);
        EXPECT_TRUE(repeat_response.already_exists);
        EXPECT_EQ(repeat_response.metadata.size, pg0_payload.size());
        EXPECT_EQ(repeat_response.log_index, write_response.log_index);
        EXPECT_EQ(repeat_response.term, write_response.term);

        // 同 chunk_id 不同内容返回 CONFLICT，磁盘内容保持原样。
        const std::string conflict_payload = "pg0-conflict-payload-other";
        const auto conflict_response = leader_node.client->WriteChunk(
            MakeWriteRequest(pg0_chunk,
                             conflict_payload,
                             "req-pg0-conflict",
                             0U));
        EXPECT_EQ(conflict_response.status,
                  StorageNodeStatusCode::kConflict)
            << conflict_response.error_detail;
        ReadChunkRequest read_request;
        read_request.request_id = "read-pg0";
        read_request.chunk_id = pg0_chunk.chunk_id;
        const auto read_response = leader_node.store->ReadChunk(read_request);
        ASSERT_EQ(read_response.status, StorageNodeStatusCode::kOk);
        EXPECT_EQ(read_response.payload, pg0_payload);

        // 网关校验：pg_id 不一致 / 非成员 / 未知 PG / 空 payload / 坏摘要 / 超长。
        const auto &gateway = *leader_node.gateway;

        const auto mismatched_pg = gateway.WriteChunk(
            MakeWriteRequest(MakeChunkForPg(0, "badPg"),
                             "payload",
                             "req-bad-pg",
                             1U),
            1U);
        EXPECT_EQ(mismatched_pg.status,
                  StorageNodeStatusCode::kInvalidArgument);

        DataGroupWriteGateway non_member_gateway(
            leader_node.host.get(),
            layout,
            "store-not-member",
            kClusterMaxChunkBytes);
        const auto non_member = non_member_gateway.WriteChunk(
            MakeWriteRequest(MakeChunkForPg(0, "nonMember"),
                             "payload",
                             "req-non-member",
                             0U),
            0U);
        EXPECT_EQ(non_member.status, StorageNodeStatusCode::kNotFound);

        auto layout_without_group = layout;
        std::erase_if(layout_without_group.groups,
                      [](const clusterdemo::PgGroupConfig &group)
                      {
                          return group.pg_id == 0;
                      });
        DataGroupWriteGateway unknown_pg_gateway(
            leader_node.host.get(),
            layout_without_group,
            leader_node.store_id,
            kClusterMaxChunkBytes);
        const auto unknown_pg = unknown_pg_gateway.WriteChunk(
            MakeWriteRequest(MakeChunkForPg(0, "unknownPg"),
                             "payload",
                             "req-unknown-pg",
                             0U),
            0U);
        EXPECT_EQ(unknown_pg.status, StorageNodeStatusCode::kNotFound);

        const auto empty_payload = gateway.WriteChunk(
            MakeWriteRequest(MakeChunkForPg(0, "emptyPayload"),
                             "",
                             "req-empty-payload",
                             0U,
                             false),
            0U);
        EXPECT_EQ(empty_payload.status,
                  StorageNodeStatusCode::kInvalidArgument);

        const auto bad_identity = MakeChunkForPg(0, "badIdentity");
        auto invalid_id_request =
            MakeWriteRequest(bad_identity, "payload", "req-bad-id", 0U);
        invalid_id_request.identity.chunk_id = "invalid-chunk-id";
        const auto bad_chunk_id = gateway.WriteChunk(invalid_id_request, 0U);
        EXPECT_EQ(bad_chunk_id.status,
                  StorageNodeStatusCode::kInvalidArgument);

        auto bad_checksum_request = MakeWriteRequest(
            MakeChunkForPg(0, "badChecksum"),
            "checksum-payload",
            "req-bad-checksum",
            0U);
        bad_checksum_request.expected_checksum = ChecksumOf("other-payload");
        const auto bad_checksum =
            gateway.WriteChunk(bad_checksum_request, 0U);
        EXPECT_EQ(bad_checksum.status,
                  StorageNodeStatusCode::kChecksumMismatch);
        EXPECT_FALSE(bad_checksum.durable);

        const std::string oversized(kClusterMaxChunkBytes + 1U, 'x');
        const auto too_large = gateway.WriteChunk(
            MakeWriteRequest(MakeChunkForPg(0, "tooLarge"),
                             oversized,
                             "req-too-large",
                             0U,
                             false),
            0U);
        EXPECT_EQ(too_large.status,
                  StorageNodeStatusCode::kInvalidArgument);

        // 双 PG 同 Store 同索引互不串组。
        const auto pg1_chunk = MakeChunkForPg(1, "pg1Isolation");
        const std::string pg1_payload = "pg1-isolation-payload";
        auto &pg1_leader_node = nodes[pg1_leader->node_index];
        const auto pg1_write = pg1_leader_node.client->WriteChunk(
            MakeWriteRequest(pg1_chunk,
                             pg1_payload,
                             "req-pg1-leader",
                             1U));
        ASSERT_EQ(pg1_write.status, StorageNodeStatusCode::kOk)
            << pg1_write.error_detail;
        EXPECT_TRUE(pg1_write.durable);
        EXPECT_EQ(pg1_write.pg_id, 1U);
        EXPECT_EQ(pg1_write.group_id,
                  raftdemo::GroupIdToString(PgGroupHost::GroupIdForPg(1)));
        ASSERT_TRUE(WaitUntil(
            [&]()
            {
                return cluster.AllStoresHaveChunk(
                    pg1_chunk.chunk_id,
                    pg1_payload.size(),
                    ChecksumOf(pg1_payload).value);
            },
            std::chrono::milliseconds(10000)))
            << "pg1 write did not replicate to all replicas";

        for (const auto &node : nodes)
        {
            ASSERT_TRUE(WaitUntil(
                [&]()
                {
                    auto *sm0 = node.host->StateMachineForPg(0);
                    auto *sm1 = node.host->StateMachineForPg(1);
                    return sm0 != nullptr && sm1 != nullptr &&
                           sm0->FindChunk(pg0_chunk.chunk_id).has_value() &&
                           sm1->FindChunk(pg1_chunk.chunk_id).has_value();
                },
                std::chrono::milliseconds(5000)));
            auto *sm0 = node.host->StateMachineForPg(0);
            auto *sm1 = node.host->StateMachineForPg(1);
            EXPECT_EQ(sm0->PgId(), 0U);
            EXPECT_EQ(sm1->PgId(), 1U);
            EXPECT_FALSE(sm0->FindChunk(pg1_chunk.chunk_id).has_value());
            EXPECT_FALSE(sm1->FindChunk(pg0_chunk.chunk_id).has_value());
            EXPECT_EQ(sm0->ChunkCount(), 1U);
            EXPECT_EQ(sm1->ChunkCount(), 1U);
        }
    }

    TEST(DataRaftUs1Test, ServiceWithoutGatewayKeepsLegacyDirectWriteBehavior)
    {
        const auto dir = MakeTempDir("us1_legacy_service");
        auto store = MakeChunkStore(dir + "/chunks", "plain-node");
        StorageNodeService service(store, "plain-node");

        grpc::ServerBuilder builder;
        int selected_port = 0;
        builder.AddListeningPort("127.0.0.1:0",
                                 grpc::InsecureServerCredentials(),
                                 &selected_port);
        builder.RegisterService(&service);
        auto server = builder.BuildAndStart();
        ASSERT_NE(server, nullptr);
        ASSERT_GT(selected_port, 0);
        const auto endpoint = "127.0.0.1:" + std::to_string(selected_port);
        auto channel = grpc::CreateChannel(
            endpoint, grpc::InsecureChannelCredentials());
        ASSERT_TRUE(channel->WaitForConnected(
            std::chrono::system_clock::now() + std::chrono::seconds(5)));
        StorageNodeClient client(std::move(channel));

        const auto identity = MakeIdentity("legacyDirectObj", 1, 0, 0);
        const std::string payload = "legacy-direct-payload";
        const auto response = client.WriteChunk(
            MakeWriteRequest(identity, payload, "req-legacy", std::nullopt));
        EXPECT_EQ(response.status, StorageNodeStatusCode::kOk)
            << response.error_detail;
        EXPECT_TRUE(response.durable);
        EXPECT_FALSE(response.already_exists);
        EXPECT_EQ(response.metadata.size, payload.size());
        EXPECT_EQ(response.pg_id, 0U);
        EXPECT_TRUE(response.group_id.empty());
        EXPECT_EQ(response.log_index, 0U);
        EXPECT_EQ(response.term, 0U);
        EXPECT_TRUE(response.leader_store_id.empty());
        EXPECT_TRUE(response.leader_endpoint.empty());

        StatChunkRequest stat_request;
        stat_request.request_id = "stat-legacy";
        stat_request.chunk_id = identity.chunk_id;
        stat_request.verify_checksum = true;
        const auto stat = store->StatChunk(stat_request);
        ASSERT_EQ(stat.status, StorageNodeStatusCode::kOk);
        EXPECT_EQ(stat.metadata.size, payload.size());

        server->Shutdown();
        server->Wait();
    }

    // ---------------- US2 client single-flight integration ----------------

    TEST(DataRaftUs2Test, SingleFlightUploadTenMiBCommitsAndBecomesVisible)
    {
        Us2Fixture fixture;
        fixture.StartReporter();
        auto &cluster = fixture.cluster();
        const auto leader = cluster.WaitForLeader(0);
        ASSERT_TRUE(leader.has_value());

        const std::string object_key = "obj-10m";
        const std::string object_id = "obj-10m-id";
        const std::string content =
            MakeBinaryPattern(10U * 1024U * 1024U, 7U);
        const auto path = fixture.MakeSourceFile("ten_m", content);

        auto metadata = fixture.recording_metadata();
        bool head_hidden_before_commit = false;
        bool list_empty_before_commit = false;
        metadata->SetBeforeCommit(
            [&](const storedemo::MetadataTransferCommitObjectRequest &)
            {
                const auto head = metadata->HeadObject(
                    {.request_id = "head-before-commit",
                     .bucket = kUs2Bucket,
                     .object_key = object_key,
                     .object_id = object_id,
                     .require_committed_visible = true});
                head_hidden_before_commit =
                    head.transport_ok() && !head.result.ok() &&
                    !head.result.visible_for_read &&
                    !head.result.object.has_value();
                const auto listed =
                    fixture.metadata_node()
                        .GetMetadataStateMachineV2()
                        ->ListObjects({.bucket = kUs2Bucket,
                                       .prefix = object_key,
                                       .limit = std::nullopt,
                                       .continuation_token = ""});
                list_empty_before_commit =
                    listed.result.Ok() && listed.records.empty();
            });

        auto rdma_transport = std::make_shared<CountingRdmaWriteTransport>();
        auto preferred_storage =
            storedemo::CreatePreferredStorageTransferClient(
                rdma_transport,
                fixture.recording_storage(),
                1000);
        storedemo::PgObjectTransfer transfer(
            fixture.monitor().client_ptr(),
            metadata,
            preferred_storage);
        const auto result = transfer.Upload(
            {.request_id = "us2-upload-10m",
             .cluster_id = kClusterId,
             .bucket = kUs2Bucket,
             .object_key = object_key,
             .object_id = object_id,
             .source_path = path,
             .chunk_size = kUs2ChunkSize,
             .client_time_unix_ms = NowEpochMs()});
        ASSERT_TRUE(result.ok()) << result.error_detail;
        ASSERT_TRUE(result.committed);
        EXPECT_TRUE(head_hidden_before_commit);
        EXPECT_TRUE(list_empty_before_commit);
        EXPECT_EQ(result.write_chunk_attempts, 3U);
        EXPECT_EQ(result.write_chunk_retries, 0U);
        EXPECT_EQ(result.commit_attempts, 1U);
        EXPECT_EQ(metadata->CreateWritePlanCalls(), 1);
        EXPECT_EQ(metadata->CommitCalls(), 1);
        // US4/T017：preferred RDMA 在未开始数据操作时回退 gRPC，对象仍只按 durable
        // 写结果计数并走原 CommitObject 可见性边界。
        EXPECT_EQ(rdma_transport->attempts(), 3);
        const auto recorded_writes = fixture.recording_storage()->writes();
        ASSERT_EQ(recorded_writes.size(), 3U);
        const auto expected_rdma_endpoint =
            storedemo::DeriveRdmaEndpoint(recorded_writes.back().endpoint, 1000);
        ASSERT_TRUE(expected_rdma_endpoint.has_value());
        EXPECT_EQ(rdma_transport->last_endpoint(), *expected_rdma_endpoint);

        const auto commits = metadata->Commits();
        ASSERT_EQ(commits.size(), 1U);
        const auto &commit = commits.front();
        EXPECT_EQ(commit.request_id, "us2-upload-10m/commit");
        ASSERT_TRUE(commit.manifest_version.has_value());
        EXPECT_EQ(*commit.manifest_version, 1U);
        ASSERT_TRUE(commit.chunk_size.has_value());
        EXPECT_EQ(*commit.chunk_size, kUs2ChunkSize);
        ASSERT_TRUE(commit.hash_version.has_value());
        EXPECT_EQ(*commit.hash_version, 1U);
        ASSERT_TRUE(commit.map_epoch.has_value());
        EXPECT_EQ(*commit.map_epoch, kMapEpoch);
        EXPECT_EQ(commit.object_checksum.size, content.size());
        EXPECT_EQ(commit.object_checksum.checksum.value,
                  ChecksumOf(content).value);
        ASSERT_EQ(commit.committed_chunks.size(), 3U);

        const std::size_t expected_sizes[3] = {
            static_cast<std::size_t>(kUs2ChunkSize),
            static_cast<std::size_t>(kUs2ChunkSize),
            static_cast<std::size_t>(2U * 1024U * 1024U)};
        std::uint64_t expected_offset = 0;
        for (std::size_t i = 0; i < 3U; ++i)
        {
            const auto &chunk = commit.committed_chunks[i];
            EXPECT_EQ(chunk.identity.chunk_index, i);
            EXPECT_EQ(chunk.identity.offset, expected_offset);
            EXPECT_EQ(chunk.size, expected_sizes[i]);
            ASSERT_TRUE(chunk.pg_id.has_value());
            EXPECT_EQ(*chunk.pg_id, 0U);
            EXPECT_EQ(chunk.checksum.value,
                      ChecksumOf(content.substr(expected_offset,
                                                expected_sizes[i]))
                          .value);
            expected_offset += expected_sizes[i];
        }

        const auto writes = fixture.recording_storage()->writes();
        ASSERT_EQ(writes.size(), 3U);
        const auto leader_endpoint = cluster.EndpointForStore(leader->store_id);
        for (std::size_t i = 0; i < writes.size(); ++i)
        {
            EXPECT_EQ(writes[i].request_id,
                      "us2-upload-10m/chunk/" + std::to_string(i));
            EXPECT_EQ(writes[i].node_id, leader->store_id);
            EXPECT_EQ(writes[i].endpoint, leader_endpoint);
            ASSERT_TRUE(writes[i].pg_id.has_value());
            EXPECT_EQ(*writes[i].pg_id, 0U);
        }

        const auto head_after = metadata->HeadObject(
            {.request_id = "head-after-commit",
             .bucket = kUs2Bucket,
             .object_key = object_key,
             .object_id = object_id,
             .require_committed_visible = true});
        ASSERT_TRUE(head_after.transport_ok());
        ASSERT_TRUE(head_after.result.ok());
        ASSERT_TRUE(head_after.result.object.has_value());
        EXPECT_EQ(head_after.result.object->state,
                  raftdemo::ObjectState::COMMITTED);
        EXPECT_TRUE(head_after.result.visible_for_read);
        const auto listed_after =
            fixture.metadata_node()
                .GetMetadataStateMachineV2()
                ->ListObjects({.bucket = kUs2Bucket,
                               .prefix = object_key,
                               .limit = std::nullopt,
                               .continuation_token = ""});
        ASSERT_TRUE(listed_after.result.Ok());
        ASSERT_EQ(listed_after.records.size(), 1U);
        EXPECT_EQ(listed_after.records.front().object_key, object_key);

        std::string rebuilt;
        const auto &leader_node = cluster.nodes()[leader->node_index];
        for (const auto &chunk : commit.committed_chunks)
        {
            ReadChunkRequest read_request;
            read_request.request_id = "verify-read";
            read_request.chunk_id = chunk.identity.chunk_id;
            const auto read = leader_node.store->ReadChunk(read_request);
            ASSERT_EQ(read.status, StorageNodeStatusCode::kOk)
                << read.error_detail;
            rebuilt += read.payload;
        }
        EXPECT_EQ(rebuilt, content);
    }

    TEST(DataRaftUs2Test, UploadSizeMatrixAndEmptyObjectCommit)
    {
        Us2Fixture fixture;
        fixture.StartReporter();
        auto &cluster = fixture.cluster();
        const auto leader = cluster.WaitForLeader(0);
        ASSERT_TRUE(leader.has_value());
        const auto leader_index = leader->node_index;
        const auto leader_store = cluster.nodes()[leader_index].store;
        auto metadata = fixture.recording_metadata();
        auto storage_recorder = fixture.recording_storage();
        storedemo::PgObjectTransfer transfer(
            fixture.monitor().client_ptr(), metadata, storage_recorder);

        struct Case
        {
            std::string name;
            std::size_t size;
            std::size_t expected_chunks;
        };
        const std::vector<Case> cases = {
            {"empty", 0U, 0U},
            {"one", 1U, 1U},
            {"chunk_minus_one",
             static_cast<std::size_t>(kUs2ChunkSize) - 1U,
             1U},
            {"chunk_exact", static_cast<std::size_t>(kUs2ChunkSize), 1U},
            {"chunk_plus_one",
             static_cast<std::size_t>(kUs2ChunkSize) + 1U,
             2U}};

        for (std::size_t case_index = 0; case_index < cases.size();
             ++case_index)
        {
            const auto &test_case = cases[case_index];
            const auto content = MakeBinaryPattern(
                test_case.size,
                static_cast<std::uint8_t>(11U + case_index));
            const auto path =
                fixture.MakeSourceFile(test_case.name, content);
            const std::string request_id =
                "us2-size-" + test_case.name;
            const std::string object_key = "obj-" + test_case.name;
            const std::string object_id = "obj-id-" + test_case.name;

            const auto before_commit_calls = metadata->CommitCalls();
            const auto before_plan_calls = metadata->CreateWritePlanCalls();
            const auto before_writes = storage_recorder->writes().size();

            std::uint64_t pg_log_before = 0;
            if (test_case.expected_chunks == 0U)
            {
                pg_log_before = cluster.nodes()[leader_index]
                                    .host->NodeForPg(0)
                                    ->GetStatusSnapshot()
                                    .last_log_index;
            }

            const auto result = transfer.Upload(
                {.request_id = request_id,
                 .cluster_id = kClusterId,
                 .bucket = kUs2Bucket,
                 .object_key = object_key,
                 .object_id = object_id,
                 .source_path = path,
                 .chunk_size = kUs2ChunkSize,
                 .client_time_unix_ms = NowEpochMs()});
            ASSERT_TRUE(result.ok())
                << test_case.name << ": " << result.error_detail;
            ASSERT_TRUE(result.committed) << test_case.name;
            EXPECT_EQ(result.write_chunk_attempts,
                      test_case.expected_chunks)
                << test_case.name;
            EXPECT_EQ(result.write_chunk_retries, 0U) << test_case.name;
            EXPECT_EQ(result.commit_attempts, 1U) << test_case.name;
            EXPECT_EQ(metadata->CommitCalls(), before_commit_calls + 1)
                << test_case.name;
            EXPECT_EQ(metadata->CreateWritePlanCalls(),
                      before_plan_calls + 1)
                << test_case.name;
            EXPECT_EQ(storage_recorder->writes().size(),
                      before_writes + test_case.expected_chunks)
                << test_case.name;

            const auto commits = metadata->Commits();
            ASSERT_FALSE(commits.empty());
            const auto &commit = commits.back();
            EXPECT_EQ(commit.committed_chunks.size(),
                      test_case.expected_chunks)
                << test_case.name;
            ASSERT_TRUE(commit.manifest_version.has_value());
            EXPECT_EQ(*commit.manifest_version, 1U);
            ASSERT_TRUE(commit.chunk_size.has_value());
            EXPECT_EQ(*commit.chunk_size, kUs2ChunkSize);
            EXPECT_EQ(commit.object_checksum.size, test_case.size);

            if (test_case.expected_chunks == 0U)
            {
                EXPECT_TRUE(commit.committed_chunks.empty());
                EXPECT_EQ(cluster.nodes()[leader_index]
                              .host->NodeForPg(0)
                              ->GetStatusSnapshot()
                              .last_log_index,
                          pg_log_before);
            }
            else
            {
                std::uint64_t expected_offset = 0;
                std::string rebuilt;
                std::size_t remaining = test_case.size;
                for (std::size_t i = 0;
                     i < commit.committed_chunks.size();
                     ++i)
                {
                    const auto &chunk = commit.committed_chunks[i];
                    const auto expected_size =
                        std::min<std::size_t>(kUs2ChunkSize, remaining);
                    EXPECT_EQ(chunk.identity.chunk_index, i)
                        << test_case.name;
                    EXPECT_EQ(chunk.identity.offset, expected_offset)
                        << test_case.name;
                    EXPECT_EQ(chunk.size, expected_size)
                        << test_case.name;
                    ReadChunkRequest read_request;
                    read_request.request_id = "verify-" + test_case.name;
                    read_request.chunk_id = chunk.identity.chunk_id;
                    const auto read =
                        leader_store->ReadChunk(read_request);
                    ASSERT_EQ(read.status, StorageNodeStatusCode::kOk)
                        << read.error_detail;
                    rebuilt += read.payload;
                    expected_offset += expected_size;
                    remaining -= expected_size;
                }
                EXPECT_EQ(rebuilt, content) << test_case.name;
            }
        }
    }

    TEST(DataRaftUs2Test, MetaCommitFailureKeepsObjectInvisible)
    {
        Us2Fixture fixture;
        fixture.StartReporter();
        const std::string object_key = "obj-fail";
        const std::string object_id = "obj-fail-id";
        const auto content = MakeBinaryPattern(1024U * 1024U, 3U);
        const auto path = fixture.MakeSourceFile("commit_fail", content);
        auto metadata = fixture.recording_metadata();
        metadata->SetForceCommitFailure(true);

        storedemo::PgObjectTransfer transfer(
            fixture.monitor().client_ptr(),
            metadata,
            fixture.recording_storage());
        const auto result = transfer.Upload(
            {.request_id = "us2-commit-fail",
             .cluster_id = kClusterId,
             .bucket = kUs2Bucket,
             .object_key = object_key,
             .object_id = object_id,
             .source_path = path,
             .chunk_size = kUs2ChunkSize,
             .client_time_unix_ms = NowEpochMs()});
        EXPECT_FALSE(result.ok());
        EXPECT_FALSE(result.committed);
        EXPECT_TRUE(result.commit_attempted);
        EXPECT_EQ(result.commit_attempts, 1U);
        EXPECT_EQ(result.write_chunk_attempts, 1U);
        EXPECT_EQ(metadata->CommitCalls(), 1);

        const auto head = metadata->HeadObject(
            {.request_id = "head-after-fail",
             .bucket = kUs2Bucket,
             .object_key = object_key,
             .object_id = object_id,
             .require_committed_visible = true});
        ASSERT_TRUE(head.transport_ok());
        EXPECT_FALSE(head.result.visible_for_read);
        EXPECT_FALSE(head.result.object.has_value());
        const auto listed =
            fixture.metadata_node()
                .GetMetadataStateMachineV2()
                ->ListObjects({.bucket = kUs2Bucket,
                               .prefix = object_key,
                               .limit = std::nullopt,
                               .continuation_token = ""});
        ASSERT_TRUE(listed.result.Ok());
        EXPECT_TRUE(listed.records.empty());
    }

    TEST(DataRaftUs2Test, FailoverRetrySingleFlightSucceeds)
    {
        Us2Fixture fixture;
        fixture.StartReporter();
        auto &cluster = fixture.cluster();
        const auto old_leader = cluster.WaitForLeader(0);
        ASSERT_TRUE(old_leader.has_value());
        cluster.StopNode(old_leader->node_index);

        const std::string object_key = "obj-failover";
        const std::string object_id = "obj-failover-id";
        const auto content = MakeBinaryPattern(
            static_cast<std::size_t>(kUs2ChunkSize) + 16U, 5U);
        const auto path = fixture.MakeSourceFile("failover", content);
        auto metadata = fixture.recording_metadata();
        auto storage_recorder = fixture.recording_storage();

        storedemo::PgObjectTransfer transfer(
            fixture.monitor().client_ptr(),
            metadata,
            storage_recorder,
            storedemo::PgObjectTransferConfig{
                .max_route_attempts = 200,
                .max_write_attempts = 200,
                .retry_backoff = std::chrono::milliseconds(30)});
        const auto result = transfer.Upload(
            {.request_id = "us2-failover",
             .cluster_id = kClusterId,
             .bucket = kUs2Bucket,
             .object_key = object_key,
             .object_id = object_id,
             .source_path = path,
             .chunk_size = kUs2ChunkSize,
             .client_time_unix_ms = NowEpochMs()});
        ASSERT_TRUE(result.ok()) << result.error_detail;
        ASSERT_TRUE(result.committed);
        EXPECT_EQ(result.commit_attempts, 1U);
        EXPECT_GT(result.write_chunk_retries, 0U);

        const auto new_leader = cluster.WaitForLeader(0);
        ASSERT_TRUE(new_leader.has_value());
        EXPECT_NE(new_leader->node_index, old_leader->node_index);
        ASSERT_TRUE(WaitUntil(
            [&]()
            {
                const auto route = viewdemo::ResolveRouteByPgId(
                    fixture.monitor().client(), kClusterId, 0U);
                return route.status == viewdemo::PgResolveStatus::kOk &&
                       route.target.store_id == new_leader->store_id;
            },
            std::chrono::milliseconds(3000)));

        const auto old_endpoint =
            cluster.EndpointForStore(old_leader->store_id);
        const auto new_endpoint =
            cluster.EndpointForStore(new_leader->store_id);
        const auto writes = storage_recorder->writes();
        std::map<std::string, std::set<std::string>> request_ids_by_chunk;
        bool has_new_leader_target = false;
        for (const auto &write : writes)
        {
            EXPECT_TRUE(write.endpoint == old_endpoint ||
                        write.endpoint == new_endpoint)
                << write.endpoint;
            EXPECT_EQ(write.request_id.rfind("us2-failover/chunk/", 0),
                      0U)
                << write.request_id;
            request_ids_by_chunk[write.chunk_id].insert(write.request_id);
            if (write.endpoint == new_endpoint)
            {
                has_new_leader_target = true;
            }
        }
        EXPECT_TRUE(has_new_leader_target);
        const std::size_t expected_chunks =
            (content.size() + kUs2ChunkSize - 1U) / kUs2ChunkSize;
        EXPECT_EQ(request_ids_by_chunk.size(), expected_chunks);
        for (const auto &[chunk_id, ids] : request_ids_by_chunk)
        {
            EXPECT_EQ(ids.size(), 1U) << chunk_id;
        }

        const auto commits = metadata->Commits();
        ASSERT_EQ(commits.size(), 1U);
        const auto &commit = commits.front();
        ASSERT_EQ(commit.committed_chunks.size(), expected_chunks);
        std::string rebuilt;
        auto &new_leader_store =
            cluster.nodes()[new_leader->node_index].store;
        for (const auto &chunk : commit.committed_chunks)
        {
            ReadChunkRequest read_request;
            read_request.request_id = "verify-failover";
            read_request.chunk_id = chunk.identity.chunk_id;
            const auto read = new_leader_store->ReadChunk(read_request);
            ASSERT_EQ(read.status, StorageNodeStatusCode::kOk)
                << read.error_detail;
            rebuilt += read.payload;
        }
        EXPECT_EQ(rebuilt, content);
    }

    TEST(DataRaftUs2Test, RetriesWhenNoLeaderReportedInitially)
    {
        Us2Fixture fixture(false);
        auto &cluster = fixture.cluster();
        const auto leader = cluster.WaitForLeader(0);
        ASSERT_TRUE(leader.has_value());

        StatusReporter reporter(cluster.layout(),
                                cluster.nodes(),
                                fixture.monitor().client());
        std::thread starter(
            [&]()
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(200));
                reporter.Start();
            });

        const std::string object_key = "obj-no-leader";
        const std::string object_id = "obj-no-leader-id";
        const auto content = MakeBinaryPattern(1024U * 1024U, 9U);
        const auto path = fixture.MakeSourceFile("no_leader", content);

        storedemo::PgObjectTransfer transfer(
            fixture.monitor().client_ptr(),
            fixture.recording_metadata(),
            fixture.recording_storage(),
            storedemo::PgObjectTransferConfig{
                .max_route_attempts = 50,
                .max_write_attempts = 4,
                .retry_backoff = std::chrono::milliseconds(30)});
        const auto result = transfer.Upload(
            {.request_id = "us2-no-leader",
             .cluster_id = kClusterId,
             .bucket = kUs2Bucket,
             .object_key = object_key,
             .object_id = object_id,
             .source_path = path,
             .chunk_size = kUs2ChunkSize,
             .client_time_unix_ms = NowEpochMs()});
        starter.join();
        reporter.Stop();

        ASSERT_TRUE(result.ok()) << result.error_detail;
        ASSERT_TRUE(result.committed);
        EXPECT_EQ(result.write_chunk_attempts, 1U);
        EXPECT_EQ(result.write_chunk_retries, 0U);
        const auto writes = fixture.recording_storage()->writes();
        ASSERT_EQ(writes.size(), 1U);
        EXPECT_EQ(writes.front().node_id, leader->store_id);
        EXPECT_EQ(writes.front().endpoint,
                  cluster.EndpointForStore(leader->store_id));
    }

    TEST(DataRaftUs4Test, SnapshotRestartReplaysWalSuffixAndContinuesWrites)
    {
        Us1Cluster cluster(1, kClusterMaxChunkBytes, /*snapshot_log_threshold=*/3);
        ASSERT_TRUE(cluster.WaitForLeader(0).has_value());

        auto write_pg0_chunk = [&](const std::string &tag,
                                   const std::string &payload)
        {
            const auto identity = MakeChunkForPg(0, tag);
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(15);
            while (std::chrono::steady_clock::now() < deadline)
            {
                const auto leader = cluster.WaitForLeader(
                    0, std::chrono::milliseconds(2000));
                if (!leader.has_value())
                {
                    std::this_thread::sleep_for(std::chrono::milliseconds(50));
                    continue;
                }
                auto &node = cluster.nodes()[leader->node_index];
                const auto response = node.client->WriteChunk(
                    MakeWriteRequest(identity, payload, "req-" + tag, 0U));
                if (response.status == StorageNodeStatusCode::kOk &&
                    response.durable)
                {
                    return identity;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
            ADD_FAILURE() << "write did not succeed for chunk " << identity.chunk_id;
            return identity;
        };

        struct WrittenChunk
        {
            ChunkIdentity identity;
            std::string payload;
        };
        std::vector<WrittenChunk> snapshot_chunks;
        for (int i = 0; i < 3; ++i)
        {
            const std::string payload = "us4-snapshot-payload-" + std::to_string(i);
            const auto identity =
                write_pg0_chunk("us4snap" + std::to_string(i), payload);
            snapshot_chunks.push_back({identity, payload});
        }

        auto snapshot_ready = [&](const std::size_t node_index)
        {
            std::error_code ec;
            const auto root = cluster.SnapshotDir(node_index, 0);
            if (!std::filesystem::exists(root, ec))
            {
                return false;
            }
            for (const auto &entry :
                 std::filesystem::directory_iterator(root, ec))
            {
                if (entry.is_directory() &&
                    std::filesystem::exists(entry.path() / "__raft_snapshot_meta", ec))
                {
                    return true;
                }
            }
            return false;
        };
        ASSERT_TRUE(WaitUntil(
            [&]()
            {
                for (std::size_t i = 0; i < cluster.nodes().size(); ++i)
                {
                    if (!snapshot_ready(i))
                    {
                        return false;
                    }
                }
                return true;
            },
            std::chrono::milliseconds(20000)))
            << "snapshot files were not persisted on all stores";

        // 快照完成后再写 1 个块，形成必须由 WAL 后缀重放的数据。
        std::vector<WrittenChunk> suffix_chunks;
        for (int i = 0; i < 1; ++i)
        {
            const std::string payload = "us4-wal-suffix-payload-" + std::to_string(i);
            const auto identity =
                write_pg0_chunk("us4suffix" + std::to_string(i), payload);
            suffix_chunks.push_back({identity, payload});
        }
        auto all_chunks = snapshot_chunks;
        all_chunks.insert(all_chunks.end(), suffix_chunks.begin(), suffix_chunks.end());
        for (const auto &chunk : all_chunks)
        {
            ASSERT_TRUE(WaitUntil(
                [&]()
                {
                    return cluster.AllStoresHaveChunk(
                        chunk.identity.chunk_id,
                        static_cast<std::uint64_t>(chunk.payload.size()),
                        ChecksumOf(chunk.payload).value);
                },
                std::chrono::milliseconds(10000)))
                << "chunk did not replicate before restart: " << chunk.identity.chunk_id;
        }

        for (std::size_t i = 0; i < cluster.nodes().size(); ++i)
        {
            cluster.StopNode(i);
        }
        for (std::size_t i = 0; i < cluster.nodes().size(); ++i)
        {
            cluster.RestartNode(i);
        }

        const auto new_leader =
            cluster.WaitForLeader(0, std::chrono::milliseconds(15000));
        ASSERT_TRUE(new_leader.has_value());
        for (std::size_t i = 0; i < cluster.nodes().size(); ++i)
        {
            auto *sm = cluster.nodes()[i].host->StateMachineForPg(0);
            ASSERT_NE(sm, nullptr);
            ASSERT_TRUE(WaitUntil(
                [&]()
                {
                    return sm->ChunkCount() == all_chunks.size();
                },
                std::chrono::milliseconds(10000)));
            const auto boundary = sm->GetAppliedBoundary();
            ASSERT_TRUE(boundary.has_value());
            EXPECT_GT(boundary->index, 0U);
            for (const auto &chunk : all_chunks)
            {
                EXPECT_TRUE(sm->FindChunk(chunk.identity.chunk_id).has_value())
                    << chunk.identity.chunk_id;
            }
        }

        const auto recovered_status =
            cluster.nodes()[new_leader->node_index].host->NodeForPg(0)->GetStatusSnapshot();
        EXPECT_GT(recovered_status.last_applied, recovered_status.snapshot_index)
            << "restart must replay the WAL suffix after the latest snapshot";

        const std::string new_payload = "us4-after-restart-payload";
        const auto new_identity =
            write_pg0_chunk("us4after", new_payload);
        ASSERT_TRUE(WaitUntil(
            [&]()
            {
                return cluster.AllStoresHaveChunk(
                    new_identity.chunk_id,
                    static_cast<std::uint64_t>(new_payload.size()),
                    ChecksumOf(new_payload).value);
            },
            std::chrono::milliseconds(10000)));
    }

} // namespace
