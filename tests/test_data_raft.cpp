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
#include <iterator>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "cluster/pg_layout.h"
#include "raft/core/raft_node.h"
#include "raft/group/group_id.h"
#include "store/chunk/chunk_store.h"
#include "store/chunk/local_disk_chunk_store.h"
#include "store/node/storage_node_client.h"
#include "store/node/storage_node_service.h"
#include "store/raft/data_command.h"
#include "store/raft/data_group_write_gateway.h"
#include "store/raft/data_state_machine.h"
#include "store/raft/pg_group_host.h"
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
    }

    // ---------------- US1 cluster integration helpers ----------------

    constexpr const char *kClusterId = "cluster_data_raft";
    constexpr std::uint64_t kMapEpoch = 11;
    constexpr std::uint32_t kPgCount = 2;
    constexpr std::uint32_t kReplicaCount = 3;
    constexpr std::size_t kClusterMaxChunkBytes = 64U * 1024U;

    clusterdemo::PgLayout MakeClusterLayout(const std::vector<int> &ports)
    {
        clusterdemo::PgLayout layout;
        layout.cluster_id = kClusterId;
        layout.map_epoch = kMapEpoch;
        layout.pg_count = kPgCount;
        layout.hash_version = clusterdemo::kPgHashVersionV1;
        for (std::uint32_t pg_id = 0; pg_id < kPgCount; ++pg_id)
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
                        std::to_string(ports[6U + store_index]),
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
            client_ = std::make_unique<viewdemo::ViewNodeClient>(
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

    private:
        viewdemo::ViewNodeServiceImpl service_;
        std::unique_ptr<grpc::Server> server_;
        int selected_port_{0};
        std::string endpoint_;
        std::unique_ptr<viewdemo::ViewNodeClient> client_;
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
        Us1Cluster()
        {
            const auto ports = ReserveLoopbackPorts(9);
            if (ports.size() != 9U)
            {
                throw std::runtime_error("failed to reserve loopback ports");
            }
            layout_ = MakeClusterLayout(ports);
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
                auto &node = nodes_[i];
                node.host = std::make_unique<PgGroupHost>(PgGroupHostOptions{
                    .layout = layout_,
                    .local_store_id = node.store_id,
                    .data_root = std::filesystem::path(
                        base_dir_ + "/node-" + std::to_string(i) + "/raft"),
                    .chunk_store = node.store,
                    .max_chunk_bytes = kClusterMaxChunkBytes,
                    .snapshot_log_threshold = 100,
                    .heartbeat_interval = std::chrono::milliseconds(50),
                    .election_timeout_min = std::chrono::milliseconds(200),
                    .election_timeout_max = std::chrono::milliseconds(400),
                    .rpc_deadline = std::chrono::milliseconds(300),
                });
                const auto start_result = node.host->Start();
                if (start_result.created_groups != kPgCount ||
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
                    kClusterMaxChunkBytes);
                node.service = std::make_unique<StorageNodeService>(
                    node.store,
                    node.store_id,
                    nullptr,
                    node.gateway);
            }

            // grpc 服务在网关与 host 就绪后启动（axis: leader hint 依赖 layout data_endpoint）。
            for (std::size_t i = 0; i < nodes_.size(); ++i)
            {
                auto &node = nodes_[i];
                const auto endpoint = EndpointForStore(node.store_id);
                grpc::ServerBuilder builder;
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
        }

        ~Us1Cluster()
        {
            for (auto &node : nodes_)
            {
                if (node.host != nullptr)
                {
                    node.host->Stop();
                }
                if (node.server != nullptr)
                {
                    node.server->Shutdown();
                    node.server->Wait();
                    node.server.reset();
                }
            }
        }

        clusterdemo::PgLayout &layout() { return layout_; }
        std::vector<ClusterNode> &nodes() { return nodes_; }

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
        clusterdemo::PgLayout layout_;
        std::string base_dir_;
        std::vector<ClusterNode> nodes_;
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
        for (std::size_t i = 0; i < nodes.size(); ++i)
        {
            const auto store_id = nodes[i].store_id;
            std::int32_t raft_id = 0;
            for (const auto &group : layout.groups)
            {
                for (const auto &member : group.members)
                {
                    if (member.store_id == store_id)
                    {
                        raft_id = member.raft_id;
                        break;
                    }
                }
            }
            std::uint64_t sequence = 0;
            for (const auto &status : nodes[i].host->LocalStatuses())
            {
                const auto role = ToClientPgRole(status.role);
                if (role == viewdemo::PgGroupRole::kUnspecified)
                {
                    continue;
                }
                viewdemo::ReportGroupStatusRequest report_request;
                report_request.request_id =
                    "report-" + store_id + "-" +
                    std::to_string(sequence);
                report_request.report = viewdemo::PgGroupStatusReport{
                    .cluster_id = kClusterId,
                    .store_id = store_id,
                    .raft_id = raft_id,
                    .incarnation_id = "inc-" + store_id,
                    .sequence = sequence++,
                    .pg_id = status.pg_id,
                    .role = role,
                    .term = status.term,
                    .leader_store_id = FindLeaderStoreId(
                        layout, status.pg_id, status.leader_id),
                    .leader_raft_id =
                        static_cast<std::int32_t>(status.leader_id),
                    .observed_at_unix_ms = 1000};
                const auto report_result =
                    monitor.client().ReportGroupStatus(report_request);
                ASSERT_TRUE(report_result.transport_ok())
                    << report_result.rpc.grpc_error_message;
                ASSERT_TRUE(report_result.result.ok())
                    << report_result.result.summary.message;
            }
        }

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
} // namespace
