#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>

#include "store/common/store_types.h"
#include "support/store_test_utils.h"

#define main storage_client_app_main
#include "../apps/storage_client.cpp"
#undef main

namespace
{
    std::filesystem::path WriteStorageClientConfig(
        const std::filesystem::path &root,
        const bool include_chunk_size,
        const bool include_rdma = false)
    {
        const auto config_path = root / "cluster.json";
        std::ofstream output(config_path);
        output << "{\n"
               << "  \"cluster_id\": \"storage-client-config-test\",\n"
               << "  \"view_nodes\": [\n"
               << "    {\n"
               << "      \"node_id\": \"view-1\",\n"
               << "      \"endpoint\": \"127.0.0.1:7301\",\n"
               << "      \"data_dir\": \"" << (root / "view").string() << "\"\n"
               << "    }\n"
               << "  ],\n"
               << "  \"chunk_policy\": {\n";
        if (include_chunk_size)
        {
            output << "    \"chunk_size_bytes\": 1024,\n";
        }
        output << "    \"replica_count\": 3,\n"
               << "    \"minimum_successful_writes\": 2,\n"
               << "    \"checksum_algorithm\": \"sha256\"\n"
               << "  },\n"
               << "  \"store\": {\n"
               << "    \"replica_count\": 3,\n"
               << "    \"minimum_successful_writes\": 2,\n"
               << "    \"upload_concurrency\": 4,\n"
               << "    \"download_concurrency\": 2,\n"
               << "    \"max_inflight_bytes\": 536870912,\n"
               << "    \"replica_fanout_concurrency\": 3,\n"
               << "    \"chunk_write_timeout_ms\": 61000,\n"
               << "    \"chunk_read_timeout_ms\": 62000,\n"
               << "    \"max_write_retries\": 2,\n"
               << "    \"max_transient_write_retries\": 3,\n"
               << "    \"max_transient_read_retries\": 4,\n"
               << "    \"initial_backoff_ms\": 50,\n"
               << "    \"max_backoff_ms\": 1000,\n"
               << "    \"wait_for_ready\": true";
        if (include_rdma)
        {
            output << ",\n"
                   << "    \"rdma_preferred\": true,\n"
                   << "    \"rdma_port_offset\": 1000";
        }
        output << "\n"
               << "  }\n"
               << "}\n";
        return config_path;
    }
}

TEST(StorageClientConfigTest, ProductionChunkSizeConstantIs128MiB)
{
    EXPECT_EQ(storedemo::kProductionChunkSizeBytes,
              128ULL * 1024ULL * 1024ULL);
    EXPECT_EQ(ClientConfig{}.chunk_size, storedemo::kProductionChunkSizeBytes);
}

TEST(StorageClientConfigTest,
     LoadClientConfigIgnoresChunkSizeBytesFromConfigForUploadDefault)
{
    storedemo::test::ScopedStoreTestDir temp_dir(
        "storage_client_config_ignores_chunk_size");
    const auto config_path = WriteStorageClientConfig(temp_dir.root(),
                                                      true);

    const ClientConfig config = LoadClientConfig(config_path);

    EXPECT_EQ(config.chunk_size, storedemo::kProductionChunkSizeBytes);
    EXPECT_EQ(config.replica_count, 3U);
    EXPECT_EQ(config.minimum_successful_writes, 2U);
    EXPECT_EQ(config.upload_concurrency, 4U);
    EXPECT_EQ(config.download_concurrency, 2U);
    EXPECT_EQ(config.max_inflight_bytes, 536870912ULL);
    EXPECT_EQ(config.replica_fanout_concurrency, 3U);
    EXPECT_EQ(config.chunk_write_timeout.count(), 61000);
    EXPECT_EQ(config.chunk_read_timeout.count(), 62000);
    EXPECT_EQ(config.max_write_retries, 2U);
    EXPECT_EQ(config.max_transient_write_retries, 3U);
    EXPECT_EQ(config.max_transient_read_retries, 4U);
    EXPECT_EQ(config.initial_backoff_ms, 50U);
    EXPECT_EQ(config.max_backoff_ms, 1000U);
    EXPECT_TRUE(config.transfer_wait_for_ready);
    EXPECT_FALSE(config.view_wait_for_ready);
}

TEST(StorageClientConfigTest, LoadClientConfigParsesRdmaPreferredModeAndPortOffset)
{
    storedemo::test::ScopedStoreTestDir temp_dir("storage_client_config_rdma");
    const auto config_path = WriteStorageClientConfig(temp_dir.root(),
                                                      false,
                                                      true);

    const ClientConfig config = LoadClientConfig(config_path);

    EXPECT_TRUE(config.prefer_rdma);
    EXPECT_EQ(config.rdma_port_offset, 1000U);
    const storedemo::StorageTransferClientConfig transfer_config =
        MakeStorageTransferClientConfig(config);
    EXPECT_TRUE(transfer_config.prefer_rdma);
    EXPECT_EQ(transfer_config.rdma_port_offset, 1000U);
}

TEST(StorageClientConfigTest, LoadClientConfigRejectsRdmaPortOffsetAboveUint16)
{
    storedemo::test::ScopedStoreTestDir temp_dir("storage_client_config_rdma_bad");
    const auto config_path = temp_dir.root() / "cluster.json";
    std::ofstream output(config_path);
    output << "{\n"
           << "  \"cluster_id\": \"storage-client-config-test\",\n"
           << "  \"view_nodes\": [\n"
           << "    {\n"
           << "      \"node_id\": \"view-1\",\n"
           << "      \"endpoint\": \"127.0.0.1:7301\",\n"
           << "      \"data_dir\": \"" << (temp_dir.root() / "view").string() << "\"\n"
           << "    }\n"
           << "  ],\n"
           << "  \"store\": {\n"
           << "    \"rdma_preferred\": true,\n"
           << "    \"rdma_port_offset\": 70000\n"
           << "  }\n"
           << "}\n";

    EXPECT_THROW(LoadClientConfig(config_path), ClientConfigError);
}

TEST(StorageClientConfigTest,
     LoadClientConfigWithoutChunkSizeStillUsesProductionUploadDefault)
{
    storedemo::test::ScopedStoreTestDir temp_dir(
        "storage_client_config_default_chunk_size");
    const auto config_path = WriteStorageClientConfig(temp_dir.root(),
                                                      false);

    const ClientConfig config = LoadClientConfig(config_path);

    EXPECT_EQ(config.chunk_size, storedemo::kProductionChunkSizeBytes);
}

TEST(StorageClientConfigTest,
     LoadClientConfigRejectsReplicaFanoutConcurrencyGreaterThanReplicaCount)
{
    storedemo::test::ScopedStoreTestDir temp_dir(
        "storage_client_config_invalid_fanout");
    const auto config_path = temp_dir.root() / "cluster.json";
    std::ofstream output(config_path);
    output << "{\n"
           << "  \"cluster_id\": \"storage-client-config-test\",\n"
           << "  \"view_nodes\": [\n"
           << "    {\n"
           << "      \"node_id\": \"view-1\",\n"
           << "      \"endpoint\": \"127.0.0.1:7301\",\n"
           << "      \"data_dir\": \"" << (temp_dir.root() / "view").string() << "\"\n"
           << "    }\n"
           << "  ],\n"
           << "  \"chunk_policy\": {\n"
           << "    \"replica_count\": 3,\n"
           << "    \"minimum_successful_writes\": 2,\n"
           << "    \"checksum_algorithm\": \"sha256\"\n"
           << "  },\n"
           << "  \"store\": {\n"
           << "    \"replica_count\": 3,\n"
           << "    \"minimum_successful_writes\": 2,\n"
           << "    \"upload_concurrency\": 4,\n"
           << "    \"max_inflight_bytes\": 536870912,\n"
           << "    \"replica_fanout_concurrency\": 4\n"
           << "  }\n"
           << "}\n";
    output.close();

    EXPECT_THROW(
        {
            try
            {
                static_cast<void>(LoadClientConfig(config_path));
            }
            catch (const ClientConfigError &ex)
            {
                EXPECT_NE(std::string(ex.what()).find("replica_fanout_concurrency"),
                          std::string::npos);
                throw;
            }
        },
        ClientConfigError);
}

TEST(StorageClientConfigTest, MakeChunkPolicyUsesProductionDefaultChunkSize)
{
    ParsedArgs args;
    const auto policy = MakeChunkPolicy(args);

    EXPECT_EQ(policy.chunk_size_bytes, storedemo::kProductionChunkSizeBytes);
}
