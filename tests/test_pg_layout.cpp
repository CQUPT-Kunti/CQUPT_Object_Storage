#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <set>
#include <string>
#include <vector>

#include "cluster/cluster_config.h"
#include "cluster/pg_layout.h"
#include "raft/group/group_id.h"

namespace clusterdemo
{
    namespace
    {
        constexpr std::uint64_t kStorageCapacityBytes = 64ULL * 1024ULL * 1024ULL;

        ClusterTimeoutConfig MakeTimeoutConfig()
        {
            return ClusterTimeoutConfig{
                .discovery_rpc_timeout = std::chrono::milliseconds(500),
                .metadata_rpc_timeout = std::chrono::milliseconds(800),
                .storage_rpc_timeout = std::chrono::milliseconds(1200),
                .heartbeat_interval = std::chrono::milliseconds(1000),
                .registration_timeout = std::chrono::milliseconds(3000),
                .commit_deadline = std::chrono::milliseconds(5000),
                .liveness_stale_timeout = std::chrono::milliseconds(4000),
                .liveness_dead_timeout = std::chrono::milliseconds(9000),
            };
        }

        ChunkPolicyConfig MakeChunkPolicy()
        {
            return ChunkPolicyConfig{
                .chunk_size_bytes = 4ULL * 1024ULL * 1024ULL,
                .replica_count = 3,
                .minimum_successful_writes = 2,
                .checksum_algorithm = ClusterChecksumAlgorithm::kSha256,
            };
        }

        ClusterConfigGenerationRequest MakeGenerationRequest()
        {
            return ClusterConfigGenerationRequest{
                .cluster_id = "pg-layout-test-cluster",
                .base_dir = std::filesystem::temp_directory_path() /
                            "cqupt_raft_pg_layout_test",
                .bind_host = "127.0.0.1",
                .advertise_host = "",
                .view_node_count = 1,
                .metadata_node_count = 1,
                .metadata_voter_count = 1,
                .storage_node_count = 4,
                .view_port_base = 24000,
                .metadata_port_base = 24100,
                .storage_port_base = 24200,
                .default_storage_capacity_bytes = kStorageCapacityBytes,
                .chunk_policy = MakeChunkPolicy(),
                .timeouts = MakeTimeoutConfig(),
                .fixed_view_node_ids = {},
                .fixed_metadata_node_ids = {},
                .fixed_metadata_raft_ids = {},
                .fixed_storage_node_ids = {},
                .storage_capacity_overrides_bytes = {},
                .generation_seed = 42,
            };
        }

        ClusterConfig MustGenerateConfig()
        {
            const ClusterConfigGenerationResult generated =
                GenerateDeterministicClusterConfig(MakeGenerationRequest());
            EXPECT_TRUE(generated.ok()) << generated.error_detail;
            return generated.config;
        }

        bool HasIssue(const ClusterConfigValidationResult &validation,
                      const ClusterConfigIssueCode code)
        {
            for (const ClusterConfigValidationIssue &issue : validation.issues)
            {
                if (issue.code == code)
                {
                    return true;
                }
            }
            return false;
        }

        void ExpectLayoutEqual(const PgLayout &expected, const PgLayout &actual)
        {
            EXPECT_EQ(expected.cluster_id, actual.cluster_id);
            EXPECT_EQ(expected.map_epoch, actual.map_epoch);
            EXPECT_EQ(expected.pg_count, actual.pg_count);
            EXPECT_EQ(expected.hash_version, actual.hash_version);
            ASSERT_EQ(expected.groups.size(), actual.groups.size());
            for (std::size_t group_index = 0;
                 group_index < expected.groups.size();
                 ++group_index)
            {
                const PgGroupConfig &expected_group = expected.groups[group_index];
                const PgGroupConfig &actual_group = actual.groups[group_index];
                EXPECT_EQ(expected_group.pg_id, actual_group.pg_id);
                ASSERT_EQ(expected_group.members.size(), actual_group.members.size());
                for (std::size_t member_index = 0;
                     member_index < expected_group.members.size();
                     ++member_index)
                {
                    const PgMemberConfig &expected_member =
                        expected_group.members[member_index];
                    const PgMemberConfig &actual_member =
                        actual_group.members[member_index];
                    EXPECT_EQ(expected_member.store_id, actual_member.store_id);
                    EXPECT_EQ(expected_member.raft_id, actual_member.raft_id);
                    EXPECT_EQ(expected_member.data_endpoint, actual_member.data_endpoint);
                    EXPECT_EQ(expected_member.raft_address, actual_member.raft_address);
                }
            }
        }

        bool WriteTextFile(const std::filesystem::path &path,
                           const std::string &content)
        {
            std::filesystem::create_directories(path.parent_path());
            std::ofstream output(path, std::ios::binary | std::ios::trunc);
            if (!output.is_open())
            {
                return false;
            }
            output << content;
            return output.good();
        }

        TEST(pg_layout_test, stable_hash_vectors_match_contract)
        {
            struct HashVector
            {
                const char *chunk_id;
                std::uint64_t hash;
                std::uint32_t mod4;
                std::uint32_t mod8;
                std::uint32_t mod16;
            };

            const std::array<HashVector, 4> vectors = {{
                {"objA~1~0", 6772712052611240746ULL, 2, 2, 10},
                {"objA~1~1", 6772713152122868957ULL, 1, 5, 13},
                {"objA~1~2", 6772709853587984324ULL, 0, 4, 4},
                {"objB~2~0", 6273073155100141998ULL, 2, 6, 14},
            }};

            for (const HashVector &vector : vectors)
            {
                SCOPED_TRACE(vector.chunk_id);
                EXPECT_EQ(StableHash64V1(vector.chunk_id), vector.hash);

                const std::array<std::pair<std::uint32_t, std::uint32_t>, 3>
                    expected = {{{4, vector.mod4},
                                 {8, vector.mod8},
                                 {16, vector.mod16}}};
                for (const auto &[pg_count, expected_pg_id] : expected)
                {
                    std::uint32_t first = 0;
                    std::uint32_t second = 0;
                    EXPECT_EQ(ComputePgId(vector.chunk_id, pg_count, &first),
                              PgLayoutStatus::kOk);
                    EXPECT_EQ(ComputePgId(vector.chunk_id, pg_count, &second),
                              PgLayoutStatus::kOk);
                    EXPECT_EQ(first, expected_pg_id);
                    EXPECT_EQ(first, second);
                }
            }
        }

        TEST(pg_layout_test, compute_pg_id_rejects_invalid_chunk_id_and_zero_pg_count)
        {
            std::uint32_t pg_id = 77;
            EXPECT_EQ(ComputePgId("", 4, &pg_id),
                      PgLayoutStatus::kInvalidChunkId);
            EXPECT_EQ(pg_id, 77U);
            EXPECT_EQ(ComputePgId("objA~1", 4, &pg_id),
                      PgLayoutStatus::kInvalidChunkId);
            EXPECT_EQ(ComputePgId("objA~0~0", 4, &pg_id),
                      PgLayoutStatus::kInvalidChunkId);
            EXPECT_EQ(ComputePgId("objA~1~x", 4, &pg_id),
                      PgLayoutStatus::kInvalidChunkId);
            EXPECT_EQ(pg_id, 77U);

            EXPECT_EQ(ComputePgId("objA~1~0", 0, &pg_id),
                      PgLayoutStatus::kInvalidPgCount);
            EXPECT_EQ(pg_id, 77U);

            EXPECT_EQ(ComputePgId("objA~1~0", 1, &pg_id), PgLayoutStatus::kOk);
            EXPECT_EQ(pg_id, 0U);
        }

        TEST(pg_layout_test, builds_deterministic_fixed_pg_map)
        {
            const ClusterConfig config = MustGenerateConfig();
            ASSERT_EQ(config.storage_nodes.size(), 4U);
            ASSERT_TRUE(config.pg_runtime.pg_count.has_value());
            EXPECT_EQ(*config.pg_runtime.pg_count, 1U);
            ASSERT_TRUE(config.pg_runtime.hash_version.has_value());
            EXPECT_EQ(*config.pg_runtime.hash_version, 1U);
            ASSERT_TRUE(config.pg_runtime.map_epoch.has_value());
            EXPECT_EQ(*config.pg_runtime.map_epoch, 1U);
            ASSERT_TRUE(config.pg_runtime.data_raft_port_base.has_value());
            EXPECT_EQ(*config.pg_runtime.data_raft_port_base, 24204U);

            PgLayout first;
            PgLayout second;
            std::string reason = "stale";
            ASSERT_EQ(BuildFixedPgLayout(config, &first, &reason),
                      PgLayoutStatus::kOk)
                << reason;
            EXPECT_TRUE(reason.empty());
            reason = "stale";
            ASSERT_EQ(BuildFixedPgLayout(config, &second, &reason),
                      PgLayoutStatus::kOk)
                << reason;
            EXPECT_TRUE(reason.empty());
            ExpectLayoutEqual(first, second);

            EXPECT_EQ(first.cluster_id, config.cluster_id);
            EXPECT_EQ(first.map_epoch, 1U);
            EXPECT_EQ(first.pg_count, 1U);
            EXPECT_EQ(first.hash_version, kPgHashVersionV1);
            ASSERT_EQ(first.groups.size(), 1U);
            const PgGroupConfig &group = first.groups.front();
            EXPECT_EQ(group.pg_id, 0U);
            ASSERT_EQ(group.members.size(), config.chunk_policy.replica_count);

            std::set<std::string> store_ids;
            for (std::size_t index = 0; index < group.members.size(); ++index)
            {
                const PgMemberConfig &member = group.members[index];
                const StorageNodeConfig &storage = config.storage_nodes[index];
                EXPECT_EQ(member.store_id, *storage.node_id);
                EXPECT_TRUE(store_ids.insert(member.store_id).second);
                EXPECT_EQ(member.raft_id, static_cast<std::int32_t>(index) + 1);
                EXPECT_EQ(member.data_endpoint, storage.endpoint);
                EXPECT_EQ(member.raft_address,
                          "127.0.0.1:" +
                              std::to_string(24204U + static_cast<std::uint32_t>(index)));
            }
        }

        TEST(pg_layout_test, rotates_members_and_ports_across_pg_ids)
        {
            ClusterConfig config = MustGenerateConfig();
            config.pg_runtime.pg_count = 3;
            const std::uint32_t base = *config.pg_runtime.data_raft_port_base;

            PgLayout layout;
            std::string reason;
            ASSERT_EQ(BuildFixedPgLayout(config, &layout, &reason),
                      PgLayoutStatus::kOk)
                << reason;
            ASSERT_EQ(layout.groups.size(), 3U);

            const PgGroupConfig &third = layout.groups[2];
            EXPECT_EQ(third.pg_id, 2U);
            ASSERT_EQ(third.members.size(), 3U);
            const std::array<std::string, 3> expected_stores = {
                "store-3", "store-4", "store-1"};
            const std::array<std::int32_t, 3> expected_raft_ids = {3, 4, 1};
            const std::array<std::uint32_t, 3> expected_ports = {
                base + 2U * 4U + 2U,
                base + 2U * 4U + 3U,
                base + 2U * 4U + 0U};
            for (std::size_t index = 0; index < third.members.size(); ++index)
            {
                EXPECT_EQ(third.members[index].store_id, expected_stores[index]);
                EXPECT_EQ(third.members[index].raft_id, expected_raft_ids[index]);
                EXPECT_EQ(third.members[index].raft_address,
                          "127.0.0.1:" + std::to_string(expected_ports[index]));
            }
        }

        TEST(pg_layout_test, json_round_trip_preserves_layout)
        {
            ClusterConfig config = MustGenerateConfig();
            config.pg_runtime.pg_count = 3;

            PgLayout before;
            std::string reason;
            ASSERT_EQ(BuildFixedPgLayout(config, &before, &reason),
                      PgLayoutStatus::kOk)
                << reason;

            const std::filesystem::path path =
                std::filesystem::temp_directory_path() /
                "cqupt_raft_pg_layout_roundtrip.json";
            ASSERT_TRUE(WriteTextFile(path, SerializeClusterConfigToJson(config)));
            const ClusterConfigLoadResult loaded =
                LoadClusterConfigFromJsonFile(path);
            std::filesystem::remove(path);
            ASSERT_TRUE(loaded.ok()) << loaded.error_detail;
            ASSERT_TRUE(loaded.config.has_value());
            ASSERT_TRUE(loaded.config->pg_runtime.pg_count.has_value());
            EXPECT_EQ(*loaded.config->pg_runtime.pg_count, 3U);

            PgLayout after;
            ASSERT_EQ(BuildFixedPgLayout(*loaded.config, &after, &reason),
                      PgLayoutStatus::kOk)
                << reason;
            ExpectLayoutEqual(before, after);
        }

        TEST(pg_layout_test, old_json_defaults_pg_runtime_without_pg_section)
        {
            ClusterConfig legacy = MustGenerateConfig();
            legacy.pg_runtime = PgRuntimeSection{};

            const std::string json = SerializeClusterConfigToJson(legacy);
            EXPECT_EQ(json.find("pg_runtime"), std::string::npos);

            const std::filesystem::path path =
                std::filesystem::temp_directory_path() /
                "cqupt_raft_pg_layout_legacy.json";
            ASSERT_TRUE(WriteTextFile(path, json));
            const ClusterConfigLoadResult loaded =
                LoadClusterConfigFromJsonFile(path);
            std::filesystem::remove(path);
            ASSERT_TRUE(loaded.ok()) << loaded.error_detail;
            ASSERT_TRUE(loaded.config.has_value());
            EXPECT_FALSE(loaded.config->pg_runtime.pg_count.has_value());
            EXPECT_FALSE(loaded.config->pg_runtime.hash_version.has_value());
            EXPECT_FALSE(loaded.config->pg_runtime.map_epoch.has_value());
            EXPECT_FALSE(loaded.config->pg_runtime.data_raft_port_base.has_value());

            PgLayout layout;
            std::string reason;
            ASSERT_EQ(BuildFixedPgLayout(*loaded.config, &layout, &reason),
                      PgLayoutStatus::kOk)
                << reason;
            EXPECT_EQ(layout.map_epoch, 1U);
            EXPECT_EQ(layout.pg_count, 1U);
            EXPECT_EQ(layout.hash_version, kPgHashVersionV1);
            ASSERT_EQ(layout.groups.size(), 1U);
            ASSERT_EQ(layout.groups[0].members.size(), 3U);
            for (std::size_t index = 0; index < layout.groups[0].members.size(); ++index)
            {
                const PgMemberConfig &member = layout.groups[0].members[index];
                EXPECT_EQ(member.store_id,
                          "store-" + std::to_string(index + 1U));
                EXPECT_EQ(member.raft_id, static_cast<std::int32_t>(index) + 1);
                EXPECT_EQ(member.raft_address,
                          "127.0.0.1:" +
                              std::to_string(24204U + static_cast<std::uint32_t>(index)));
            }
        }

        TEST(pg_layout_test, rejects_invalid_pg_runtime_and_storage_members)
        {
            {
                ClusterConfig config = MustGenerateConfig();
                config.chunk_policy.replica_count = 5;
                const ClusterConfigValidationResult validation =
                    ValidateClusterConfig(config);
                EXPECT_TRUE(HasIssue(validation,
                                     ClusterConfigIssueCode::kInsufficientStorageNodes));
                PgLayout layout;
                std::string reason;
                EXPECT_EQ(BuildFixedPgLayout(config, &layout, &reason),
                          PgLayoutStatus::kInvalidConfig);
                EXPECT_FALSE(reason.empty());
            }
            {
                ClusterConfig config = MustGenerateConfig();
                config.pg_runtime.pg_count = 0;
                EXPECT_TRUE(HasIssue(ValidateClusterConfig(config),
                                     ClusterConfigIssueCode::kInvalidPgRuntime));
            }
            {
                ClusterConfig config = MustGenerateConfig();
                config.pg_runtime.hash_version = 2;
                EXPECT_TRUE(HasIssue(ValidateClusterConfig(config),
                                     ClusterConfigIssueCode::kInvalidPgRuntime));
            }
            {
                ClusterConfig config = MustGenerateConfig();
                config.pg_runtime.map_epoch = 0;
                EXPECT_TRUE(HasIssue(ValidateClusterConfig(config),
                                     ClusterConfigIssueCode::kInvalidPgRuntime));
            }
            {
                ClusterConfig config = MustGenerateConfig();
                config.storage_nodes[1].node_id = config.storage_nodes[0].node_id;
                EXPECT_TRUE(HasIssue(ValidateClusterConfig(config),
                                     ClusterConfigIssueCode::kDuplicateNodeId));
            }
            {
                ClusterConfig config = MustGenerateConfig();
                config.storage_nodes[0].raft_id = 2;
                config.storage_nodes[1].raft_id = 2;
                EXPECT_TRUE(HasIssue(ValidateClusterConfig(config),
                                     ClusterConfigIssueCode::kDuplicateRaftId));
            }
            {
                ClusterConfig config = MustGenerateConfig();
                config.storage_nodes[0].raft_id = 2;
                EXPECT_TRUE(HasIssue(ValidateClusterConfig(config),
                                     ClusterConfigIssueCode::kDuplicateRaftId));
            }
            {
                ClusterConfig config = MustGenerateConfig();
                config.storage_nodes[0].raft_id = 0;
                EXPECT_TRUE(HasIssue(ValidateClusterConfig(config),
                                     ClusterConfigIssueCode::kInvalidRaftId));
            }
            {
                ClusterConfig config = MustGenerateConfig();
                config.storage_nodes[1].node_id = std::nullopt;
                EXPECT_TRUE(HasIssue(ValidateClusterConfig(config),
                                     ClusterConfigIssueCode::kInvalidNodeId));
            }
            {
                ClusterConfig config = MustGenerateConfig();
                config.pg_runtime.data_raft_port_base = 24000;
                EXPECT_TRUE(HasIssue(ValidateClusterConfig(config),
                                     ClusterConfigIssueCode::kPgRaftPortConflict));
            }
            {
                ClusterConfig config = MustGenerateConfig();
                config.pg_runtime.data_raft_port_base = 65533;
                EXPECT_TRUE(HasIssue(ValidateClusterConfig(config),
                                     ClusterConfigIssueCode::kPgRaftPortConflict));
            }
        }

        TEST(pg_layout_test, pg_group_directory_names_are_valid_and_distinct)
        {
            std::set<std::string> names;
            for (const std::uint32_t pg_id : {0U, 1U, 2U, 15U})
            {
                const raftdemo::GroupId group_id{
                    raftdemo::kGroupTypeData, pg_id};
                const std::string directory_name =
                    raftdemo::GroupDirectoryName(group_id);
                EXPECT_FALSE(directory_name.empty());
                EXPECT_EQ(directory_name.find('/'), std::string::npos);
                EXPECT_EQ(directory_name.find('\\'), std::string::npos);
                EXPECT_TRUE(names.insert(directory_name).second);
            }
        }
    } // namespace
} // namespace clusterdemo
