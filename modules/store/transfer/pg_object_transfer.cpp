#include "store/transfer/pg_object_transfer.h"

#include "cluster/pg_layout.h"
#include "store/transfer/metadata_transfer_client.h"
#include "store/transfer/storage_transfer_client.h"
#include "view/pg_route_resolver.h"
#include "view/view_client.h"

#include <algorithm>
#include <chrono>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <thread>
#include <unordered_set>
#include <utility>

namespace storedemo
{
    namespace
    {
        constexpr std::uint32_t kPgManifestVersionV2 = 1U;

        std::uint64_t NowUnixMs()
        {
            return static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch())
                    .count());
        }

        void SleepBackoff(const std::chrono::milliseconds backoff)
        {
            if (backoff.count() > 0)
            {
                std::this_thread::sleep_for(backoff);
            }
        }

        ObjectTransferStatusCode MapViewStatus(
            const viewdemo::ViewRegistryStatusCode status)
        {
            switch (status)
            {
            case viewdemo::ViewRegistryStatusCode::kOk:
            case viewdemo::ViewRegistryStatusCode::kIdempotentReplay:
                return ObjectTransferStatusCode::kOk;
            case viewdemo::ViewRegistryStatusCode::kInvalidArgument:
                return ObjectTransferStatusCode::kInvalidArgument;
            case viewdemo::ViewRegistryStatusCode::kNotFound:
                return ObjectTransferStatusCode::kNotFound;
            case viewdemo::ViewRegistryStatusCode::kTimeout:
                return ObjectTransferStatusCode::kTimeout;
            default:
                return ObjectTransferStatusCode::kDiscoveryUnavailable;
            }
        }

        ObjectTransferStatusCode MapMetadataStatus(
            const MetadataTransferStatusCode status)
        {
            switch (status)
            {
            case MetadataTransferStatusCode::kOk:
            case MetadataTransferStatusCode::kIdempotentReplay:
                return ObjectTransferStatusCode::kOk;
            case MetadataTransferStatusCode::kInvalidArgument:
                return ObjectTransferStatusCode::kInvalidArgument;
            case MetadataTransferStatusCode::kNotFound:
                return ObjectTransferStatusCode::kNotFound;
            case MetadataTransferStatusCode::kNotLeader:
                return ObjectTransferStatusCode::kMetadataNotLeader;
            case MetadataTransferStatusCode::kTimeout:
                return ObjectTransferStatusCode::kTimeout;
            case MetadataTransferStatusCode::kUnsupported:
                return ObjectTransferStatusCode::kUnsupported;
            case MetadataTransferStatusCode::kIdempotencyConflict:
            case MetadataTransferStatusCode::kStateConflict:
                return ObjectTransferStatusCode::kConflict;
            case MetadataTransferStatusCode::kObjectNotVisible:
                return ObjectTransferStatusCode::kNotFound;
            case MetadataTransferStatusCode::kServiceUnavailable:
            case MetadataTransferStatusCode::kOverloaded:
            case MetadataTransferStatusCode::kQuorumUnavailable:
                return ObjectTransferStatusCode::kMetadataRejected;
            case MetadataTransferStatusCode::kInternalError:
            default:
                return ObjectTransferStatusCode::kInternalError;
            }
        }

        void AppendMetadataDiagnostics(
            const std::vector<MetadataTransferDiagnostic> &metadata_diagnostics,
            std::vector<ObjectTransferDiagnostic> *diagnostics)
        {
            for (const auto &item : metadata_diagnostics)
            {
                ObjectTransferDiagnostic diagnostic;
                diagnostic.status = MapMetadataStatus(item.status);
                diagnostic.message = item.message;
                diagnostic.request_id = item.request_id;
                diagnostic.endpoint = item.endpoint;
                diagnostic.retryable = item.retryable;
                diagnostics->push_back(std::move(diagnostic));
            }
        }

        void FailUpload(PgUploadResult *result,
                        const ObjectTransferStatusCode status,
                        std::string detail,
                        const std::uint32_t chunk_index = 0,
                        const std::uint64_t offset = 0,
                        const ChunkId &chunk_id = {},
                        const std::string &endpoint = {},
                        const bool retryable = false)
        {
            result->status = status;
            result->error_detail = detail;
            result->session.stage = ObjectTransferStage::kFailed;

            TransferFailureSummary failure;
            failure.status = status;
            failure.error_detail = result->error_detail;
            failure.endpoint = endpoint;
            failure.chunk_id = chunk_id;
            failure.chunk_index = chunk_index;
            failure.offset = offset;
            failure.retryable = retryable;
            result->session.failure = failure;

            ObjectTransferDiagnostic diagnostic;
            diagnostic.status = status;
            diagnostic.message = result->error_detail;
            diagnostic.request_id = result->session.request_id;
            diagnostic.endpoint = endpoint;
            diagnostic.chunk_id = chunk_id;
            diagnostic.chunk_index = chunk_index;
            diagnostic.offset = offset;
            diagnostic.retryable = retryable;
            result->diagnostics.push_back(std::move(diagnostic));
        }

        void FailDownload(PgDownloadResult *result,
                          const ObjectTransferStatusCode status,
                          std::string detail,
                          const std::uint32_t chunk_index = 0,
                          const std::uint64_t offset = 0,
                          const ChunkId &chunk_id = {},
                          const std::string &endpoint = {},
                          const bool retryable = false)
        {
            result->status = status;
            result->error_detail = detail;
            result->session.stage = ObjectTransferStage::kFailed;

            TransferFailureSummary failure;
            failure.status = status;
            failure.error_detail = result->error_detail;
            failure.endpoint = endpoint;
            failure.chunk_id = chunk_id;
            failure.chunk_index = chunk_index;
            failure.offset = offset;
            failure.retryable = retryable;
            result->session.failure = failure;

            ObjectTransferDiagnostic diagnostic;
            diagnostic.status = status;
            diagnostic.message = result->error_detail;
            diagnostic.request_id = result->session.request_id;
            diagnostic.endpoint = endpoint;
            diagnostic.chunk_id = chunk_id;
            diagnostic.chunk_index = chunk_index;
            diagnostic.offset = offset;
            diagnostic.retryable = retryable;
            result->diagnostics.push_back(std::move(diagnostic));
        }

        bool ValidateDownloadRequest(const PgDownloadRequest &request,
                                     std::string *error_detail)
        {
            if (request.request_id.empty() || request.cluster_id.empty() ||
                request.bucket.empty() || request.object_key.empty() ||
                request.destination_path.empty())
            {
                *error_detail =
                    "request_id/cluster_id/bucket/object_key/destination_path must not be empty";
                return false;
            }
            return true;
        }

        bool IsSha256HexValue(const std::string &value)
        {
            if (value.size() != 64U)
            {
                return false;
            }
            for (const char c : value)
            {
                const bool hex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') ||
                                 (c >= 'A' && c <= 'F');
                if (!hex)
                {
                    return false;
                }
            }
            return true;
        }

        // COMMITTED 清单必须是 PG 单格式（manifest_version=1）且结构自洽。
        bool ValidateCommittedManifest(const TransferCommittedManifest &manifest,
                                       const viewdemo::PgLayoutInfo &layout,
                                       std::string *error_detail)
        {
            auto fail = [error_detail](std::string message)
            {
                *error_detail = std::move(message);
                return false;
            };
            if (!manifest.manifest_version.has_value() ||
                *manifest.manifest_version != kPgManifestVersionV2)
            {
                return fail("manifest_version must be 1");
            }
            if (!manifest.chunk_size.has_value() || *manifest.chunk_size == 0)
            {
                return fail("chunk_size must be greater than zero");
            }
            if (!manifest.hash_version.has_value() ||
                *manifest.hash_version != layout.hash_version)
            {
                return fail("hash_version does not match current layout");
            }
            if (!manifest.map_epoch.has_value() || *manifest.map_epoch == 0)
            {
                return fail("map_epoch must be >= 1");
            }

            const auto size = manifest.object_checksum.size;
            if (size == 0 && !manifest.chunks.empty())
            {
                return fail("empty object must not carry chunks");
            }
            if (size > 0 && manifest.chunks.empty())
            {
                return fail("non-empty object must carry chunks");
            }

            uint64_t expected_offset = 0;
            std::unordered_set<std::string> seen_chunk_ids;
            for (std::size_t index = 0; index < manifest.chunks.size(); ++index)
            {
                const auto &chunk = manifest.chunks[index];
                if (chunk.size == 0)
                {
                    return fail("chunk size must be greater than zero");
                }
                if (chunk.identity.offset != expected_offset)
                {
                    return fail("chunk offsets must be contiguous from zero");
                }
                if (chunk.identity.offset > size ||
                    chunk.size > size - chunk.identity.offset)
                {
                    return fail("chunk exceeds object size");
                }
                if (chunk.identity.object_id != manifest.object_id ||
                    chunk.identity.version != manifest.version ||
                    chunk.identity.chunk_index != static_cast<std::uint32_t>(index))
                {
                    return fail("chunk identity does not match object manifest");
                }
                if (!chunk.pg_id.has_value())
                {
                    return fail("chunk pg_id is required");
                }
                if (!IsSha256HexValue(chunk.checksum.value))
                {
                    return fail("chunk checksum must be a 64-char SHA256 hex");
                }
                if (!seen_chunk_ids.insert(chunk.identity.chunk_id).second)
                {
                    return fail("duplicate chunk_id");
                }
                expected_offset += chunk.size;
            }
            if (expected_offset != size)
            {
                return fail("chunk sizes must sum to object size");
            }
            return true;
        }

        std::string SelectMetadataEndpoint(const viewdemo::ClusterViewSnapshot &snapshot)
        {
            if (snapshot.leader_hint.has_value() &&
                !snapshot.leader_hint->endpoint.empty())
            {
                return snapshot.leader_hint->endpoint;
            }
            for (const auto &node : snapshot.metadata_nodes)
            {
                if (!node.control_plane_endpoint.empty())
                {
                    return node.control_plane_endpoint;
                }
                if (!node.endpoint.empty())
                {
                    return node.endpoint;
                }
            }
            return {};
        }

        struct MetadataClientSelection
        {
            std::shared_ptr<MetadataTransferClient> client;
            ObjectTransferStatusCode status{ObjectTransferStatusCode::kOk};
            std::string error_detail;
        };

        MetadataClientSelection ResolveMetadataClient(
            viewdemo::ViewNodeClient &view_client,
            const std::shared_ptr<MetadataTransferClient> &seed,
            const std::string &request_id,
            const std::string &cluster_id,
            std::vector<ObjectTransferDiagnostic> *diagnostics)
        {
            MetadataClientSelection selection;
            if (!cluster_id.empty())
            {
                const auto call = view_client.GetClusterView(
                    viewdemo::GetClusterViewRequest{
                        .request_id = request_id,
                        .cluster_id = cluster_id,
                        .include_dead_nodes = false,
                        .include_warnings = false});
                if (call.transport_ok() && call.result.ok())
                {
                    const auto endpoint =
                        SelectMetadataEndpoint(call.result.snapshot);
                    if (!endpoint.empty())
                    {
                        if (seed != nullptr &&
                            seed->target_endpoint() == endpoint)
                        {
                            selection.client = seed;
                            return selection;
                        }
                        MetadataTransferClientConfig config;
                        if (seed != nullptr)
                        {
                            config = seed->config();
                        }
                        selection.client =
                            CreateGrpcMetadataTransferClient(endpoint,
                                                             std::move(config));
                        return selection;
                    }
                }
                ObjectTransferDiagnostic diagnostic;
                diagnostic.status =
                    ObjectTransferStatusCode::kDiscoveryUnavailable;
                diagnostic.message =
                    call.transport_ok()
                        ? "ViewNode GetClusterView returned no usable metadata endpoint: " +
                              call.result.summary.message
                        : "ViewNode GetClusterView RPC failed: " +
                              call.rpc.grpc_error_message;
                diagnostic.request_id = request_id;
                diagnostic.retryable = true;
                diagnostics->push_back(std::move(diagnostic));
            }

            if (seed != nullptr)
            {
                selection.client = seed;
                return selection;
            }
            selection.status = ObjectTransferStatusCode::kDiscoveryUnavailable;
            selection.error_detail =
                "no metadata client available and ViewNode GetClusterView "
                "returned no usable metadata endpoint";
            return selection;
        }

        bool ValidateUploadRequest(const PgUploadRequest &request,
                                   std::string *error_detail)
        {
            if (request.request_id.empty() || request.cluster_id.empty() ||
                request.bucket.empty() || request.object_key.empty() ||
                request.object_id.empty() || request.source_path.empty())
            {
                *error_detail =
                    "request_id/cluster_id/bucket/object_key/object_id/source_path must not be empty";
                return false;
            }
            if (request.chunk_size == 0)
            {
                *error_detail = "chunk_size must be greater than zero";
                return false;
            }
            std::error_code ec;
            if (!std::filesystem::exists(request.source_path, ec) || ec)
            {
                *error_detail = "source_path does not exist: " +
                                request.source_path.string();
                return false;
            }
            if (!std::filesystem::is_regular_file(request.source_path, ec) || ec)
            {
                *error_detail = "source_path is not a regular file: " +
                                request.source_path.string();
                return false;
            }
            return true;
        }

        // 按 chunk_size 顺序读取源文件，计算每块摘要与对象级流式 SHA256；
        // 任意时刻只持有一个 chunk 的 payload。
        bool PrepareChunks(const PgUploadRequest &request,
                           PgUploadResult *result,
                           TransferObjectChecksumFacts *object_checksum)
        {
            std::ifstream input(request.source_path, std::ios::binary);
            if (!input.is_open())
            {
                FailUpload(result,
                           ObjectTransferStatusCode::kIoError,
                           "failed to open source file: " +
                               request.source_path.string());
                return false;
            }

            auto checksum_state = CreateTransferChecksumState();
            checksum_state->Reset();

            const std::size_t chunk_bytes = static_cast<std::size_t>(
                std::min<std::uint64_t>(
                    request.chunk_size,
                    static_cast<std::uint64_t>(
                        std::numeric_limits<std::size_t>::max())));
            std::string buffer(chunk_bytes, '\0');
            std::uint64_t offset = 0;
            std::uint32_t chunk_index = 0;

            while (input.good())
            {
                input.read(buffer.data(),
                           static_cast<std::streamsize>(chunk_bytes));
                const auto got = input.gcount();
                if (got <= 0)
                {
                    break;
                }

                const std::string payload(buffer.data(),
                                          static_cast<std::size_t>(got));
                const auto update = checksum_state->Append(
                    {.chunk_index = chunk_index,
                     .offset = offset,
                     .payload = payload});
                if (!update.ok())
                {
                    FailUpload(result,
                               ObjectTransferStatusCode::kInternalError,
                               "failed to compute chunk checksum: " +
                                   update.error_detail,
                               chunk_index,
                               offset);
                    return false;
                }

                result->prepared_chunks.push_back(
                    {.chunk_index = chunk_index,
                     .offset = offset,
                     .size = static_cast<std::uint64_t>(got),
                     .checksum = update.chunk_checksum});
                offset += static_cast<std::uint64_t>(got);
                ++chunk_index;
            }
            if (input.bad())
            {
                FailUpload(result,
                           ObjectTransferStatusCode::kIoError,
                           "failed while reading source file: " +
                               request.source_path.string(),
                           chunk_index,
                           offset);
                return false;
            }

            const auto finalize = checksum_state->Finalize();
            if (!finalize.ok())
            {
                FailUpload(result,
                           ObjectTransferStatusCode::kInternalError,
                           "failed to finalize object checksum: " +
                               finalize.error_detail);
                return false;
            }

            *object_checksum = finalize.object_checksum;
            object_checksum->size = offset;
            if (!request.etag.empty())
            {
                object_checksum->etag = request.etag;
            }

            result->session.total_bytes = offset;
            result->session.total_chunks =
                static_cast<std::uint32_t>(result->prepared_chunks.size());
            return true;
        }
    } // namespace

    PgObjectTransfer::PgObjectTransfer(
        std::shared_ptr<viewdemo::ViewNodeClient> view_client,
        std::shared_ptr<MetadataTransferClient> metadata_client,
        std::shared_ptr<StorageTransferClient> storage_client,
        PgObjectTransferConfig config)
        : view_client_(std::move(view_client)),
          metadata_client_(std::move(metadata_client)),
          storage_client_(std::move(storage_client)),
          config_(config)
    {
        if (view_client_ == nullptr)
        {
            throw std::invalid_argument(
                "PgObjectTransfer requires a non-null view_client");
        }
        if (storage_client_ == nullptr)
        {
            throw std::invalid_argument(
                "PgObjectTransfer requires a non-null storage_client");
        }
    }

    PgUploadResult PgObjectTransfer::Upload(const PgUploadRequest &request) const
    {
        PgUploadResult result;
        auto &session = result.session;
        session.direction = ObjectTransferDirection::kUpload;
        session.stage = ObjectTransferStage::kPreparing;
        session.request_id = request.request_id;
        session.cluster_id = request.cluster_id;
        session.bucket = request.bucket;
        session.object_key = request.object_key;
        session.object_id = request.object_id;
        session.source_path = request.source_path;
        session.chunk_size = request.chunk_size;
        session.concurrency = 1;

        std::string validation_error;
        if (!ValidateUploadRequest(request, &validation_error))
        {
            const bool missing = validation_error.rfind(
                                     "source_path does not exist", 0) == 0;
            FailUpload(&result,
                       missing ? ObjectTransferStatusCode::kNotFound
                               : ObjectTransferStatusCode::kInvalidArgument,
                       validation_error);
            return result;
        }

        // 1. 布局。
        const auto layout_call = view_client_->GetLayout(
            viewdemo::GetLayoutRequest{.request_id = request.request_id,
                                       .cluster_id = request.cluster_id});
        if (!layout_call.transport_ok() || !layout_call.result.ok())
        {
            FailUpload(&result,
                       layout_call.transport_ok()
                           ? MapViewStatus(layout_call.result.summary.status)
                           : ObjectTransferStatusCode::kDiscoveryUnavailable,
                       layout_call.transport_ok()
                           ? "GetLayout failed: " +
                                 layout_call.result.summary.message
                           : "GetLayout RPC failed: " +
                                 layout_call.rpc.grpc_error_message);
            return result;
        }
        const auto layout = layout_call.result.layout;
        if (layout.pg_count == 0 ||
            layout.hash_version != clusterdemo::kPgHashVersionV1 ||
            (!layout.cluster_id.empty() &&
             layout.cluster_id != request.cluster_id))
        {
            FailUpload(&result,
                       ObjectTransferStatusCode::kInvalidArgument,
                       "layout is invalid: hash_version/pg_count/cluster_id");
            return result;
        }

        // 2. 源文件分块摘要与对象摘要（bounded 单块读取）。
        TransferObjectChecksumFacts object_checksum;
        if (!PrepareChunks(request, &result, &object_checksum))
        {
            return result;
        }

        // 3. 发现 Metadata 并创建 PENDING 对象。
        session.stage = ObjectTransferStage::kDiscoveringMetadata;
        const auto metadata_selection = ResolveMetadataClient(
            *view_client_,
            metadata_client_,
            request.request_id,
            request.cluster_id,
            &result.diagnostics);
        if (metadata_selection.client == nullptr)
        {
            FailUpload(&result,
                       metadata_selection.status,
                       metadata_selection.error_detail);
            return result;
        }
        const auto &metadata_client = metadata_selection.client;

        session.stage = ObjectTransferStage::kPlanningWrite;
        const auto plan_call = metadata_client->CreateWritePlan(
            {.request_id = request.request_id,
             .bucket = request.bucket,
             .object_key = request.object_key,
             .object_id = request.object_id,
             .expected_object_checksum = object_checksum,
             .chunk_size = request.chunk_size,
             .client_time_unix_ms = request.client_time_unix_ms});
        AppendMetadataDiagnostics(plan_call.result.diagnostics,
                                  &result.diagnostics);
        if (!plan_call.transport_ok() || !plan_call.result.ok() ||
            !plan_call.result.write_plan.has_value())
        {
            FailUpload(&result,
                       MapMetadataStatus(plan_call.result.summary.status),
                       plan_call.transport_ok()
                           ? "Metadata CreateWritePlan failed: " +
                                 plan_call.result.summary.message
                           : "Metadata CreateWritePlan RPC failed: " +
                                 plan_call.rpc.grpc_error_message);
            return result;
        }
        const auto &write_plan = *plan_call.result.write_plan;
        const std::string object_id = write_plan.object_id.empty()
                                          ? request.object_id
                                          : write_plan.object_id;
        const std::uint64_t version = write_plan.version;
        if (object_id.empty() || version == 0)
        {
            FailUpload(&result,
                       ObjectTransferStatusCode::kMetadataRejected,
                       "Metadata CreateWritePlan did not return a usable "
                       "object_id/version");
            return result;
        }
        session.object_id = object_id;
        session.version = version;

        // 4. 逐块单发写入 PG Leader。
        session.stage = ObjectTransferStage::kUploadingChunks;
        std::ifstream input(request.source_path, std::ios::binary);
        if (!input.is_open())
        {
            FailUpload(&result,
                       ObjectTransferStatusCode::kIoError,
                       "failed to reopen source file: " +
                           request.source_path.string());
            return result;
        }

        const std::uint32_t max_route_attempts =
            std::max<std::uint32_t>(1U, config_.max_route_attempts);
        const std::uint32_t max_write_attempts =
            std::max<std::uint32_t>(1U, config_.max_write_attempts);

        for (const auto &prepared_chunk : result.prepared_chunks)
        {
            const auto chunk_index = prepared_chunk.chunk_index;
            const auto offset = prepared_chunk.offset;

            ChunkIdentity identity;
            identity.object_id = object_id;
            identity.version = version;
            identity.chunk_index = chunk_index;
            identity.offset = offset;
            std::string identity_error;
            if (MakeChunkId(object_id,
                            version,
                            chunk_index,
                            &identity.chunk_id,
                            &identity_error) != StorageNodeStatusCode::kOk)
            {
                FailUpload(&result,
                           ObjectTransferStatusCode::kInvalidArgument,
                           "failed to build chunk identity: " + identity_error,
                           chunk_index,
                           offset);
                return result;
            }

            std::uint32_t pg_id = 0;
            if (clusterdemo::ComputePgId(identity.chunk_id,
                                         layout.pg_count,
                                         &pg_id) !=
                clusterdemo::PgLayoutStatus::kOk)
            {
                FailUpload(&result,
                           ObjectTransferStatusCode::kInvalidArgument,
                           "ComputePgId failed for chunk_id",
                           chunk_index,
                           offset,
                           identity.chunk_id);
                return result;
            }

            input.clear();
            input.seekg(static_cast<std::streamoff>(offset), std::ios::beg);
            std::string payload(static_cast<std::size_t>(prepared_chunk.size),
                               '\0');
            input.read(payload.data(),
                       static_cast<std::streamsize>(payload.size()));
            if (!input.good() &&
                input.gcount() !=
                    static_cast<std::streamsize>(payload.size()))
            {
                FailUpload(&result,
                           ObjectTransferStatusCode::kIoError,
                           "failed to read chunk payload from source file",
                           chunk_index,
                           offset,
                           identity.chunk_id);
                return result;
            }

            const std::string chunk_request_id =
                request.request_id + "/chunk/" + std::to_string(chunk_index);

            StorageTransferTarget target;
            viewdemo::PgRouteTarget current_route;
            bool have_target = false;
            bool confirmed = false;
            std::uint32_t route_attempts = 0;
            std::uint32_t write_calls = 0;
            std::uint32_t same_target_retries = 0;
            StorageTransferWriteResult last_write;

            while (true)
            {
                if (!have_target)
                {
                    if (route_attempts >= max_route_attempts)
                    {
                        FailUpload(
                            &result,
                            ObjectTransferStatusCode::kDiscoveryUnavailable,
                            "failed to resolve PG leader after route attempts",
                            chunk_index,
                            offset,
                            identity.chunk_id,
                            target.endpoint,
                            true);
                        return result;
                    }
                    ++route_attempts;
                    const auto route = viewdemo::ResolveRouteByChunkId(
                        *view_client_,
                        request.cluster_id,
                        identity.chunk_id,
                        layout);
                    if (route.status == viewdemo::PgResolveStatus::kOk)
                    {
                        current_route = route.target;
                        target.node_id = route.target.store_id;
                        target.endpoint = route.target.data_endpoint;
                        have_target = true;
                        same_target_retries = 0;
                    }
                    else if (route.status ==
                                 viewdemo::PgResolveStatus::kNoLeader ||
                             route.status ==
                                 viewdemo::PgResolveStatus::kTransportError)
                    {
                        SleepBackoff(config_.retry_backoff);
                        continue;
                    }
                    else
                    {
                        FailUpload(&result,
                                   ObjectTransferStatusCode::kDiscoveryUnavailable,
                                   "route resolution failed: " + route.message,
                                   chunk_index,
                                   offset,
                                   identity.chunk_id);
                        return result;
                    }
                }

                if (write_calls >= max_write_attempts)
                {
                    FailUpload(&result,
                               ObjectTransferStatusCode::kTimeout,
                               "WriteChunk attempts exhausted; last_status=" +
                                   std::string(ToString(last_write.status)) +
                                   " " + last_write.error_detail,
                               chunk_index,
                               offset,
                               identity.chunk_id,
                               target.endpoint,
                               true);
                    return result;
                }

                StorageTransferWriteRequest write_request;
                write_request.request_id = chunk_request_id;
                write_request.target = target;
                write_request.identity = identity;
                write_request.offset = offset;
                write_request.expected_size = prepared_chunk.size;
                write_request.expected_checksum = prepared_chunk.checksum;
                write_request.pg_id = pg_id;
                write_request.payload = payload;

                if (write_calls > 0)
                {
                    ++result.write_chunk_retries;
                }
                ++write_calls;
                ++result.write_chunk_attempts;
                last_write = storage_client_->WriteChunk(write_request);

                if (last_write.ok() && last_write.durable)
                {
                    confirmed = true;
                    break;
                }
                if (last_write.ok())
                {
                    FailUpload(&result,
                               ObjectTransferStatusCode::kStorageRejected,
                               "WriteChunk returned non-durable success",
                               chunk_index,
                               offset,
                               identity.chunk_id,
                               target.endpoint);
                    return result;
                }

                if (last_write.status == StorageNodeStatusCode::kNotLeader)
                {
                    bool hint_matched = false;
                    if (!last_write.leader_store_id.empty() ||
                        !last_write.leader_endpoint.empty())
                    {
                        for (const auto &member : current_route.members)
                        {
                            const bool store_matches =
                                last_write.leader_store_id.empty() ||
                                member.store_id == last_write.leader_store_id;
                            const bool endpoint_matches =
                                last_write.leader_endpoint.empty() ||
                                member.data_endpoint ==
                                    last_write.leader_endpoint;
                            if (store_matches && endpoint_matches)
                            {
                                target.node_id = member.store_id;
                                target.endpoint = member.data_endpoint;
                                hint_matched = true;
                                break;
                            }
                        }
                    }
                    if (hint_matched)
                    {
                        have_target = true;
                    }
                    else
                    {
                        have_target = false;
                        target = {};
                        SleepBackoff(config_.retry_backoff);
                    }
                    continue;
                }

                if (IsRetriableStatus(last_write.status))
                {
                    SleepBackoff(config_.retry_backoff);
                    if (same_target_retries < 1U)
                    {
                        ++same_target_retries;
                    }
                    else
                    {
                        same_target_retries = 0;
                        have_target = false;
                        target = {};
                    }
                    continue;
                }

                FailUpload(
                    &result,
                    last_write.status ==
                            StorageNodeStatusCode::kChecksumMismatch
                        ? ObjectTransferStatusCode::kChecksumMismatch
                        : ObjectTransferStatusCode::kStorageRejected,
                    "WriteChunk rejected: " + last_write.error_detail,
                    chunk_index,
                    offset,
                    identity.chunk_id,
                    target.endpoint);
                return result;
            }

            if (!confirmed)
            {
                FailUpload(&result,
                           ObjectTransferStatusCode::kInternalError,
                           "chunk write loop ended without confirmation",
                           chunk_index,
                           offset,
                           identity.chunk_id);
                return result;
            }

            TransferCommittedChunk committed_chunk;
            committed_chunk.identity = identity;
            committed_chunk.size = prepared_chunk.size;
            committed_chunk.checksum = prepared_chunk.checksum;
            committed_chunk.pg_id = pg_id;
            result.committed_chunks.push_back(std::move(committed_chunk));

            session.bytes_completed += prepared_chunk.size;
            session.chunks_completed += 1;
        }

        std::sort(result.committed_chunks.begin(),
                  result.committed_chunks.end(),
                  [](const TransferCommittedChunk &lhs,
                     const TransferCommittedChunk &rhs)
                  {
                      return lhs.identity.chunk_index <
                             rhs.identity.chunk_index;
                  });

        // 5. 组装 v2 清单并只调用一次 CommitObject。
        TransferCommittedManifest manifest;
        manifest.bucket = request.bucket;
        manifest.object_key = request.object_key;
        manifest.object_id = object_id;
        manifest.version = version;
        manifest.object_checksum = object_checksum;
        manifest.chunks = result.committed_chunks;
        manifest.committed_at_unix_ms = NowUnixMs();
        manifest.manifest_version = kPgManifestVersionV2;
        manifest.chunk_size = request.chunk_size;
        manifest.hash_version = layout.hash_version;
        manifest.map_epoch = layout.map_epoch;

        session.stage = ObjectTransferStage::kCommittingObject;
        session.metadata_commit_attempted = true;
        result.commit_attempted = true;
        result.commit_attempts = 1;

        const auto commit_call = metadata_client->CommitObject(
            {.request_id = request.request_id + "/commit",
             .bucket = request.bucket,
             .object_key = request.object_key,
             .object_id = object_id,
             .version = version,
             .object_checksum = object_checksum,
             .committed_chunks = manifest.chunks,
             .client_time_unix_ms = request.client_time_unix_ms,
             .manifest_version = manifest.manifest_version,
             .chunk_size = manifest.chunk_size,
             .hash_version = manifest.hash_version,
             .map_epoch = manifest.map_epoch});
        AppendMetadataDiagnostics(commit_call.result.diagnostics,
                                  &result.diagnostics);

        const bool commit_visible =
            commit_call.result.committed ||
            commit_call.result.visible_for_read ||
            commit_call.result.idempotent;
        if (!commit_call.transport_ok() || !commit_call.result.ok() ||
            !commit_visible)
        {
            FailUpload(&result,
                       MapMetadataStatus(commit_call.result.summary.status),
                       commit_call.result.ok()
                           ? "CommitObject did not confirm committed visibility"
                           : (commit_call.transport_ok()
                                  ? "Metadata CommitObject failed: " +
                                        commit_call.result.summary.message
                                  : "Metadata CommitObject RPC failed: " +
                                        commit_call.rpc.grpc_error_message));
            return result;
        }

        result.committed = true;
        result.committed_manifest =
            commit_call.result.committed_manifest.has_value()
                ? *commit_call.result.committed_manifest
                : manifest;
        session.committed_visible = true;
        session.final_checksum_verified = true;
        session.stage = ObjectTransferStage::kCompleted;
        result.status = ObjectTransferStatusCode::kOk;
        return result;
    }

    PgDownloadResult PgObjectTransfer::Download(
        const PgDownloadRequest &request) const
    {
        PgDownloadResult result;
        auto &session = result.session;
        session.direction = ObjectTransferDirection::kDownload;
        session.stage = ObjectTransferStage::kPreparing;
        session.request_id = request.request_id;
        session.cluster_id = request.cluster_id;
        session.bucket = request.bucket;
        session.object_key = request.object_key;
        session.object_id = request.object_id;
        session.destination_path = request.destination_path;
        session.concurrency = 1;

        std::string validation_error;
        if (!ValidateDownloadRequest(request, &validation_error))
        {
            FailDownload(&result,
                         ObjectTransferStatusCode::kInvalidArgument,
                         validation_error);
            return result;
        }

        // 1. 布局。
        const auto layout_call = view_client_->GetLayout(
            viewdemo::GetLayoutRequest{.request_id = request.request_id,
                                       .cluster_id = request.cluster_id});
        if (!layout_call.transport_ok() || !layout_call.result.ok())
        {
            FailDownload(&result,
                         layout_call.transport_ok()
                             ? MapViewStatus(layout_call.result.summary.status)
                             : ObjectTransferStatusCode::kDiscoveryUnavailable,
                         layout_call.transport_ok()
                             ? "GetLayout failed: " +
                                   layout_call.result.summary.message
                             : "GetLayout RPC failed: " +
                                   layout_call.rpc.grpc_error_message);
            return result;
        }
        const auto layout = layout_call.result.layout;
        if (layout.pg_count == 0 ||
            layout.hash_version != clusterdemo::kPgHashVersionV1 ||
            (!layout.cluster_id.empty() &&
             layout.cluster_id != request.cluster_id))
        {
            FailDownload(&result,
                         ObjectTransferStatusCode::kInvalidArgument,
                         "layout is invalid: hash_version/pg_count/cluster_id");
            return result;
        }

        // 2. 发现 Metadata 并读取 COMMITTED PG 清单。
        session.stage = ObjectTransferStage::kDiscoveringMetadata;
        const auto metadata_selection = ResolveMetadataClient(
            *view_client_,
            metadata_client_,
            request.request_id,
            request.cluster_id,
            &result.diagnostics);
        if (metadata_selection.client == nullptr)
        {
            FailDownload(&result,
                         metadata_selection.status,
                         metadata_selection.error_detail);
            return result;
        }
        const auto &metadata_client = metadata_selection.client;

        session.stage = ObjectTransferStage::kFetchingManifest;
        const auto manifest_call = metadata_client->GetObjectManifest(
            {.request_id = request.request_id,
             .bucket = request.bucket,
             .object_key = request.object_key,
             .object_id = request.object_id,
             .version = request.version,
             .require_committed_visible = true});
        AppendMetadataDiagnostics(manifest_call.result.diagnostics,
                                  &result.diagnostics);
        if (!manifest_call.transport_ok() || !manifest_call.result.ok() ||
            !manifest_call.result.manifest.has_value())
        {
            FailDownload(&result,
                         MapMetadataStatus(manifest_call.result.summary.status),
                         manifest_call.transport_ok()
                             ? "Metadata GetObjectManifest failed: " +
                                   manifest_call.result.summary.message
                             : "Metadata GetObjectManifest RPC failed: " +
                                   manifest_call.rpc.grpc_error_message);
            return result;
        }
        const TransferCommittedManifest manifest =
            *manifest_call.result.manifest;
        result.manifest = manifest;
        session.object_id = manifest.object_id;
        session.version = manifest.version;
        session.total_bytes = manifest.object_checksum.size;
        session.total_chunks =
            static_cast<std::uint32_t>(manifest.chunks.size());

        std::string manifest_error;
        if (!ValidateCommittedManifest(manifest, layout, &manifest_error))
        {
            FailDownload(&result,
                         ObjectTransferStatusCode::kMetadataRejected,
                         "committed manifest is invalid: " + manifest_error);
            return result;
        }

        // 3. 目标文件冲突检查与临时文件准备。
        std::error_code ec;
        if (std::filesystem::exists(request.destination_path, ec))
        {
            FailDownload(&result,
                         ObjectTransferStatusCode::kConflict,
                         "destination_path already exists: " +
                             request.destination_path.string());
            return result;
        }
        const auto temp_path = std::filesystem::path(
            request.destination_path.string() + ".partial");
        std::ofstream output(temp_path, std::ios::binary | std::ios::trunc);
        if (!output.is_open())
        {
            FailDownload(&result,
                         ObjectTransferStatusCode::kIoError,
                         "failed to open temporary download file: " +
                             temp_path.string());
            return result;
        }
        auto discard_temp = [&output, &temp_path]()
        {
            output.close();
            std::error_code cleanup_ec;
            std::filesystem::remove(temp_path, cleanup_ec);
        };

        auto checksum_state = CreateTransferChecksumState();
        checksum_state->Reset();

        const std::uint32_t max_route_attempts =
            std::max<std::uint32_t>(1U, config_.max_route_attempts);
        const std::uint32_t max_read_attempts =
            std::max<std::uint32_t>(1U, config_.max_read_attempts);

        // 4. 逐块按 pg_id 路由当前 Leader 读取；禁止回退非 Leader 成员。
        session.stage = ObjectTransferStage::kDownloadingChunks;
        uint64_t expected_offset = 0;
        for (std::size_t index = 0; index < manifest.chunks.size(); ++index)
        {
            const auto &chunk = manifest.chunks[index];
            const auto chunk_index = static_cast<std::uint32_t>(index);
            const auto offset = expected_offset;
            expected_offset += chunk.size;

            ChunkIdentity identity = chunk.identity;
            identity.offset = offset;

            StorageTransferTarget target;
            viewdemo::PgRouteTarget current_route;
            bool have_target = false;
            bool read_completed = false;
            std::uint32_t route_attempts = 0;
            std::uint32_t read_calls = 0;
            std::uint32_t same_target_retries = 0;
            StorageTransferReadResult last_read;
            std::string payload;

            while (true)
            {
                if (!have_target)
                {
                    if (route_attempts >= max_route_attempts)
                    {
                        discard_temp();
                        FailDownload(&result,
                                     ObjectTransferStatusCode::kDiscoveryUnavailable,
                                     "failed to resolve PG leader after route attempts",
                                     chunk_index,
                                     offset,
                                     identity.chunk_id,
                                     target.endpoint,
                                     true);
                        return result;
                    }
                    ++route_attempts;
                    const auto route = viewdemo::ResolveRouteByPgId(
                        *view_client_, request.cluster_id, *chunk.pg_id);
                    if (route.status == viewdemo::PgResolveStatus::kOk)
                    {
                        current_route = route.target;
                        target.node_id = route.target.store_id;
                        target.endpoint = route.target.data_endpoint;
                        have_target = true;
                        same_target_retries = 0;
                    }
                    else if (route.status ==
                                 viewdemo::PgResolveStatus::kNoLeader ||
                             route.status ==
                                 viewdemo::PgResolveStatus::kTransportError)
                    {
                        SleepBackoff(config_.retry_backoff);
                        continue;
                    }
                    else
                    {
                        discard_temp();
                        FailDownload(&result,
                                     ObjectTransferStatusCode::kDiscoveryUnavailable,
                                     "route resolution failed: " + route.message,
                                     chunk_index,
                                     offset,
                                     identity.chunk_id);
                        return result;
                    }
                }

                if (read_calls >= max_read_attempts)
                {
                    discard_temp();
                    FailDownload(&result,
                                 ObjectTransferStatusCode::kTimeout,
                                 "ReadChunk attempts exhausted; last_status=" +
                                     std::string(ToString(last_read.status)) +
                                     " " + last_read.error_detail,
                                 chunk_index,
                                 offset,
                                 identity.chunk_id,
                                 target.endpoint,
                                 true);
                    return result;
                }

                StorageTransferReadRequest read_request;
                read_request.request_id = request.request_id + "/chunk/" +
                                          std::to_string(chunk_index);
                read_request.target = target;
                read_request.identity = identity;
                read_request.expected_checksum = chunk.checksum;
                read_request.verify_checksum = true;

                ++read_calls;
                ++result.read_chunk_attempts;
                last_read = storage_client_->ReadChunk(read_request);

                if (last_read.ok())
                {
                    payload = std::move(last_read.payload);
                    read_completed = true;
                    break;
                }

                if (IsRetriableStatus(last_read.status))
                {
                    SleepBackoff(config_.retry_backoff);
                    // 只有一次同目标重试机会；之后重新解析 Leader。
                    if (same_target_retries < 1U)
                    {
                        ++same_target_retries;
                    }
                    else
                    {
                        same_target_retries = 0;
                        have_target = false;
                        target = {};
                    }
                    continue;
                }

                discard_temp();
                FailDownload(
                    &result,
                    last_read.status ==
                            StorageNodeStatusCode::kChecksumMismatch
                        ? ObjectTransferStatusCode::kChecksumMismatch
                        : ObjectTransferStatusCode::kStorageRejected,
                    "ReadChunk rejected: " + last_read.error_detail,
                    chunk_index,
                    offset,
                    identity.chunk_id,
                    target.endpoint);
                return result;
            }

            if (!read_completed ||
                payload.size() != static_cast<std::size_t>(chunk.size))
            {
                discard_temp();
                FailDownload(&result,
                             ObjectTransferStatusCode::kChecksumMismatch,
                             "ReadChunk returned payload with unexpected size",
                             chunk_index,
                             offset,
                             identity.chunk_id);
                return result;
            }

            const auto update = checksum_state->Append(
                {.chunk_index = chunk_index,
                 .offset = offset,
                 .payload = payload,
                 .expected_chunk_checksum = chunk.checksum});
            if (!update.ok())
            {
                discard_temp();
                FailDownload(&result,
                             update.status ==
                                     ObjectTransferStatusCode::kChecksumMismatch
                                 ? ObjectTransferStatusCode::kChecksumMismatch
                                 : ObjectTransferStatusCode::kInternalError,
                             "chunk checksum verification failed: " +
                                 update.error_detail,
                             chunk_index,
                             offset,
                             identity.chunk_id);
                return result;
            }

            output.write(payload.data(),
                         static_cast<std::streamsize>(payload.size()));
            if (!output)
            {
                discard_temp();
                FailDownload(&result,
                             ObjectTransferStatusCode::kIoError,
                             "failed to write downloaded chunk to temporary file",
                             chunk_index,
                             offset,
                             identity.chunk_id);
                return result;
            }

            session.bytes_completed += chunk.size;
            session.chunks_completed += 1;
        }

        output.flush();
        output.close();
        if (!output)
        {
            discard_temp();
            FailDownload(&result,
                         ObjectTransferStatusCode::kIoError,
                         "failed to flush temporary download file");
            return result;
        }

        // 5. 对象级校验通过后才 rename 发布目标文件。
        session.stage = ObjectTransferStage::kVerifyingChecksums;
        const auto finalize = checksum_state->Finalize();
        if (!finalize.ok())
        {
            discard_temp();
            FailDownload(&result,
                         ObjectTransferStatusCode::kInternalError,
                         "failed to finalize downloaded object checksum: " +
                             finalize.error_detail);
            return result;
        }
        result.downloaded_object_checksum = finalize.object_checksum;

        const bool size_matches =
            finalize.object_checksum.size == manifest.object_checksum.size;
        const bool checksum_matches =
            manifest.object_checksum.checksum.IsSet() &&
            finalize.object_checksum.checksum.value ==
                manifest.object_checksum.checksum.value;
        if (!size_matches || !checksum_matches)
        {
            discard_temp();
            FailDownload(&result,
                         ObjectTransferStatusCode::kChecksumMismatch,
                         "downloaded object checksum does not match committed manifest");
            return result;
        }

        std::error_code rename_ec;
        std::filesystem::rename(temp_path, request.destination_path, rename_ec);
        if (rename_ec)
        {
            discard_temp();
            FailDownload(&result,
                         ObjectTransferStatusCode::kIoError,
                         "failed to publish downloaded file: " +
                             rename_ec.message());
            return result;
        }

        result.checksum_verified = true;
        session.final_checksum_verified = true;
        session.stage = ObjectTransferStage::kCompleted;
        result.status = ObjectTransferStatusCode::kOk;
        return result;
    }

} // namespace storedemo
