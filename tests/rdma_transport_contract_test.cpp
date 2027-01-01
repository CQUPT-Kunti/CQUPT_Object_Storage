#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "rdma/rdma_transport.h"
#include "store/transfer/storage_transfer_client.h"

#include "rdma.pb.h"

#if defined(__has_include)
#if __has_include("rdma/rdma_connection.h")
#include "rdma/rdma_connection.h"
#define CQUPT_RDMA_CONTRACT_HAS_CONNECTION 1
#endif
#if __has_include("rdma/rdma_rpc_controller.h")
#include "rdma/rdma_rpc_controller.h"
#define CQUPT_RDMA_CONTRACT_HAS_CONTROLLER 1
#endif
#if __has_include("rdma/rdma_server.h")
#include "rdma/rdma_server.h"
#define CQUPT_RDMA_CONTRACT_HAS_SERVER 1
#endif
#if __has_include("rdma/rdma_memory_region.h")
#include "rdma/rdma_memory_region.h"
#define CQUPT_RDMA_CONTRACT_HAS_MEMORY_REGION 1
#endif
#if __has_include("rdma/rdma_slot_pool.h")
#include "rdma/rdma_slot_pool.h"
#define CQUPT_RDMA_CONTRACT_HAS_SLOT_POOL 1
#endif
#if __has_include("store/node/storage_rdma_service.h")
#include "store/node/storage_rdma_service.h"
#include "store/runtime/storage_executor.h"
#define CQUPT_RDMA_CONTRACT_HAS_STORAGE_RDMA_SERVICE 1
#endif
#endif

#if defined(CQUPT_RDMA_ENABLED) && CQUPT_RDMA_ENABLED
#if defined(__has_include)
#if __has_include(<infiniband/verbs.h>)
#include <infiniband/verbs.h>
#define CQUPT_RDMA_CONTRACT_HAS_VERBS 1
#endif
#endif
#endif

#if defined(CQUPT_RDMA_CONTRACT_HAS_CONNECTION) && defined(CQUPT_RDMA_CONTRACT_HAS_SERVER)
#define CQUPT_RDMA_CONTRACT_HAS_ASYNC_IMPL 1
#endif

#ifndef CQUPT_RDMA_CONTRACT_HAS_ASYNC_IMPL
#define CQUPT_RDMA_CONTRACT_HAS_ASYNC_IMPL 0
#endif

namespace
{
    constexpr auto kAsyncTimeout = std::chrono::seconds(5);
    constexpr auto kSettleDelay = std::chrono::milliseconds(100);

    class CountingClosure final : public google::protobuf::Closure
    {
    public:
        void Run() override
        {
            runs.fetch_add(1, std::memory_order_acq_rel);
        }

        std::atomic<int> runs{0};
    };

    class WaitingClosure final : public google::protobuf::Closure
    {
    public:
        void Run() override
        {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                ++runs_;
            }
            cv_.notify_all();
        }

        bool WaitForRuns(int expected, std::chrono::milliseconds timeout)
        {
            std::unique_lock<std::mutex> lock(mutex_);
            return cv_.wait_for(lock, timeout, [&] { return runs_ >= expected; });
        }

        int runs() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return runs_;
        }

    private:
        mutable std::mutex mutex_;
        std::condition_variable cv_;
        int runs_ = 0;
    };

    class TestRpcController final : public google::protobuf::RpcController
    {
    public:
        void Reset() override
        {
            failed_ = false;
            canceled_ = false;
            error_text_.clear();
        }

        bool Failed() const override
        {
            return failed_;
        }

        std::string ErrorText() const override
        {
            return error_text_;
        }

        void StartCancel() override
        {
            canceled_ = true;
        }

        void SetFailed(const std::string& reason) override
        {
            failed_ = true;
            error_text_ = reason;
        }

        bool IsCanceled() const override
        {
            return canceled_;
        }

        void NotifyOnCancel(google::protobuf::Closure*) override
        {
        }

    private:
        bool failed_ = false;
        bool canceled_ = false;
        std::string error_text_;
    };

    class FakeRpcChannel final : public google::protobuf::RpcChannel
    {
    public:
        void CallMethod(const google::protobuf::MethodDescriptor* method,
                        google::protobuf::RpcController* controller,
                        const google::protobuf::Message* request,
                        google::protobuf::Message* response,
                        google::protobuf::Closure* done) override
        {
            std::lock_guard<std::mutex> lock(mutex_);
            method_ = method;
            controller_ = controller;
            request_ = request;
            response_ = response;
            done_ = done;
            ++call_count_;
        }

        void CompleteProbeResponse(uint64_t probe_id, const std::string& message)
        {
            google::protobuf::Closure* done = nullptr;
            raft::rdma::ProbeResponse* response = nullptr;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                done = done_;
                response = static_cast<raft::rdma::ProbeResponse*>(response_);
            }

            response->set_probe_id(probe_id);
            response->set_ok(true);
            response->set_message(message);
            if (done != nullptr)
            {
                done->Run();
            }
        }

        void FailPendingCall(const std::string& reason)
        {
            google::protobuf::RpcController* controller = nullptr;
            google::protobuf::Closure* done = nullptr;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                controller = controller_;
                done = done_;
            }

            if (controller != nullptr)
            {
                controller->SetFailed(reason);
            }
            if (done != nullptr)
            {
                done->Run();
            }
        }

        const google::protobuf::MethodDescriptor* method() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return method_;
        }

        const google::protobuf::Message* request() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return request_;
        }

        int call_count() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return call_count_;
        }

    private:
        mutable std::mutex mutex_;
        const google::protobuf::MethodDescriptor* method_ = nullptr;
        google::protobuf::RpcController* controller_ = nullptr;
        const google::protobuf::Message* request_ = nullptr;
        google::protobuf::Message* response_ = nullptr;
        google::protobuf::Closure* done_ = nullptr;
        int call_count_ = 0;
    };

    class RecordingProbeService final : public raft::rdma::RdmaControlService
    {
    public:
        void Probe(google::protobuf::RpcController*,
                   const raft::rdma::ProbeRequest* request,
                   raft::rdma::ProbeResponse* response,
                   google::protobuf::Closure* done) override
        {
            ++calls_;
            response->set_probe_id(request->probe_id());
            response->set_ok(true);
            if (done != nullptr)
            {
                done->Run();
            }
        }

        int calls() const
        {
            return calls_;
        }

    private:
        int calls_ = 0;
    };

    TEST(RdmaTransportContractTest, BackendSelectionMatchesCompiledConfiguration)
    {
        const rdma::RdmaBackendInfo info = rdma::QueryRdmaBackendInfo();

#if defined(CQUPT_RDMA_ENABLED) && CQUPT_RDMA_ENABLED
        EXPECT_TRUE(info.available);
        EXPECT_EQ(info.kind, rdma::RdmaBackendKind::kLinuxVerbs);
        EXPECT_EQ(info.backend_name, "librdmacm+libibverbs");
        EXPECT_FALSE(info.detail.empty());
#else
        EXPECT_FALSE(info.available);
        EXPECT_EQ(info.kind, rdma::RdmaBackendKind::kUnavailable);
        EXPECT_EQ(info.backend_name, "unavailable");
        EXPECT_FALSE(info.detail.empty());
#endif
    }

    TEST(RdmaTransportContractTest, UnavailableBackendReportsExplicitReason)
    {
#if defined(CQUPT_RDMA_ENABLED) && CQUPT_RDMA_ENABLED
        GTEST_SKIP() << "RDMA backend is enabled in this build; unavailable path is not active";
#else
        const rdma::RdmaBackendInfo info = rdma::QueryRdmaBackendInfo();
        EXPECT_FALSE(info.available);
        EXPECT_EQ(info.backend_name, "unavailable");
        EXPECT_FALSE(info.detail.empty());
#endif
    }

    TEST(RdmaTransportContractTest, BackendInfoIsStableAcrossQueries)
    {
        const rdma::RdmaBackendInfo first = rdma::QueryRdmaBackendInfo();
        const rdma::RdmaBackendInfo second = rdma::QueryRdmaBackendInfo();

        EXPECT_EQ(first.available, second.available);
        EXPECT_EQ(first.kind, second.kind);
        EXPECT_EQ(first.backend_name, second.backend_name);
        EXPECT_EQ(first.detail, second.detail);
    }

    TEST(RdmaTransportContractTest, GeneratedStubSubmitsProbeThroughRpcChannelBeforeCallback)
    {
        FakeRpcChannel channel;
        raft::rdma::RdmaControlService::Stub stub(&channel);
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(7);
        raft::rdma::ProbeResponse response;
        CountingClosure done;

        stub.Probe(&controller, &request, &response, &done);

        ASSERT_NE(channel.method(), nullptr);
        EXPECT_EQ(channel.method()->full_name(), "raft.rdma.RdmaControlService.Probe");
        EXPECT_EQ(channel.call_count(), 1);
        EXPECT_EQ(done.runs.load(), 0);

        const auto* captured_request = dynamic_cast<const raft::rdma::ProbeRequest*>(channel.request());
        ASSERT_NE(captured_request, nullptr);
        EXPECT_EQ(captured_request->probe_id(), 7u);

        channel.CompleteProbeResponse(7, "probe-ok");

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_FALSE(controller.Failed());
        EXPECT_EQ(response.probe_id(), 7u);
        EXPECT_TRUE(response.ok());
        EXPECT_EQ(response.message(), "probe-ok");
    }

    TEST(RdmaTransportContractTest, GeneratedStubPropagatesChannelFailureThroughController)
    {
        FakeRpcChannel channel;
        raft::rdma::RdmaControlService::Stub stub(&channel);
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(8);
        raft::rdma::ProbeResponse response;
        CountingClosure done;

        stub.Probe(&controller, &request, &response, &done);
        EXPECT_EQ(done.runs.load(), 0);

        channel.FailPendingCall("transport failure");

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_EQ(controller.ErrorText(), "transport failure");
    }

    TEST(RdmaTransportContractTest, ProbeMessagesRoundTripThroughSerialization)
    {
        raft::rdma::ProbeRequest request;
        request.set_probe_id(4242);

        std::string request_bytes;
        ASSERT_TRUE(request.SerializeToString(&request_bytes));

        raft::rdma::ProbeRequest parsed_request;
        ASSERT_TRUE(parsed_request.ParseFromString(request_bytes));
        EXPECT_EQ(parsed_request.probe_id(), 4242u);

        raft::rdma::ProbeResponse response;
        response.set_probe_id(4242);
        response.set_ok(true);
        response.set_message("round-trip");

        std::string response_bytes;
        ASSERT_TRUE(response.SerializeToString(&response_bytes));

        raft::rdma::ProbeResponse parsed_response;
        ASSERT_TRUE(parsed_response.ParseFromString(response_bytes));
        EXPECT_EQ(parsed_response.probe_id(), 4242u);
        EXPECT_TRUE(parsed_response.ok());
        EXPECT_EQ(parsed_response.message(), "round-trip");
    }

    TEST(RdmaTransportContractTest, TruncatedControlPayloadFailsToParse)
    {
        raft::rdma::ProbeRequest request;
        request.set_probe_id(1);

        std::string bytes;
        ASSERT_TRUE(request.SerializeToString(&bytes));
        ASSERT_FALSE(bytes.empty());

        raft::rdma::ProbeRequest parsed;
        EXPECT_FALSE(parsed.ParseFromArray(bytes.data(), 1));

        const char malformed_length[] = {0x12, 0x7f, 0x01};
        raft::rdma::ProbeRequest parsed_length;
        EXPECT_FALSE(parsed_length.ParseFromArray(malformed_length, sizeof(malformed_length)));
    }

    TEST(RdmaTransportContractTest, RdmaControlServiceDescriptorExposesProbeAndPullMethods)
    {
        const google::protobuf::ServiceDescriptor* descriptor = raft::rdma::RdmaControlService::descriptor();

        ASSERT_NE(descriptor, nullptr);
        EXPECT_EQ(descriptor->name(), "RdmaControlService");
        EXPECT_EQ(descriptor->method_count(), 4);
        EXPECT_EQ(descriptor->method(0)->name(), "Probe");
        EXPECT_EQ(descriptor->method(0)->input_type()->name(), "ProbeRequest");
        EXPECT_EQ(descriptor->method(0)->output_type()->name(), "ProbeResponse");

        const google::protobuf::MethodDescriptor* pull = descriptor->FindMethodByName("Pull");
        ASSERT_NE(pull, nullptr);
        EXPECT_EQ(pull->input_type()->name(), "PullRequest");
        EXPECT_EQ(pull->output_type()->name(), "PullResponse");

        const google::protobuf::MethodDescriptor* get_slot_pool = descriptor->FindMethodByName("GetSlotPool");
        ASSERT_NE(get_slot_pool, nullptr);
        EXPECT_EQ(get_slot_pool->input_type()->name(), "GetSlotPoolRequest");
        EXPECT_EQ(get_slot_pool->output_type()->name(), "GetSlotPoolResponse");

        const google::protobuf::MethodDescriptor* push_ready = descriptor->FindMethodByName("PushReady");
        ASSERT_NE(push_ready, nullptr);
        EXPECT_EQ(push_ready->input_type()->name(), "PushReadyRequest");
        EXPECT_EQ(push_ready->output_type()->name(), "PushReadyResponse");
        EXPECT_EQ(descriptor->FindMethodByName("Missing"), nullptr);
    }

    TEST(RdmaTransportContractTest, GetSlotPoolResponseRoundTripsSlotDescriptors)
    {
        raft::rdma::GetSlotPoolResponse response;
        response.set_ok(true);
        response.set_storage_node_id("storage-node-1");
        response.set_connection_generation(5);
        response.set_pool_generation(9);

        raft::rdma::RdmaSlotDescriptor* first = response.add_slots();
        first->set_slot_id(0);
        first->set_remote_addr(0x00007F0012345000ULL);
        first->set_rkey(0x00ABCDEFu);
        first->set_capacity(4ULL * 1024ULL * 1024ULL);
        first->set_slot_generation(9);
        first->set_state(raft::rdma::RDMA_SLOT_STATE_FREE);

        raft::rdma::RdmaSlotDescriptor* second = response.add_slots();
        second->set_slot_id(1);
        second->set_remote_addr(0x00007F0012349000ULL);
        second->set_rkey(0x00ABCDE0u);
        second->set_capacity(4ULL * 1024ULL * 1024ULL);
        second->set_slot_generation(9);
        second->set_state(raft::rdma::RDMA_SLOT_STATE_WRITING);

        std::string bytes;
        ASSERT_TRUE(response.SerializeToString(&bytes));
        EXPECT_LT(bytes.size(), 512u);

        raft::rdma::GetSlotPoolResponse parsed;
        ASSERT_TRUE(parsed.ParseFromString(bytes));
        EXPECT_TRUE(parsed.ok());
        EXPECT_EQ(parsed.storage_node_id(), "storage-node-1");
        EXPECT_EQ(parsed.connection_generation(), 5u);
        EXPECT_EQ(parsed.pool_generation(), 9u);
        ASSERT_EQ(parsed.slots_size(), 2);
        EXPECT_EQ(parsed.slots(0).slot_id(), 0u);
        EXPECT_EQ(parsed.slots(0).remote_addr(), 0x00007F0012345000ULL);
        EXPECT_EQ(parsed.slots(0).rkey(), 0x00ABCDEFu);
        EXPECT_EQ(parsed.slots(0).capacity(), 4ULL * 1024ULL * 1024ULL);
        EXPECT_EQ(parsed.slots(0).slot_generation(), 9u);
        EXPECT_EQ(parsed.slots(0).state(), raft::rdma::RDMA_SLOT_STATE_FREE);
        EXPECT_EQ(parsed.slots(1).slot_id(), 1u);
        EXPECT_EQ(parsed.slots(1).state(), raft::rdma::RDMA_SLOT_STATE_WRITING);
    }

    TEST(RdmaTransportContractTest, PushReadyRequestCarriesSlotAndGenerationWithoutPayload)
    {
        raft::rdma::PushReadyRequest request;
        request.set_chunk_id("object-1~7~0");
        request.set_offset(0);
        request.set_length(64ULL * 1024ULL * 1024ULL);
        request.mutable_checksum()->set_algorithm(raft::rdma::RDMA_CHUNK_CHECKSUM_ALGORITHM_SHA256);
        request.mutable_checksum()->set_value(std::string(64, 'b'));
        request.mutable_checksum()->set_size_bytes(64ULL * 1024ULL * 1024ULL);
        request.set_slot_id(3);
        request.set_connection_generation(11);
        request.set_pool_generation(12);
        request.set_slot_generation(12);

        std::string bytes;
        ASSERT_TRUE(request.SerializeToString(&bytes));
        EXPECT_LT(bytes.size(), 512u);

        raft::rdma::PushReadyRequest parsed;
        ASSERT_TRUE(parsed.ParseFromString(bytes));
        EXPECT_EQ(parsed.chunk_id(), "object-1~7~0");
        EXPECT_EQ(parsed.length(), 64ULL * 1024ULL * 1024ULL);
        EXPECT_EQ(parsed.slot_id(), 3u);
        EXPECT_EQ(parsed.connection_generation(), 11u);
        EXPECT_EQ(parsed.pool_generation(), 12u);
        EXPECT_EQ(parsed.slot_generation(), 12u);
        EXPECT_EQ(parsed.checksum().algorithm(), raft::rdma::RDMA_CHUNK_CHECKSUM_ALGORITHM_SHA256);
    }

    TEST(RdmaTransportContractTest, PushReadyResponseExpressesDurableAndSlotReuse)
    {
        raft::rdma::PushReadyResponse success;
        success.set_ok(true);
        success.set_durable(true);
        success.set_slot_reusable(true);
        success.set_chunk_id("chunk-a");

        std::string success_bytes;
        ASSERT_TRUE(success.SerializeToString(&success_bytes));

        raft::rdma::PushReadyResponse parsed_success;
        ASSERT_TRUE(parsed_success.ParseFromString(success_bytes));
        EXPECT_TRUE(parsed_success.ok());
        EXPECT_TRUE(parsed_success.durable());
        EXPECT_TRUE(parsed_success.slot_reusable());
        EXPECT_FALSE(parsed_success.already_exists());

        raft::rdma::PushReadyResponse failure;
        failure.set_ok(false);
        failure.set_durable(false);
        failure.set_slot_reusable(false);
        failure.set_error_detail("store failure");

        std::string failure_bytes;
        ASSERT_TRUE(failure.SerializeToString(&failure_bytes));

        raft::rdma::PushReadyResponse parsed_failure;
        ASSERT_TRUE(parsed_failure.ParseFromString(failure_bytes));
        EXPECT_FALSE(parsed_failure.ok());
        EXPECT_FALSE(parsed_failure.durable());
        EXPECT_FALSE(parsed_failure.slot_reusable());
        EXPECT_EQ(parsed_failure.error_detail(), "store failure");
    }

    TEST(RdmaTransportContractTest, GeneratedStubDispatchesGetSlotPoolThroughRpcChannel)
    {
        FakeRpcChannel channel;
        raft::rdma::RdmaControlService::Stub stub(&channel);
        TestRpcController controller;
        raft::rdma::GetSlotPoolRequest request;
        request.set_storage_node_id("storage-node-1");
        raft::rdma::GetSlotPoolResponse response;
        CountingClosure done;

        stub.GetSlotPool(&controller, &request, &response, &done);

        ASSERT_NE(channel.method(), nullptr);
        EXPECT_EQ(channel.method()->full_name(), "raft.rdma.RdmaControlService.GetSlotPool");
        EXPECT_EQ(channel.call_count(), 1);
        EXPECT_EQ(done.runs.load(), 0);
    }

    TEST(RdmaTransportContractTest, GeneratedStubDispatchesPushReadyThroughRpcChannel)
    {
        FakeRpcChannel channel;
        raft::rdma::RdmaControlService::Stub stub(&channel);
        TestRpcController controller;
        raft::rdma::PushReadyRequest request;
        request.set_chunk_id("chunk-ready");
        request.set_slot_id(1);
        raft::rdma::PushReadyResponse response;
        CountingClosure done;

        stub.PushReady(&controller, &request, &response, &done);

        ASSERT_NE(channel.method(), nullptr);
        EXPECT_EQ(channel.method()->full_name(), "raft.rdma.RdmaControlService.PushReady");
        EXPECT_EQ(channel.call_count(), 1);
        EXPECT_EQ(done.runs.load(), 0);

        const auto* captured = dynamic_cast<const raft::rdma::PushReadyRequest*>(channel.request());
        ASSERT_NE(captured, nullptr);
        EXPECT_EQ(captured->chunk_id(), "chunk-ready");
        EXPECT_EQ(captured->slot_id(), 1u);
    }

    class PullRecordingService final : public raft::rdma::RdmaControlService
    {
    public:
        void Pull(google::protobuf::RpcController*,
                  const raft::rdma::PullRequest* request,
                  raft::rdma::PullResponse* response,
                  google::protobuf::Closure* done) override
        {
            ++calls_;
            response->set_ok(true);
            response->set_durable(true);
            response->set_chunk_id(request->chunk_id());
            if (done != nullptr)
            {
                done->Run();
            }
        }

        int calls() const
        {
            return calls_;
        }

    private:
        int calls_ = 0;
    };

    TEST(RdmaTransportContractTest, GeneratedServiceDispatchInvokesPull)
    {
        PullRecordingService service;
        TestRpcController controller;
        raft::rdma::PullRequest request;
        request.set_chunk_id("chunk-pull");
        raft::rdma::PullResponse response;
        CountingClosure done;

        const google::protobuf::MethodDescriptor* method =
            raft::rdma::RdmaControlService::descriptor()->FindMethodByName("Pull");
        ASSERT_NE(method, nullptr);

        service.CallMethod(method, &controller, &request, &response, &done);

        EXPECT_EQ(service.calls(), 1);
        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(response.ok());
        EXPECT_TRUE(response.durable());
        EXPECT_EQ(response.chunk_id(), "chunk-pull");
        EXPECT_FALSE(controller.Failed());
    }

    TEST(RdmaTransportContractTest, GeneratedStubDispatchesPullThroughRpcChannel)
    {
        FakeRpcChannel channel;
        raft::rdma::RdmaControlService::Stub stub(&channel);
        TestRpcController controller;
        raft::rdma::PullRequest request;
        request.set_chunk_id("chunk-dispatch");
        request.set_remote_rkey(7);
        raft::rdma::PullResponse response;
        CountingClosure done;

        stub.Pull(&controller, &request, &response, &done);

        ASSERT_NE(channel.method(), nullptr);
        EXPECT_EQ(channel.method()->full_name(), "raft.rdma.RdmaControlService.Pull");
        EXPECT_EQ(channel.call_count(), 1);
        EXPECT_EQ(done.runs.load(), 0);

        const auto* captured = dynamic_cast<const raft::rdma::PullRequest*>(channel.request());
        ASSERT_NE(captured, nullptr);
        EXPECT_EQ(captured->chunk_id(), "chunk-dispatch");
        EXPECT_EQ(captured->remote_rkey(), 7u);
    }

    TEST(RdmaTransportContractTest, PullResponseExpressesDurableSuccessAndFailure)
    {
        raft::rdma::PullResponse success;
        success.set_ok(true);
        success.set_durable(true);
        success.set_already_exists(false);
        success.set_chunk_id("chunk-a");

        std::string success_bytes;
        ASSERT_TRUE(success.SerializeToString(&success_bytes));

        raft::rdma::PullResponse parsed_success;
        ASSERT_TRUE(parsed_success.ParseFromString(success_bytes));
        EXPECT_TRUE(parsed_success.ok());
        EXPECT_TRUE(parsed_success.durable());
        EXPECT_FALSE(parsed_success.already_exists());
        EXPECT_EQ(parsed_success.chunk_id(), "chunk-a");
        EXPECT_TRUE(parsed_success.error_detail().empty());

        raft::rdma::PullResponse failure;
        failure.set_ok(false);
        failure.set_durable(false);
        failure.set_error_detail("checksum mismatch");

        std::string failure_bytes;
        ASSERT_TRUE(failure.SerializeToString(&failure_bytes));

        raft::rdma::PullResponse parsed_failure;
        ASSERT_TRUE(parsed_failure.ParseFromString(failure_bytes));
        EXPECT_FALSE(parsed_failure.ok());
        EXPECT_FALSE(parsed_failure.durable());
        EXPECT_EQ(parsed_failure.error_detail(), "checksum mismatch");
    }

    TEST(RdmaTransportContractTest, GeneratedServiceDispatchInvokesProbeAndRunsClosureOnce)
    {
        RecordingProbeService service;
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(9);
        raft::rdma::ProbeResponse response;
        CountingClosure done;

        service.CallMethod(raft::rdma::RdmaControlService::descriptor()->method(0),
                           &controller,
                           &request,
                           &response,
                           &done);

        EXPECT_EQ(service.calls(), 1);
        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_EQ(response.probe_id(), 9u);
        EXPECT_FALSE(controller.Failed());
    }

#if defined(CQUPT_RDMA_CONTRACT_HAS_CONNECTION)

    std::uint8_t ReadUint8(const std::string& data, std::size_t offset)
    {
        return static_cast<std::uint8_t>(data[offset]);
    }

    std::uint16_t ReadUint16(const std::string& data, std::size_t offset)
    {
        return static_cast<std::uint16_t>(
            static_cast<std::uint16_t>(ReadUint8(data, offset)) |
            (static_cast<std::uint16_t>(ReadUint8(data, offset + 1)) << 8));
    }

    std::uint32_t ReadUint32(const std::string& data, std::size_t offset)
    {
        return static_cast<std::uint32_t>(
            static_cast<std::uint32_t>(ReadUint8(data, offset)) |
            (static_cast<std::uint32_t>(ReadUint8(data, offset + 1)) << 8) |
            (static_cast<std::uint32_t>(ReadUint8(data, offset + 2)) << 16) |
            (static_cast<std::uint32_t>(ReadUint8(data, offset + 3)) << 24));
    }

    std::uint64_t ReadUint64(const std::string& data, std::size_t offset)
    {
        return static_cast<std::uint64_t>(ReadUint32(data, offset)) |
               (static_cast<std::uint64_t>(ReadUint32(data, offset + 4)) << 32);
    }

    void AppendUint(std::string& out, std::uint64_t value, int byte_count)
    {
        for (int index = 0; index < byte_count; ++index)
        {
            out.push_back(static_cast<char>((value >> (8 * index)) & 0xFFu));
        }
    }

    std::uint64_t RequestIdFromFrame(const std::string& frame)
    {
        return ReadUint64(frame, 2);
    }

    std::string BuildResponseFrame(std::uint64_t request_id,
                                   const std::string& payload,
                                   std::uint32_t status = 0)
    {
        std::string frame;
        AppendUint(frame, 0, 2);
        AppendUint(frame, request_id, 8);
        AppendUint(frame, static_cast<std::uint64_t>(payload.size()), 4);
        AppendUint(frame, status, 4);
        frame.append(payload);
        return frame;
    }

    std::string SerializeProbeResponse(std::uint64_t probe_id, const std::string& message)
    {
        raft::rdma::ProbeResponse payload;
        payload.set_probe_id(probe_id);
        payload.set_ok(true);
        payload.set_message(message);
        std::string bytes;
        payload.SerializeToString(&bytes);
        return bytes;
    }

    class RecordingRdmaConnection final : public rdma::RdmaConnection
    {
    public:
        RecordingRdmaConnection() : rdma::RdmaConnection("127.0.0.1", "0")
        {
        }

        using rdma::RdmaConnection::DrainPendingRpcs;
        using rdma::RdmaConnection::RegisterPendingRpc;
        using rdma::RdmaConnection::TakePendingRpc;

        const std::string& captured_frame() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return frames_.back();
        }

        std::vector<std::string> captured_frames() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return frames_;
        }

        int submissions() const
        {
            return submissions_.load();
        }

    protected:
        bool SubmitFramedRequest(std::string framed_request, std::string* error) override
        {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                frames_.push_back(std::move(framed_request));
            }
            submissions_.fetch_add(1);
            if (error != nullptr)
            {
                error->clear();
            }
            return true;
        }

    private:
        mutable std::mutex mutex_;
        std::vector<std::string> frames_;
        std::atomic<int> submissions_{0};
    };

    TEST(RdmaTransportContractTest, RdmaConnectionImplementsRpcChannel)
    {
        static_assert(std::is_base_of<google::protobuf::RpcChannel, rdma::RdmaConnection>::value,
                      "RdmaConnection must implement google::protobuf::RpcChannel");
        EXPECT_TRUE((std::is_base_of<google::protobuf::RpcChannel, rdma::RdmaConnection>::value));
    }

    TEST(RdmaTransportContractTest, RdmaConnectionSerializesAndFramesProbeRequest)
    {
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(123);
        raft::rdma::ProbeResponse response;
        CountingClosure done;
        RecordingRdmaConnection connection;
        raft::rdma::RdmaControlService::Stub stub(&connection);

        stub.Probe(&controller, &request, &response, &done);

        EXPECT_EQ(connection.submissions(), 1);
        EXPECT_EQ(done.runs.load(), 0);
        EXPECT_FALSE(controller.Failed());

        const std::string& frame = connection.captured_frame();
        constexpr std::size_t kHeaderSize = 14;
        ASSERT_GE(frame.size(), kHeaderSize);
        EXPECT_EQ(ReadUint16(frame, 0), 0u);

        const std::uint32_t payload_length = ReadUint32(frame, 10);
        ASSERT_EQ(frame.size(), kHeaderSize + payload_length);

        raft::rdma::ProbeRequest decoded;
        ASSERT_TRUE(decoded.ParseFromArray(frame.data() + kHeaderSize, static_cast<int>(payload_length)));
        EXPECT_EQ(decoded.probe_id(), 123u);
        EXPECT_EQ(response.probe_id(), 0u);
    }

    TEST(RdmaTransportContractTest, RdmaConnectionReportsSubmitFailureWithoutHanging)
    {
        rdma::RdmaConnection connection("127.0.0.1", "0");
        raft::rdma::RdmaControlService::Stub stub(&connection);
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(321);
        raft::rdma::ProbeResponse response;
        CountingClosure done;

        stub.Probe(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_FALSE(controller.ErrorText().empty());
        EXPECT_EQ(response.probe_id(), 0u);
    }

    TEST(RdmaTransportContractTest, RdmaConnectionRejectsNullCallArguments)
    {
        rdma::RdmaConnection connection("127.0.0.1", "0");
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        raft::rdma::ProbeResponse response;
        CountingClosure done;

        connection.CallMethod(raft::rdma::RdmaControlService::descriptor()->method(0),
                              &controller,
                              nullptr,
                              &response,
                              &done);

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_FALSE(controller.ErrorText().empty());
    }

    TEST(RdmaTransportContractTest, RdmaConnectionAssignsUniqueIncreasingRequestIds)
    {
        TestRpcController controllers[3];
        raft::rdma::ProbeRequest requests[3];
        raft::rdma::ProbeResponse responses[3];
        CountingClosure dones[3];
        RecordingRdmaConnection connection;
        raft::rdma::RdmaControlService::Stub stub(&connection);

        for (int index = 0; index < 3; ++index)
        {
            requests[index].set_probe_id(static_cast<std::uint64_t>(index + 1));
            stub.Probe(&controllers[index], &requests[index], &responses[index], &dones[index]);
        }

        const std::vector<std::string> frames = connection.captured_frames();
        ASSERT_EQ(frames.size(), 3u);

        std::vector<std::uint64_t> ids;
        ids.reserve(frames.size());
        for (const std::string& frame : frames)
        {
            ASSERT_GE(frame.size(), 14u);
            ids.push_back(ReadUint64(frame, 2));
        }

        EXPECT_GE(ids[0], 1u);
        EXPECT_LT(ids[0], ids[1]);
        EXPECT_LT(ids[1], ids[2]);
        EXPECT_EQ(connection.pending_rpc_count(), 3u);
        for (int index = 0; index < 3; ++index)
        {
            EXPECT_EQ(dones[index].runs.load(), 0);
        }
    }

    TEST(RdmaTransportContractTest, RdmaConnectionRegistersPendingRpcBeforeSubmitAndTakesOnce)
    {
        RecordingRdmaConnection connection;
        raft::rdma::RdmaControlService::Stub stub(&connection);
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(55);
        raft::rdma::ProbeResponse response;
        CountingClosure done;

        stub.Probe(&controller, &request, &response, &done);

        ASSERT_EQ(connection.submissions(), 1);
        ASSERT_EQ(connection.pending_rpc_count(), 1u);

        const std::vector<std::string> frames = connection.captured_frames();
        ASSERT_EQ(frames.size(), 1u);
        const std::uint64_t request_id = ReadUint64(frames.front(), 2);

        const std::optional<rdma::PendingRpc> taken = connection.TakePendingRpc(request_id);
        ASSERT_TRUE(taken.has_value());
        EXPECT_EQ(taken->request_id, request_id);
        EXPECT_EQ(taken->controller, &controller);
        EXPECT_EQ(taken->response, &response);
        EXPECT_EQ(taken->done, &done);
        EXPECT_EQ(done.runs.load(), 0);

        EXPECT_FALSE(connection.TakePendingRpc(request_id).has_value());
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, RdmaConnectionKeepsPendingRpcAfterSuccessfulSubmit)
    {
        RecordingRdmaConnection connection;
        raft::rdma::RdmaControlService::Stub stub(&connection);
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(66);
        raft::rdma::ProbeResponse response;
        CountingClosure done;

        stub.Probe(&controller, &request, &response, &done);

        EXPECT_EQ(connection.submissions(), 1);
        EXPECT_EQ(connection.pending_rpc_count(), 1u);
        EXPECT_EQ(done.runs.load(), 0);

        const std::vector<rdma::PendingRpc> drained = connection.DrainPendingRpcs();
        EXPECT_EQ(drained.size(), 1u);
        EXPECT_EQ(done.runs.load(), 0);
    }

    TEST(RdmaTransportContractTest, RdmaConnectionRegistersAndTakesPendingRpcExactlyOnce)
    {
        RecordingRdmaConnection connection;
        TestRpcController controller;
        raft::rdma::ProbeResponse response;
        CountingClosure done;

        rdma::PendingRpc pending;
        pending.request_id = 42;
        pending.controller = &controller;
        pending.response = &response;
        pending.done = &done;

        EXPECT_TRUE(connection.RegisterPendingRpc(pending));
        EXPECT_FALSE(connection.RegisterPendingRpc(pending));
        EXPECT_EQ(connection.pending_rpc_count(), 1u);

        const std::optional<rdma::PendingRpc> taken = connection.TakePendingRpc(42);
        ASSERT_TRUE(taken.has_value());
        EXPECT_EQ(taken->request_id, 42u);
        EXPECT_FALSE(connection.TakePendingRpc(42).has_value());
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, RdmaConnectionConcurrentCallsProduceDistinctPendingIds)
    {
        constexpr int kThreadCount = 4;
        constexpr int kCallsPerThread = 25;
        constexpr int kTotalCalls = kThreadCount * kCallsPerThread;

        std::vector<std::unique_ptr<TestRpcController>> controllers;
        std::vector<std::unique_ptr<raft::rdma::ProbeRequest>> requests;
        std::vector<std::unique_ptr<raft::rdma::ProbeResponse>> responses;
        std::vector<std::unique_ptr<CountingClosure>> dones;
        for (int index = 0; index < kTotalCalls; ++index)
        {
            controllers.push_back(std::make_unique<TestRpcController>());
            requests.push_back(std::make_unique<raft::rdma::ProbeRequest>());
            responses.push_back(std::make_unique<raft::rdma::ProbeResponse>());
            dones.push_back(std::make_unique<CountingClosure>());
        }

        RecordingRdmaConnection connection;
        std::atomic<bool> start{false};
        std::vector<std::thread> threads;
        threads.reserve(kThreadCount);

        for (int thread_index = 0; thread_index < kThreadCount; ++thread_index)
        {
            threads.emplace_back([&connection, &start, &controllers, &requests, &responses, &dones, thread_index]
                                 {
                                     while (!start.load())
                                     {
                                     }
                                     raft::rdma::RdmaControlService::Stub stub(&connection);
                                     for (int call = 0; call < kCallsPerThread; ++call)
                                     {
                                         const int index = thread_index * kCallsPerThread + call;
                                         requests[index]->set_probe_id(static_cast<std::uint64_t>(index + 1));
                                         stub.Probe(controllers[index].get(),
                                                    requests[index].get(),
                                                    responses[index].get(),
                                                    dones[index].get());
                                     }
                                 });
        }

        start.store(true);
        for (std::thread& thread : threads)
        {
            thread.join();
        }

        EXPECT_EQ(connection.pending_rpc_count(), static_cast<std::size_t>(kTotalCalls));

        const std::vector<std::string> frames = connection.captured_frames();
        ASSERT_EQ(frames.size(), static_cast<std::size_t>(kTotalCalls));

        std::vector<std::uint64_t> ids;
        ids.reserve(frames.size());
        for (const std::string& frame : frames)
        {
            ASSERT_GE(frame.size(), 14u);
            ids.push_back(ReadUint64(frame, 2));
        }
        std::sort(ids.begin(), ids.end());
        EXPECT_GE(ids.front(), 1u);
        EXPECT_EQ(std::adjacent_find(ids.begin(), ids.end()), ids.end());
    }

    TEST(RdmaTransportContractTest, RdmaConnectionRemovesPendingRpcAfterSubmitFailure)
    {
        rdma::RdmaConnection connection("127.0.0.1", "0");
        raft::rdma::RdmaControlService::Stub stub(&connection);
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(77);
        raft::rdma::ProbeResponse response;
        CountingClosure done;

        stub.Probe(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_FALSE(controller.ErrorText().empty());
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, RdmaConnectionCloseFailsAllPendingRpcsExactlyOnce)
    {
        RecordingRdmaConnection connection;
        raft::rdma::RdmaControlService::Stub stub(&connection);
        TestRpcController controllers[3];
        raft::rdma::ProbeRequest requests[3];
        raft::rdma::ProbeResponse responses[3];
        CountingClosure dones[3];

        for (int index = 0; index < 3; ++index)
        {
            requests[index].set_probe_id(static_cast<std::uint64_t>(100 + index));
            stub.Probe(&controllers[index], &requests[index], &responses[index], &dones[index]);
        }
        ASSERT_EQ(connection.pending_rpc_count(), 3u);

        connection.Close();

        EXPECT_EQ(connection.pending_rpc_count(), 0u);
        for (int index = 0; index < 3; ++index)
        {
            EXPECT_EQ(dones[index].runs.load(), 1);
            EXPECT_TRUE(controllers[index].Failed());
            EXPECT_FALSE(controllers[index].ErrorText().empty());
        }

        connection.Close();
        for (int index = 0; index < 3; ++index)
        {
            EXPECT_EQ(dones[index].runs.load(), 1);
        }
    }

    TEST(RdmaTransportContractTest, RdmaConnectionRejectsNewRpcAfterClose)
    {
        RecordingRdmaConnection connection;
        connection.Close();

        raft::rdma::RdmaControlService::Stub stub(&connection);
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(88);
        raft::rdma::ProbeResponse response;
        CountingClosure done;

        stub.Probe(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_FALSE(controller.ErrorText().empty());
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
        EXPECT_EQ(connection.submissions(), 0);
    }

    TEST(RdmaTransportContractTest, RdmaConnectionDispatchesResponseAndRunsDoneOnce)
    {
        TestRpcController controller;
        raft::rdma::ProbeResponse response;
        CountingClosure done;
        RecordingRdmaConnection connection;
        raft::rdma::RdmaControlService::Stub stub(&connection);
        raft::rdma::ProbeRequest request;
        request.set_probe_id(1001);

        stub.Probe(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs.load(), 0);
        ASSERT_EQ(connection.pending_rpc_count(), 1u);

        const std::uint64_t request_id = RequestIdFromFrame(connection.captured_frame());
        const std::string frame = BuildResponseFrame(request_id, SerializeProbeResponse(1001, "matched"));

        connection.OnRpcResponse(frame.data(), frame.size());

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_FALSE(controller.Failed());
        EXPECT_EQ(response.probe_id(), 1001u);
        EXPECT_TRUE(response.ok());
        EXPECT_EQ(response.message(), "matched");
        EXPECT_EQ(connection.pending_rpc_count(), 0u);

        connection.OnRpcResponse(frame.data(), frame.size());
        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_EQ(response.message(), "matched");
    }

    TEST(RdmaTransportContractTest, RdmaConnectionMatchesOutOfOrderResponsesByRequestId)
    {
        TestRpcController controllers[3];
        raft::rdma::ProbeResponse responses[3];
        CountingClosure dones[3];
        RecordingRdmaConnection connection;
        raft::rdma::RdmaControlService::Stub stub(&connection);
        raft::rdma::ProbeRequest requests[3];

        for (int index = 0; index < 3; ++index)
        {
            requests[index].set_probe_id(static_cast<std::uint64_t>(index + 1));
            stub.Probe(&controllers[index], &requests[index], &responses[index], &dones[index]);
        }

        const std::vector<std::string> frames = connection.captured_frames();
        ASSERT_EQ(frames.size(), 3u);

        std::uint64_t ids[3];
        for (int index = 0; index < 3; ++index)
        {
            ids[index] = RequestIdFromFrame(frames[index]);
        }

        const int response_order[3] = {2, 0, 1};
        for (int step = 0; step < 3; ++step)
        {
            const int index = response_order[step];
            const std::string frame = BuildResponseFrame(
                ids[index],
                SerializeProbeResponse(static_cast<std::uint64_t>(index + 1), "response-" + std::to_string(index + 1)));
            connection.OnRpcResponse(frame.data(), frame.size());
        }

        for (int index = 0; index < 3; ++index)
        {
            EXPECT_EQ(dones[index].runs.load(), 1);
            EXPECT_FALSE(controllers[index].Failed());
            EXPECT_EQ(responses[index].probe_id(), static_cast<std::uint64_t>(index + 1));
            EXPECT_EQ(responses[index].message(), "response-" + std::to_string(index + 1));
        }
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, RdmaConnectionDropsUnknownRequestIdResponse)
    {
        TestRpcController controller;
        raft::rdma::ProbeResponse response;
        CountingClosure done;
        RecordingRdmaConnection connection;
        raft::rdma::RdmaControlService::Stub stub(&connection);
        raft::rdma::ProbeRequest request;
        request.set_probe_id(5);

        stub.Probe(&controller, &request, &response, &done);

        const std::uint64_t request_id = RequestIdFromFrame(connection.captured_frame());

        const std::string unknown = BuildResponseFrame(request_id + 1000, SerializeProbeResponse(5, "unknown"));
        connection.OnRpcResponse(unknown.data(), unknown.size());

        EXPECT_EQ(done.runs.load(), 0);
        EXPECT_FALSE(controller.Failed());
        EXPECT_EQ(response.probe_id(), 0u);
        EXPECT_EQ(connection.pending_rpc_count(), 1u);

        const std::string matching = BuildResponseFrame(request_id, SerializeProbeResponse(5, "known"));
        connection.OnRpcResponse(matching.data(), matching.size());

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_FALSE(controller.Failed());
        EXPECT_EQ(response.message(), "known");
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, RdmaConnectionFailsMalformedPayloadWithoutAffectingOtherRpc)
    {
        TestRpcController first_controller;
        raft::rdma::ProbeResponse first_response;
        CountingClosure first_done;
        TestRpcController second_controller;
        raft::rdma::ProbeResponse second_response;
        CountingClosure second_done;
        RecordingRdmaConnection connection;
        raft::rdma::RdmaControlService::Stub stub(&connection);
        raft::rdma::ProbeRequest first_request;
        first_request.set_probe_id(1);
        raft::rdma::ProbeRequest second_request;
        second_request.set_probe_id(2);

        stub.Probe(&first_controller, &first_request, &first_response, &first_done);
        stub.Probe(&second_controller, &second_request, &second_response, &second_done);

        const std::vector<std::string> frames = connection.captured_frames();
        ASSERT_EQ(frames.size(), 2u);
        const std::uint64_t first_id = RequestIdFromFrame(frames[0]);
        const std::uint64_t second_id = RequestIdFromFrame(frames[1]);

        const std::string malformed_payload(1, static_cast<char>(0x08));
        const std::string malformed = BuildResponseFrame(first_id, malformed_payload);
        connection.OnRpcResponse(malformed.data(), malformed.size());

        EXPECT_EQ(first_done.runs.load(), 1);
        EXPECT_TRUE(first_controller.Failed());
        EXPECT_FALSE(first_controller.ErrorText().empty());

        const std::string valid = BuildResponseFrame(second_id, SerializeProbeResponse(2, "second-ok"));
        connection.OnRpcResponse(valid.data(), valid.size());

        EXPECT_EQ(second_done.runs.load(), 1);
        EXPECT_FALSE(second_controller.Failed());
        EXPECT_EQ(second_response.probe_id(), 2u);
        EXPECT_EQ(second_response.message(), "second-ok");
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, RdmaConnectionDropsIllegalResponseHeaderSafely)
    {
        TestRpcController controller;
        raft::rdma::ProbeResponse response;
        CountingClosure done;
        RecordingRdmaConnection connection;
        raft::rdma::RdmaControlService::Stub stub(&connection);
        raft::rdma::ProbeRequest request;
        request.set_probe_id(3);

        stub.Probe(&controller, &request, &response, &done);

        const std::uint64_t request_id = RequestIdFromFrame(connection.captured_frame());

        const char short_header[] = {0x00, 0x01, 0x02};
        connection.OnRpcResponse(short_header, sizeof(short_header));
        connection.OnRpcResponse(nullptr, 0);

        EXPECT_EQ(done.runs.load(), 0);
        EXPECT_FALSE(controller.Failed());
        EXPECT_EQ(connection.pending_rpc_count(), 1u);

        std::string mismatch;
        AppendUint(mismatch, 0, 2);
        AppendUint(mismatch, request_id, 8);
        AppendUint(mismatch, 5, 4);
        AppendUint(mismatch, 0, 4);
        mismatch.append("ab");
        connection.OnRpcResponse(mismatch.data(), mismatch.size());

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_FALSE(controller.ErrorText().empty());
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, RdmaConnectionCompletesRequestExactlyOnceUnderResponseAndCloseRace)
    {
        for (int iteration = 0; iteration < 20; ++iteration)
        {
            TestRpcController controller;
            raft::rdma::ProbeResponse response;
            CountingClosure done;
            RecordingRdmaConnection connection;
            raft::rdma::RdmaControlService::Stub stub(&connection);
            raft::rdma::ProbeRequest request;
            request.set_probe_id(static_cast<std::uint64_t>(iteration + 1));

            stub.Probe(&controller, &request, &response, &done);

            const std::uint64_t request_id = RequestIdFromFrame(connection.captured_frame());
            const std::string frame = BuildResponseFrame(
                request_id,
                SerializeProbeResponse(static_cast<std::uint64_t>(iteration + 1), "race"));

            std::thread responder([&connection, &frame]
                                  { connection.OnRpcResponse(frame.data(), frame.size()); });
            connection.Close();
            responder.join();

            EXPECT_EQ(done.runs.load(), 1);
            EXPECT_EQ(connection.pending_rpc_count(), 0u);
        }
    }

    TEST(RdmaTransportContractTest, RdmaConnectionTransportFailureFailsAllPendingRpcs)
    {
        TestRpcController controllers[2];
        raft::rdma::ProbeResponse responses[2];
        CountingClosure dones[2];
        RecordingRdmaConnection connection;
        raft::rdma::RdmaControlService::Stub stub(&connection);
        raft::rdma::ProbeRequest requests[2];

        for (int index = 0; index < 2; ++index)
        {
            requests[index].set_probe_id(static_cast<std::uint64_t>(index + 1));
            stub.Probe(&controllers[index], &requests[index], &responses[index], &dones[index]);
        }
        ASSERT_EQ(connection.pending_rpc_count(), 2u);

        connection.OnTransportFailure("asynchronous transport failure");

        EXPECT_EQ(connection.pending_rpc_count(), 0u);
        for (int index = 0; index < 2; ++index)
        {
            EXPECT_EQ(dones[index].runs.load(), 1);
            EXPECT_TRUE(controllers[index].Failed());
            EXPECT_EQ(controllers[index].ErrorText(), "asynchronous transport failure");
        }

        TestRpcController late_controller;
        raft::rdma::ProbeResponse late_response;
        CountingClosure late_done;
        raft::rdma::ProbeRequest late_request;
        late_request.set_probe_id(99);
        stub.Probe(&late_controller, &late_request, &late_response, &late_done);

        EXPECT_EQ(late_done.runs.load(), 1);
        EXPECT_TRUE(late_controller.Failed());
        EXPECT_EQ(connection.submissions(), 2);
    }

#endif

#if defined(CQUPT_RDMA_CONTRACT_HAS_CONTROLLER)

    class ReentrantCancelClosure final : public google::protobuf::Closure
    {
    public:
        explicit ReentrantCancelClosure(rdma::RdmaRpcController& controller)
            : controller_(controller)
        {
        }

        void Run() override
        {
            observed_canceled = controller_.IsCanceled();
            observed_failed = controller_.Failed();
            observed_error = controller_.ErrorText();
            runs.fetch_add(1, std::memory_order_acq_rel);
        }

        std::atomic<int> runs{0};
        std::atomic<bool> observed_canceled{false};
        std::atomic<bool> observed_failed{false};
        std::string observed_error;

    private:
        rdma::RdmaRpcController& controller_;
    };

    TEST(RdmaTransportContractTest, RdmaRpcControllerStartsInCleanState)
    {
        rdma::RdmaRpcController controller;

        EXPECT_FALSE(controller.Failed());
        EXPECT_TRUE(controller.ErrorText().empty());
        EXPECT_FALSE(controller.IsCanceled());
    }

    TEST(RdmaTransportContractTest, RdmaRpcControllerSetFailedStoresReason)
    {
        rdma::RdmaRpcController controller;

        controller.SetFailed("RDMA send failed");

        EXPECT_TRUE(controller.Failed());
        EXPECT_EQ(controller.ErrorText(), "RDMA send failed");
        EXPECT_FALSE(controller.IsCanceled());
    }

    TEST(RdmaTransportContractTest, RdmaRpcControllerResetRestoresInitialState)
    {
        rdma::RdmaRpcController controller;
        controller.SetFailed("RDMA send failed");
        controller.StartCancel();

        CountingClosure callback;
        controller.NotifyOnCancel(&callback);
        EXPECT_EQ(callback.runs.load(), 1);

        controller.Reset();

        EXPECT_FALSE(controller.Failed());
        EXPECT_TRUE(controller.ErrorText().empty());
        EXPECT_FALSE(controller.IsCanceled());

        controller.StartCancel();
        EXPECT_EQ(callback.runs.load(), 1);
    }

    TEST(RdmaTransportContractTest, RdmaRpcControllerStartCancelSetsCanceled)
    {
        rdma::RdmaRpcController controller;

        controller.StartCancel();

        EXPECT_TRUE(controller.IsCanceled());
        EXPECT_FALSE(controller.Failed());
    }

    TEST(RdmaTransportContractTest, RdmaRpcControllerNotifiesCallbacksRegisteredBeforeCancel)
    {
        rdma::RdmaRpcController controller;
        CountingClosure first;
        CountingClosure second;
        controller.NotifyOnCancel(&first);
        controller.NotifyOnCancel(&second);

        controller.StartCancel();

        EXPECT_EQ(first.runs.load(), 1);
        EXPECT_EQ(second.runs.load(), 1);

        controller.StartCancel();
        EXPECT_EQ(first.runs.load(), 1);
        EXPECT_EQ(second.runs.load(), 1);
    }

    TEST(RdmaTransportContractTest, RdmaRpcControllerNotifiesCallbackRegisteredAfterCancel)
    {
        rdma::RdmaRpcController controller;
        controller.StartCancel();

        CountingClosure callback;
        controller.NotifyOnCancel(&callback);

        EXPECT_EQ(callback.runs.load(), 1);

        controller.StartCancel();
        EXPECT_EQ(callback.runs.load(), 1);
    }

    TEST(RdmaTransportContractTest, RdmaRpcControllerRunsCancelCallbackWithoutHoldingLock)
    {
        rdma::RdmaRpcController controller;
        ReentrantCancelClosure callback(controller);
        controller.NotifyOnCancel(&callback);

        controller.StartCancel();

        EXPECT_EQ(callback.runs.load(), 1);
        EXPECT_TRUE(callback.observed_canceled.load());
        EXPECT_FALSE(callback.observed_failed.load());
        EXPECT_TRUE(callback.observed_error.empty());
    }

    TEST(RdmaTransportContractTest, RdmaRpcControllerConcurrentAccessDoesNotRace)
    {
        rdma::RdmaRpcController controller;
        constexpr int kThreadCount = 4;
        constexpr int kIterations = 200;
        std::atomic<bool> start{false};
        std::vector<std::thread> threads;
        threads.reserve(kThreadCount);

        for (int index = 0; index < kThreadCount; ++index)
        {
            threads.emplace_back([&controller, &start, index]
                                 {
                                     while (!start.load())
                                     {
                                     }
                                     for (int iteration = 0; iteration < kIterations; ++iteration)
                                     {
                                         if (index % 2 == 0)
                                         {
                                             controller.SetFailed("failure-" + std::to_string(iteration));
                                         }
                                         else
                                         {
                                             (void)controller.Failed();
                                             (void)controller.ErrorText();
                                         }
                                         (void)controller.IsCanceled();
                                     }
                                 });
        }

        start.store(true);
        for (std::thread& thread : threads)
        {
            thread.join();
        }

        EXPECT_TRUE(controller.Failed());
        EXPECT_FALSE(controller.ErrorText().empty());
        EXPECT_FALSE(controller.IsCanceled());
    }

#if defined(CQUPT_RDMA_CONTRACT_HAS_CONNECTION)

    TEST(RdmaTransportContractTest, RdmaConnectionReportsImmediateFailureThroughRdmaRpcController)
    {
        rdma::RdmaConnection connection("127.0.0.1", "0");
        raft::rdma::RdmaControlService::Stub stub(&connection);
        rdma::RdmaRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(11);
        raft::rdma::ProbeResponse response;
        CountingClosure done;

        stub.Probe(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_FALSE(controller.ErrorText().empty());
        EXPECT_EQ(response.probe_id(), 0u);
    }

#endif

#endif

#if defined(CQUPT_RDMA_CONTRACT_HAS_MEMORY_REGION)

    TEST(RdmaTransportContractTest, RdmaMemoryRegionAllocateRejectsZeroSize)
    {
        std::string error;
        const std::unique_ptr<rdma::RdmaMemoryRegion> region = rdma::RdmaMemoryRegion::Allocate(0, &error);

        EXPECT_EQ(region, nullptr);
        EXPECT_FALSE(error.empty());
    }

    TEST(RdmaTransportContractTest, RdmaMemoryRegionOwnsBufferUntilRelease)
    {
        std::string error;
        std::unique_ptr<rdma::RdmaMemoryRegion> region = rdma::RdmaMemoryRegion::Allocate(4096, &error);
        ASSERT_NE(region, nullptr) << error;

        EXPECT_NE(region->data(), nullptr);
        EXPECT_EQ(region->size(), 4096u);
        EXPECT_EQ(region->lkey(), 0u);
        EXPECT_EQ(region->rkey(), 0u);
        EXPECT_EQ(region->native_handle(), nullptr);
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kAllocated);

        ASSERT_TRUE(region->Release(&error)) << error;
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kReleased);
        EXPECT_EQ(region->data(), nullptr);
        EXPECT_EQ(region->size(), 0u);

        EXPECT_TRUE(region->Release(&error));
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kReleased);
    }

    TEST(RdmaTransportContractTest, RdmaMemoryRegionRegisterWithoutProtectionDomainFailsWithoutLeak)
    {
        std::string error;
        std::unique_ptr<rdma::RdmaMemoryRegion> region = rdma::RdmaMemoryRegion::Allocate(1024, &error);
        ASSERT_NE(region, nullptr) << error;

        EXPECT_FALSE(region->Register(nullptr, 0x1, &error));
        EXPECT_FALSE(error.empty());
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kAllocated);
        EXPECT_NE(region->data(), nullptr);
        EXPECT_EQ(region->size(), 1024u);

        error.clear();
        ASSERT_TRUE(region->Release(&error)) << error;
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kReleased);
    }

    TEST(RdmaTransportContractTest, RdmaMemoryRegionDeregisterAndReleaseAreIdempotent)
    {
        std::string error;
        std::unique_ptr<rdma::RdmaMemoryRegion> region = rdma::RdmaMemoryRegion::Allocate(256, &error);
        ASSERT_NE(region, nullptr) << error;

        EXPECT_TRUE(region->Deregister(&error));
        EXPECT_TRUE(region->Deregister(&error));
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kDeregistered);

        EXPECT_TRUE(region->Release(&error));
        EXPECT_TRUE(region->Release(&error));
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kReleased);
    }

#if defined(CQUPT_RDMA_CONTRACT_HAS_VERBS)

    class IbvProtectionDomainScope
    {
    public:
        bool Open(std::string* error)
        {
            int device_count = 0;
            devices_ = ibv_get_device_list(&device_count);
            if (devices_ == nullptr || device_count <= 0)
            {
                if (error != nullptr)
                {
                    *error = "no RDMA device is available in this environment";
                }
                return false;
            }

            context_ = ibv_open_device(devices_[0]);
            if (context_ == nullptr)
            {
                if (error != nullptr)
                {
                    *error = "ibv_open_device failed for the first RDMA device";
                }
                return false;
            }

            pd_ = ibv_alloc_pd(context_);
            if (pd_ == nullptr)
            {
                if (error != nullptr)
                {
                    *error = "ibv_alloc_pd failed";
                }
                return false;
            }
            return true;
        }

        ~IbvProtectionDomainScope()
        {
            if (pd_ != nullptr)
            {
                ibv_dealloc_pd(pd_);
            }
            if (context_ != nullptr)
            {
                ibv_close_device(context_);
            }
            if (devices_ != nullptr)
            {
                ibv_free_device_list(devices_);
            }
        }

        ibv_pd* pd() const
        {
            return pd_;
        }

    private:
        ibv_device** devices_ = nullptr;
        ibv_context* context_ = nullptr;
        ibv_pd* pd_ = nullptr;
    };

    TEST(RdmaTransportContractTest, RdmaMemoryRegionRegistersWithLocalWriteAccess)
    {
        IbvProtectionDomainScope scope;
        std::string error;
        if (!scope.Open(&error))
        {
            GTEST_SKIP() << error;
        }

        std::unique_ptr<rdma::RdmaMemoryRegion> region = rdma::RdmaMemoryRegion::Allocate(4096, &error);
        ASSERT_NE(region, nullptr) << error;

        ASSERT_TRUE(region->Register(scope.pd(), IBV_ACCESS_LOCAL_WRITE, &error)) << error;
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kRegistered);
        EXPECT_NE(region->native_handle(), nullptr);
        EXPECT_NE(region->lkey(), 0u);
        EXPECT_NE(region->rkey(), 0u);
        EXPECT_NE(region->data(), nullptr);
        EXPECT_EQ(region->size(), 4096u);

        ASSERT_TRUE(region->Deregister(&error)) << error;
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kDeregistered);
        EXPECT_EQ(region->lkey(), 0u);
        EXPECT_EQ(region->rkey(), 0u);
        EXPECT_EQ(region->native_handle(), nullptr);

        ASSERT_TRUE(region->Release(&error)) << error;
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kReleased);
    }

    TEST(RdmaTransportContractTest, RdmaMemoryRegionRegistersWithRemoteReadAccessForPullSource)
    {
        IbvProtectionDomainScope scope;
        std::string error;
        if (!scope.Open(&error))
        {
            GTEST_SKIP() << error;
        }

        std::unique_ptr<rdma::RdmaMemoryRegion> region = rdma::RdmaMemoryRegion::Allocate(8192, &error);
        ASSERT_NE(region, nullptr) << error;

        ASSERT_TRUE(region->Register(scope.pd(), IBV_ACCESS_REMOTE_READ, &error)) << error;
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kRegistered);
        EXPECT_NE(region->rkey(), 0u);

        ASSERT_TRUE(region->Release(&error)) << error;
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kReleased);
        EXPECT_TRUE(region->Release(&error));
    }

    TEST(RdmaTransportContractTest, RdmaMemoryRegionRegistersWithRemoteWriteAccessForPushTarget)
    {
        IbvProtectionDomainScope scope;
        std::string error;
        if (!scope.Open(&error))
        {
            GTEST_SKIP() << error;
        }

        std::unique_ptr<rdma::RdmaMemoryRegion> region = rdma::RdmaMemoryRegion::Allocate(4096, &error);
        ASSERT_NE(region, nullptr) << error;

        ASSERT_TRUE(region->Register(scope.pd(), IBV_ACCESS_REMOTE_WRITE, &error)) << error;
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kRegistered);
        EXPECT_NE(region->rkey(), 0u);

        ASSERT_TRUE(region->Release(&error)) << error;
        EXPECT_EQ(region->state(), rdma::RdmaMemoryRegionState::kReleased);
    }

#endif

#endif

#if defined(CQUPT_RDMA_CONTRACT_HAS_SLOT_POOL)

    class FakeSlotMemoryProvider final : public rdma::SlotMemoryProvider
    {
    public:
        std::unique_ptr<rdma::RdmaMemoryRegion> AllocateSlotRegion(std::size_t size,
                                                                   std::string* error) override
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++calls_;
            if (fail_after_ >= 0 && static_cast<int>(calls_) > fail_after_)
            {
                if (error != nullptr)
                {
                    *error = "simulated slot region failure";
                }
                return nullptr;
            }
            return rdma::RdmaMemoryRegion::Allocate(size, error);
        }

        void FailAfter(int successful_allocations)
        {
            std::lock_guard<std::mutex> lock(mutex_);
            fail_after_ = successful_allocations;
        }

        int calls() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return calls_;
        }

    private:
        mutable std::mutex mutex_;
        int calls_ = 0;
        int fail_after_ = -1;
    };

    std::unique_ptr<rdma::ClientSlotPool> MakeSlotPool(FakeSlotMemoryProvider& provider,
                                                       std::size_t slot_count,
                                                       std::size_t slot_capacity,
                                                       std::uint64_t connection_generation,
                                                       std::uint64_t pool_generation,
                                                       const std::string& storage_node_id,
                                                       std::string* error,
                                                       const std::string& client_id = {})
    {
        rdma::SlotPoolOptions options;
        options.slot_count = slot_count;
        options.slot_capacity = slot_capacity;
        options.connection_generation = connection_generation;
        options.pool_generation = pool_generation;
        options.storage_node_id = storage_node_id;
        options.client_id = client_id;
        return rdma::ClientSlotPool::Create(&provider, options, error);
    }

    rdma::RemoteSlotPool MakeRemotePool(const rdma::ClientSlotPool& pool)
    {
        rdma::RemoteSlotPool remote;
        remote.storage_node_id = pool.storage_node_id();
        remote.client_id = pool.client_id();
        remote.connection_generation = pool.connection_generation();
        remote.pool_generation = pool.pool_generation();
        remote.slots = pool.Snapshot();
        return remote;
    }

    rdma::RemoteSlotPool MakeSyntheticRemotePool(const std::string& storage_node_id,
                                                 const std::uint64_t pool_generation,
                                                 const std::size_t slot_count,
                                                 const std::uint32_t rkey_base = 7)
    {
        rdma::RemoteSlotPool pool;
        pool.storage_node_id = storage_node_id;
        pool.connection_generation = 1;
        pool.pool_generation = pool_generation;
        for (std::size_t index = 0; index < slot_count; ++index)
        {
            rdma::RemoteSlot slot;
            slot.slot_id = static_cast<std::uint32_t>(index);
            slot.remote_addr = 4096U + index * 1024U;
            slot.rkey = rkey_base + static_cast<std::uint32_t>(index);
            slot.capacity = 1024;
            slot.generation = pool_generation;
            slot.state = rdma::SlotState::kFree;
            pool.slots.push_back(slot);
        }
        return pool;
    }

    TEST(RdmaTransportContractTest, SlotPoolCreatesFixedSlotsWithOwnedRegions)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 3, 4096, 1, 1, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        EXPECT_TRUE(pool->valid());
        EXPECT_EQ(pool->slot_count(), 3u);
        EXPECT_EQ(pool->slot_capacity(), 4096u);
        EXPECT_EQ(pool->connection_generation(), 1u);
        EXPECT_EQ(pool->pool_generation(), 1u);
        EXPECT_EQ(pool->storage_node_id(), "storage-node-1");
        EXPECT_EQ(provider.calls(), 3);

        const std::vector<rdma::RemoteSlot> slots = pool->Snapshot();
        ASSERT_EQ(slots.size(), 3u);
        for (std::size_t index = 0; index < slots.size(); ++index)
        {
            EXPECT_EQ(slots[index].slot_id, static_cast<std::uint32_t>(index));
            EXPECT_NE(slots[index].remote_addr, 0u);
            EXPECT_EQ(slots[index].capacity, 4096u);
            EXPECT_EQ(slots[index].generation, 1u);
            EXPECT_EQ(slots[index].state, rdma::SlotState::kFree);
            EXPECT_NE(pool->slot_data(slots[index].slot_id), nullptr);
        }
    }

    TEST(RdmaTransportContractTest, SlotPoolRequiresProviderAndValidOptions)
    {
        std::string error;
        rdma::SlotPoolOptions options;
        options.slot_count = 1;
        options.slot_capacity = 4096;
        options.connection_generation = 1;
        options.pool_generation = 1;
        options.storage_node_id = "storage-node-1";

        EXPECT_EQ(rdma::ClientSlotPool::Create(nullptr, options, &error), nullptr);
        EXPECT_FALSE(error.empty());

        FakeSlotMemoryProvider provider;
        rdma::SlotPoolOptions invalid = options;
        invalid.slot_count = 0;
        EXPECT_EQ(rdma::ClientSlotPool::Create(&provider, invalid, &error), nullptr);

        invalid = options;
        invalid.slot_capacity = 0;
        EXPECT_EQ(rdma::ClientSlotPool::Create(&provider, invalid, &error), nullptr);

        invalid = options;
        invalid.pool_generation = 0;
        EXPECT_EQ(rdma::ClientSlotPool::Create(&provider, invalid, &error), nullptr);

        invalid = options;
        invalid.storage_node_id.clear();
        EXPECT_EQ(rdma::ClientSlotPool::Create(&provider, invalid, &error), nullptr);
        EXPECT_EQ(provider.calls(), 0);
    }

    TEST(RdmaTransportContractTest, SlotPoolAllocationFailureCleansUpCreatedSlots)
    {
        FakeSlotMemoryProvider provider;
        provider.FailAfter(1);

        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 3, 4096, 1, 1, "storage-node-1", &error);

        EXPECT_EQ(pool, nullptr);
        EXPECT_EQ(error, "simulated slot region failure");
        EXPECT_EQ(provider.calls(), 2);
    }

    TEST(RdmaTransportContractTest, SlotPoolStateMachineTransitions)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 1, 1, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        ASSERT_TRUE(pool->MarkReady(0, 1, &error)) << error;
        EXPECT_EQ(pool->Slot(0)->state, rdma::SlotState::kReady);

        ASSERT_TRUE(pool->BeginFlushing(0, 1, &error)) << error;
        EXPECT_EQ(pool->Slot(0)->state, rdma::SlotState::kFlushing);

        ASSERT_TRUE(pool->ReleaseSlot(0, 1, &error)) << error;
        EXPECT_EQ(pool->Slot(0)->state, rdma::SlotState::kFree);

        ASSERT_TRUE(pool->MarkReady(1, 1, &error)) << error;
        ASSERT_TRUE(pool->AbortReady(1, 1, &error)) << error;
        EXPECT_EQ(pool->Slot(1)->state, rdma::SlotState::kFree);
    }

    TEST(RdmaTransportContractTest, SlotPoolRejectsIllegalTransitionsAndStaleGeneration)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 5, 9, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        EXPECT_FALSE(pool->BeginFlushing(0, 9, &error));
        EXPECT_FALSE(error.empty());

        EXPECT_FALSE(pool->MarkReady(0, 8, &error));
        EXPECT_FALSE(error.empty());

        EXPECT_FALSE(pool->MarkReady(7, 9, &error));
        EXPECT_FALSE(error.empty());

        EXPECT_FALSE(pool->ReleaseSlot(0, 9, &error));
        EXPECT_FALSE(error.empty());

        ASSERT_TRUE(pool->MarkReady(0, 9, &error)) << error;
        EXPECT_FALSE(pool->MarkReady(0, 9, &error));
        EXPECT_FALSE(pool->AbortReady(1, 9, &error));
        EXPECT_EQ(pool->Slot(0)->state, rdma::SlotState::kReady);
    }

    TEST(RdmaTransportContractTest, SlotPoolInvalidateRejectsFurtherUse)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 1, 1, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        pool->Invalidate();

        EXPECT_FALSE(pool->valid());
        EXPECT_TRUE(pool->Snapshot().empty());
        EXPECT_FALSE(pool->Slot(0).has_value());
        EXPECT_EQ(pool->slot_data(0), nullptr);
        EXPECT_FALSE(pool->MarkReady(0, 1, &error));
        EXPECT_FALSE(error.empty());
    }

    TEST(RdmaTransportContractTest, RemoteSlotMapSelectsCapacitySufficientFreeSlotAndMarksWriting)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 3, 4096, 1, 1, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;
        EXPECT_EQ(map.free_slot_count("storage-node-1"), 3u);

        const std::optional<rdma::RemoteSlot> first = map.SelectFreeSlot("storage-node-1", 1024, &error);
        ASSERT_TRUE(first.has_value()) << error;
        EXPECT_EQ(first->slot_id, 0u);
        EXPECT_EQ(first->state, rdma::SlotState::kWriting);
        EXPECT_EQ(map.Slot("storage-node-1", 0)->state, rdma::SlotState::kWriting);
        EXPECT_EQ(map.free_slot_count("storage-node-1"), 2u);

        const std::optional<rdma::RemoteSlot> second = map.SelectFreeSlot("storage-node-1", 4096, &error);
        ASSERT_TRUE(second.has_value()) << error;
        EXPECT_EQ(second->slot_id, 1u);
    }

    TEST(RdmaTransportContractTest, RemoteSlotMapConcurrentSelectionHasNoDuplicates)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 8, 4096, 1, 1, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;

        std::mutex selected_mutex;
        std::vector<std::uint32_t> selected;
        std::vector<std::thread> threads;
        for (int index = 0; index < 8; ++index)
        {
            threads.emplace_back([&map, &selected_mutex, &selected]
                                 {
                                     std::string select_error;
                                     const std::optional<rdma::RemoteSlot> slot =
                                         map.SelectFreeSlot("storage-node-1", 1, &select_error);
                                     if (slot.has_value())
                                     {
                                         std::lock_guard<std::mutex> lock(selected_mutex);
                                         selected.push_back(slot->slot_id);
                                     }
                                 });
        }
        for (std::thread& thread : threads)
        {
            thread.join();
        }

        ASSERT_EQ(selected.size(), 8u);
        std::sort(selected.begin(), selected.end());
        EXPECT_EQ(std::adjacent_find(selected.begin(), selected.end()), selected.end());
        EXPECT_EQ(map.free_slot_count("storage-node-1"), 0u);
    }

    TEST(RdmaTransportContractTest, RemoteSlotMapStoresPoolsPerStorageNodeWithIsolation)
    {
        FakeSlotMemoryProvider provider_a;
        FakeSlotMemoryProvider provider_b;
        std::string error;

        std::unique_ptr<rdma::ClientSlotPool> pool_a =
            MakeSlotPool(provider_a, 2, 4096, 1, 1, "storage-node-a", &error);
        ASSERT_NE(pool_a, nullptr) << error;
        std::unique_ptr<rdma::ClientSlotPool> pool_b =
            MakeSlotPool(provider_b, 2, 4096, 1, 1, "storage-node-b", &error);
        ASSERT_NE(pool_b, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool_a), &error)) << error;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool_b), &error)) << error;

        const std::optional<rdma::RemoteSlot> selected_a = map.SelectFreeSlot("storage-node-a", 1, &error);
        ASSERT_TRUE(selected_a.has_value()) << error;
        EXPECT_EQ(map.free_slot_count("storage-node-a"), 1u);
        EXPECT_EQ(map.free_slot_count("storage-node-b"), 2u);
        EXPECT_EQ(map.Slot("storage-node-b", selected_a->slot_id)->state, rdma::SlotState::kFree);

        EXPECT_NE(map.Slot("storage-node-a", 0)->remote_addr, map.Slot("storage-node-b", 0)->remote_addr);
    }

    TEST(RdmaTransportContractTest, RemoteSlotMapRejectsInsufficientCapacityAndExhaustion)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 100, 1, 1, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;

        EXPECT_FALSE(map.SelectFreeSlot("storage-node-1", 101, &error).has_value());
        EXPECT_NE(error.find("sufficient capacity"), std::string::npos);

        ASSERT_TRUE(map.SelectFreeSlot("storage-node-1", 100, &error).has_value()) << error;
        ASSERT_TRUE(map.SelectFreeSlot("storage-node-1", 100, &error).has_value()) << error;

        EXPECT_FALSE(map.SelectFreeSlot("storage-node-1", 1, &error).has_value());
        EXPECT_NE(error.find("no free slot available"), std::string::npos);
        EXPECT_EQ(map.free_slot_count("storage-node-1"), 0u);
    }

    TEST(RdmaTransportContractTest, RemoteSlotMapRejectsStaleConnectionAndPoolGenerations)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 5, 7, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;

        EXPECT_TRUE(map.ValidateGenerations("storage-node-1", 5, 7, &error));

        EXPECT_FALSE(map.ValidateGenerations("storage-node-1", 4, 7, &error));
        EXPECT_NE(error.find("connection generation"), std::string::npos);

        EXPECT_FALSE(map.ValidateGenerations("storage-node-1", 5, 6, &error));
        EXPECT_NE(error.find("pool generation"), std::string::npos);

        EXPECT_FALSE(map.ValidateGenerations("storage-node-missing", 5, 7, &error));
    }

    TEST(RdmaTransportContractTest, RemoteSlotMapRejectsPoolWithMismatchedSlotGeneration)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 1, 4, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotPool remote = MakeRemotePool(*pool);
        remote.slots[0].generation = 3;

        rdma::RemoteSlotMap map;
        EXPECT_FALSE(map.StorePool(std::move(remote), &error));
        EXPECT_FALSE(error.empty());
        EXPECT_FALSE(map.HasPool("storage-node-1"));
    }

    TEST(RdmaTransportContractTest, RemoteSlotMapInvalidationDropsStoredSlots)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 1, 1, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;
        ASSERT_TRUE(map.SelectFreeSlot("storage-node-1", 1, &error).has_value()) << error;

        map.InvalidatePool("storage-node-1");

        EXPECT_FALSE(map.HasPool("storage-node-1"));
        EXPECT_FALSE(map.SelectFreeSlot("storage-node-1", 1, &error).has_value());
        EXPECT_FALSE(map.Slot("storage-node-1", 0).has_value());
        EXPECT_EQ(map.free_slot_count("storage-node-1"), 0u);
    }

    TEST(RdmaTransportContractTest, RemoteSlotMapIsClientScopedAndBounded)
    {
        FakeSlotMemoryProvider provider;
        std::string error;

        std::unique_ptr<rdma::ClientSlotPool> owned =
            MakeSlotPool(provider, 2, 4096, 1, 1, "storage-node-1", &error, "client-1");
        ASSERT_NE(owned, nullptr) << error;
        EXPECT_EQ(owned->client_id(), "client-1");

        rdma::RemoteSlotMap scoped("client-1");
        ASSERT_TRUE(scoped.StorePool(MakeRemotePool(*owned), &error)) << error;
        EXPECT_TRUE(scoped.HasPool("storage-node-1"));

        // 另一个 Client 的池不得进入当前 Client 的镜像。
        rdma::RemoteSlotPool foreign = MakeSyntheticRemotePool("storage-node-2", 1, 2);
        foreign.client_id = "client-2";
        EXPECT_FALSE(scoped.StorePool(foreign, &error));
        EXPECT_NE(error.find("different client"), std::string::npos);
        EXPECT_FALSE(scoped.HasPool("storage-node-2"));

        // 未声明归属的池同样不被绑定 Client 的镜像接受。
        rdma::RemoteSlotPool anonymous = MakeSyntheticRemotePool("storage-node-3", 1, 2);
        EXPECT_FALSE(scoped.StorePool(anonymous, &error));
        EXPECT_FALSE(scoped.HasPool("storage-node-3"));

        // 未绑定 Client 的旧用法仍拒绝同节点切换归属 Client。
        rdma::RemoteSlotMap unscoped;
        rdma::RemoteSlotPool first = MakeSyntheticRemotePool("storage-node-4", 1, 1);
        first.client_id = "client-1";
        ASSERT_TRUE(unscoped.StorePool(first, &error)) << error;
        rdma::RemoteSlotPool second = first;
        second.client_id = "client-2";
        EXPECT_FALSE(unscoped.StorePool(second, &error));
        EXPECT_EQ(unscoped.GetPool("storage-node-4")->client_id, "client-1");

        // 池槽位数有上限。
        rdma::RemoteSlotMap bounded_slots;
        rdma::RemoteSlotPool oversized = MakeSyntheticRemotePool(
            "storage-node-5", 1, rdma::kMaxRemoteSlotMapSlotsPerPool + 1);
        EXPECT_FALSE(bounded_slots.StorePool(std::move(oversized), &error));
        EXPECT_NE(error.find("bounded"), std::string::npos);

        rdma::SlotPoolOptions huge_options;
        huge_options.slot_count = rdma::kMaxRemoteSlotMapSlotsPerPool + 1;
        huge_options.slot_capacity = 4096;
        huge_options.connection_generation = 1;
        huge_options.pool_generation = 1;
        huge_options.storage_node_id = "storage-node-6";
        EXPECT_EQ(rdma::ClientSlotPool::Create(&provider, huge_options, &error), nullptr);
        EXPECT_NE(error.find("bounded"), std::string::npos);

        // 跟踪的 StorageNode 数量有上限。
        rdma::RemoteSlotMap bounded_nodes;
        for (std::size_t index = 0; index < rdma::kMaxRemoteSlotMapNodes; ++index)
        {
            ASSERT_TRUE(bounded_nodes.StorePool(
                MakeSyntheticRemotePool("node-" + std::to_string(index), 1, 1), &error))
                << error;
        }
        EXPECT_FALSE(bounded_nodes.StorePool(
            MakeSyntheticRemotePool("node-overflow", 1, 1), &error));
        EXPECT_NE(error.find("bounded storage node"), std::string::npos);
        EXPECT_FALSE(bounded_nodes.HasPool("node-overflow"));
    }

    TEST(RdmaTransportContractTest,
         RemoteSlotMapReusesSameGenerationAndRefreshesAfterInvalidation)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 1, 1, "storage-node-1", &error, "client-1");
        ASSERT_NE(pool, nullptr) << error;

        int fetch_calls = 0;
        std::vector<rdma::RemoteSlotPool> refresh_results;
        rdma::RemoteSlotMap map("client-1");
        map.SetPoolFetcher(
            [&](const std::string& storage_node_id, std::string* fetch_error)
                -> std::optional<rdma::RemoteSlotPool>
            {
                ++fetch_calls;
                if (refresh_results.empty())
                {
                    if (fetch_error != nullptr)
                    {
                        *fetch_error = "no refreshed pool available";
                    }
                    return std::nullopt;
                }
                rdma::RemoteSlotPool next = std::move(refresh_results.front());
                refresh_results.erase(refresh_results.begin());
                next.storage_node_id = storage_node_id;
                return next;
            });

        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;

        // 同世代重发（服务端状态全 FREE）：不得覆盖本地 WRITING 选择。
        ASSERT_TRUE(map.SelectFreeSlot("storage-node-1", 1024, &error).has_value()) << error;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;
        EXPECT_EQ(map.Slot("storage-node-1", 0)->state, rdma::SlotState::kWriting);

        // 已有有效池时，选择槽位和 EnsurePool 都不发起任何拉取/所有权 RPC。
        ASSERT_TRUE(map.SelectFreeSlot("storage-node-1", 1024, &error).has_value()) << error;
        ASSERT_TRUE(map.EnsurePool("storage-node-1", &error)) << error;
        EXPECT_EQ(fetch_calls, 0);
        EXPECT_EQ(map.free_slot_count("storage-node-1"), 0u);

        // 旧世代校验失败只报告不匹配，不破坏当前缓存。
        EXPECT_FALSE(map.ValidateGenerations("storage-node-1", 2, 1, &error));
        EXPECT_TRUE(map.HasPool("storage-node-1"));
        EXPECT_TRUE(map.ValidateGenerations("storage-node-1", 1, 1, &error));

        // 重连（连接世代 + 池世代更新）：新池替换旧缓存，旧本地状态全部丢弃。
        rdma::RemoteSlotPool reconnected = MakeSyntheticRemotePool("storage-node-1", 2, 2);
        reconnected.client_id = "client-1";
        reconnected.connection_generation = 2;
        ASSERT_TRUE(map.StorePool(reconnected, &error)) << error;
        EXPECT_EQ(map.GetPool("storage-node-1")->connection_generation, 2u);
        EXPECT_EQ(map.GetPool("storage-node-1")->pool_generation, 2u);
        EXPECT_EQ(map.free_slot_count("storage-node-1"), 2u);

        // 迟到的旧世代响应不得覆盖新缓存。
        ASSERT_FALSE(map.StorePool(MakeRemotePool(*pool), &error));
        EXPECT_NE(error.find("stale"), std::string::npos);
        EXPECT_EQ(map.GetPool("storage-node-1")->connection_generation, 2u);

        // 同连接内池世代更新：替换缓存。
        rdma::RemoteSlotPool next_generation = MakeSyntheticRemotePool("storage-node-1", 3, 2);
        next_generation.client_id = "client-1";
        next_generation.connection_generation = 2;
        ASSERT_TRUE(map.StorePool(next_generation, &error)) << error;
        EXPECT_EQ(map.GetPool("storage-node-1")->pool_generation, 3u);

        // 同一世代内 rkey/描述符变化：拒绝并立即失效缓存。
        rdma::RemoteSlotPool changed_rkey = MakeSyntheticRemotePool("storage-node-1", 3, 2, 99);
        changed_rkey.client_id = "client-1";
        changed_rkey.connection_generation = 2;
        EXPECT_FALSE(map.StorePool(changed_rkey, &error));
        EXPECT_NE(error.find("rkey"), std::string::npos);
        EXPECT_FALSE(map.HasPool("storage-node-1"));

        // 失效后按需刷新：无可用响应时显式失败，不留下旧描述符。
        EXPECT_FALSE(map.EnsurePool("storage-node-1", &error));
        EXPECT_EQ(fetch_calls, 1);
        EXPECT_FALSE(map.HasPool("storage-node-1"));

        // 刷新拿到新世代池：重建缓存，随后不再触发拉取。
        rdma::RemoteSlotPool refreshed = MakeSyntheticRemotePool("storage-node-1", 4, 2);
        refreshed.client_id = "client-1";
        refreshed.connection_generation = 3;
        refresh_results.push_back(refreshed);
        ASSERT_TRUE(map.EnsurePool("storage-node-1", &error)) << error;
        EXPECT_EQ(fetch_calls, 2);
        EXPECT_EQ(map.GetPool("storage-node-1")->pool_generation, 4u);
        ASSERT_TRUE(map.SelectFreeSlot("storage-node-1", 1024, &error).has_value()) << error;
        EXPECT_EQ(fetch_calls, 2);

        // 显式失效后再次刷新。
        map.InvalidatePool("storage-node-1");
        EXPECT_FALSE(map.HasPool("storage-node-1"));
        rdma::RemoteSlotPool refreshed_again = MakeSyntheticRemotePool("storage-node-1", 5, 2);
        refreshed_again.client_id = "client-1";
        refreshed_again.connection_generation = 3;
        refresh_results.push_back(refreshed_again);
        ASSERT_TRUE(map.EnsurePool("storage-node-1", &error)) << error;
        EXPECT_EQ(fetch_calls, 3);
        EXPECT_EQ(map.GetPool("storage-node-1")->pool_generation, 5u);
    }

    TEST(RdmaTransportContractTest, RemoteSlotMapExplicitInvalidationDropsSlotAndUsesFetcher)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 1, 1, "storage-node-1", &error, "client-1");
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map("client-1");
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;
        ASSERT_TRUE(map.SelectFreeSlot("storage-node-1", 1024, &error).has_value()) << error;

        // 服务端显式拒绝某个槽位：只移除该描述符，其余槽位保持可用。
        ASSERT_TRUE(map.InvalidateSlot("storage-node-1", 0, &error)) << error;
        EXPECT_FALSE(map.Slot("storage-node-1", 0).has_value());
        EXPECT_EQ(map.free_slot_count("storage-node-1"), 1u);
        EXPECT_FALSE(map.InvalidateSlot("storage-node-1", 0, &error));

        // 最后一个槽位被移除后整个池失效，等待刷新。
        ASSERT_TRUE(map.InvalidateSlot("storage-node-1", 1, &error)) << error;
        EXPECT_FALSE(map.HasPool("storage-node-1"));

        // 池失效且未注册 fetcher：显式失败，不静默成功。
        EXPECT_FALSE(map.EnsurePool("storage-node-1", &error));
        EXPECT_NE(error.find("no slot pool"), std::string::npos);

        // fetcher 返回非当前 Client 的池：拒绝。
        map.SetPoolFetcher(
            [](const std::string&, std::string*)
            {
                rdma::RemoteSlotPool foreign = MakeSyntheticRemotePool("storage-node-1", 2, 2);
                foreign.client_id = "client-2";
                return std::optional<rdma::RemoteSlotPool>(foreign);
            });
        EXPECT_FALSE(map.EnsurePool("storage-node-1", &error));
        EXPECT_NE(error.find("different client"), std::string::npos);
        EXPECT_FALSE(map.HasPool("storage-node-1"));

        // 显式失效后通过 fetcher 刷新到服务端新池，随后本地选择不再触发拉取。
        int fetch_calls = 0;
        map.SetPoolFetcher(
            [&](const std::string& storage_node_id, std::string*)
            {
                ++fetch_calls;
                rdma::RemoteSlotPool refreshed =
                    MakeSyntheticRemotePool(storage_node_id, 2, 2);
                refreshed.client_id = "client-1";
                return std::optional<rdma::RemoteSlotPool>(refreshed);
            });
        ASSERT_TRUE(map.EnsurePool("storage-node-1", &error)) << error;
        EXPECT_EQ(fetch_calls, 1);
        ASSERT_TRUE(map.SelectFreeSlot("storage-node-1", 1024, &error).has_value()) << error;
        EXPECT_EQ(fetch_calls, 1);
    }

#endif

    class RecordingFallbackStorageClient final : public storedemo::StorageTransferClient
    {
    public:
        storedemo::StorageTransferWriteResult WriteChunk(
            const storedemo::StorageTransferWriteRequest &request) override
        {
            ++write_calls;
            last_write_request = request;
            auto result = write_result;
            result.target = request.target;
            return result;
        }

        storedemo::StorageTransferReadResult ReadChunk(
            const storedemo::StorageTransferReadRequest &request) override
        {
            ++read_calls;
            last_read_request = request;
            auto result = read_result;
            result.target = request.target;
            return result;
        }

        int write_calls{0};
        int read_calls{0};
        storedemo::StorageTransferWriteResult write_result;
        storedemo::StorageTransferReadResult read_result;
        storedemo::StorageTransferWriteRequest last_write_request;
        storedemo::StorageTransferReadRequest last_read_request;
    };

    class ScriptedRdmaWriteTransport final : public storedemo::StorageRdmaWriteTransport
    {
    public:
        storedemo::StorageRdmaWriteAttempt WriteChunkAttempt(
            const storedemo::StorageTransferWriteRequest &request,
            const std::string &rdma_endpoint) override
        {
            ++attempt_calls;
            last_request = request;
            last_endpoint = rdma_endpoint;
            return next_attempt;
        }

        int attempt_calls{0};
        storedemo::StorageRdmaWriteAttempt next_attempt;
        storedemo::StorageTransferWriteRequest last_request;
        std::string last_endpoint;
    };

    storedemo::StorageTransferWriteRequest MakePreferredWriteRequest(
        const std::string &request_id,
        const std::string &endpoint)
    {
        storedemo::StorageTransferWriteRequest request;
        request.request_id = request_id;
        request.target.node_id = "store-1";
        request.target.endpoint = endpoint;
        request.identity.chunk_id = "obj~1~0";
        request.identity.object_id = "obj";
        request.identity.version = 1;
        request.identity.chunk_index = 0;
        request.expected_size = 4;
        request.expected_checksum.value = "abcdef0123456789";
        request.expected_checksum.algorithm = storedemo::ChunkChecksumAlgorithm::kSha256;
        request.payload = "data";
        return request;
    }

    TEST(RdmaTransportContractTest, PreferredRdmaFallsBackOnlyBeforeTransfer)
    {
        auto fallback = std::make_shared<RecordingFallbackStorageClient>();
        fallback->write_result.status = storedemo::StorageNodeStatusCode::kOk;
        fallback->write_result.durable = true;
        fallback->write_result.already_exists = false;

        auto preferred = std::make_shared<ScriptedRdmaWriteTransport>();
        const auto client = storedemo::CreatePreferredStorageTransferClient(
            preferred, fallback, 1000);
        ASSERT_NE(client, nullptr);

        const auto request =
            MakePreferredWriteRequest("preferred-fallback", "127.0.0.1:7301");

        // not_started：连接/传输尚未开始，允许回退。
        preferred->next_attempt = {};
        preferred->next_attempt.state =
            storedemo::StorageTransferAttemptState::kNotStarted;
        preferred->next_attempt.result.status =
            storedemo::StorageNodeStatusCode::kNodeUnavailable;
        preferred->next_attempt.result.error_detail = "rdma not connected";
        auto result = client->WriteChunk(request);
        EXPECT_TRUE(result.ok() && result.durable);
        EXPECT_EQ(fallback->write_calls, 1);
        EXPECT_EQ(preferred->attempt_calls, 1);
        EXPECT_EQ(preferred->last_endpoint, "127.0.0.1:8301");

        // rejected_before_transfer：临时 pool 耗尽、slot 容量不足、远端 buffer /
        // RDMA 资源不足等“数据操作开始前”的明确拒绝，允许回退。
        const std::vector<std::string> pre_transfer_errors = {
            "temporary slot pool exhausted",
            "no assigned slot has sufficient capacity",
            "remote buffer shortage before posting RDMA WRITE"};
        for (const auto &error : pre_transfer_errors)
        {
            preferred->next_attempt = {};
            preferred->next_attempt.state =
                storedemo::StorageTransferAttemptState::kRejectedBeforeTransfer;
            preferred->next_attempt.result.status =
                storedemo::StorageNodeStatusCode::kOverloaded;
            preferred->next_attempt.result.error_detail = error;
            result = client->WriteChunk(request);
            EXPECT_TRUE(result.ok()) << error;
        }
        EXPECT_EQ(fallback->write_calls, 4);
        EXPECT_EQ(preferred->attempt_calls, 4);
        EXPECT_EQ(std::string(storedemo::ToString(
                      storedemo::StorageTransferAttemptState::kNotStarted)),
                  "not_started");
    }

    TEST(RdmaTransportContractTest, PreferredRdmaNeverFallsBackAfterTransfer)
    {
        auto fallback = std::make_shared<RecordingFallbackStorageClient>();
        fallback->write_result.status = storedemo::StorageNodeStatusCode::kOk;
        fallback->write_result.durable = true;

        // durable_success：成功由 RDMA/Store 确认，不得再调用 fallback。
        auto durable = std::make_shared<ScriptedRdmaWriteTransport>();
        durable->next_attempt.state =
            storedemo::StorageTransferAttemptState::kDurableSuccess;
        durable->next_attempt.result.status = storedemo::StorageNodeStatusCode::kOk;
        durable->next_attempt.result.durable = true;
        auto client = storedemo::CreatePreferredStorageTransferClient(
            durable, fallback, 0);
        const auto request =
            MakePreferredWriteRequest("preferred-durable", "127.0.0.1:7301");
        auto result = client->WriteChunk(request);
        EXPECT_TRUE(result.ok() && result.durable);
        EXPECT_EQ(fallback->write_calls, 0);
        EXPECT_EQ(durable->attempt_calls, 1);

        // remote_state_uncertain：WRITE 已下发后失败/超时，禁止盲回退。
        auto uncertain = std::make_shared<ScriptedRdmaWriteTransport>();
        uncertain->next_attempt.state =
            storedemo::StorageTransferAttemptState::kRemoteStateUncertain;
        uncertain->next_attempt.result.status =
            storedemo::StorageNodeStatusCode::kTimeout;
        uncertain->next_attempt.result.error_detail =
            "connection lost after posting RDMA WRITE";
        client = storedemo::CreatePreferredStorageTransferClient(
            uncertain, fallback, 0);
        result = client->WriteChunk(request);
        EXPECT_EQ(result.status, storedemo::StorageNodeStatusCode::kTimeout);
        EXPECT_FALSE(result.ok());
        EXPECT_EQ(fallback->write_calls, 0);
        EXPECT_EQ(uncertain->attempt_calls, 1);

        // failed：非法元数据/超系统上限/摘要不匹配/身份冲突等确定性失败不回退。
        const std::vector<storedemo::StorageNodeStatusCode> definitive_errors = {
            storedemo::StorageNodeStatusCode::kInvalidArgument,
            storedemo::StorageNodeStatusCode::kChecksumMismatch,
            storedemo::StorageNodeStatusCode::kConflict};
        for (const auto status : definitive_errors)
        {
            auto failed = std::make_shared<ScriptedRdmaWriteTransport>();
            failed->next_attempt.state =
                storedemo::StorageTransferAttemptState::kFailed;
            failed->next_attempt.result.status = status;
            failed->next_attempt.result.error_detail = "definitive failure";
            client = storedemo::CreatePreferredStorageTransferClient(
                failed, fallback, 0);
            result = client->WriteChunk(request);
            EXPECT_EQ(result.status, status);
            EXPECT_FALSE(result.ok());
            EXPECT_EQ(fallback->write_calls, 0);
            EXPECT_EQ(failed->attempt_calls, 1);
        }
    }

    TEST(RdmaTransportContractTest, PreferredRdmaDerivesEndpointAndKeepsReadsOnGrpc)
    {
        auto fallback = std::make_shared<RecordingFallbackStorageClient>();
        fallback->write_result.status = storedemo::StorageNodeStatusCode::kOk;
        fallback->write_result.durable = true;
        fallback->read_result.status = storedemo::StorageNodeStatusCode::kOk;
        fallback->read_result.payload = "read-from-grpc";

        auto preferred = std::make_shared<ScriptedRdmaWriteTransport>();
        preferred->next_attempt.state =
            storedemo::StorageTransferAttemptState::kNotStarted;
        const auto client = storedemo::CreatePreferredStorageTransferClient(
            preferred, fallback, 1000);

        // 带方括号的 IPv6 host 保留方括号，仅端口加偏移。
        const auto ipv6_request =
            MakePreferredWriteRequest("preferred-ipv6", "[::1]:7301");
        const auto write_result = client->WriteChunk(ipv6_request);
        EXPECT_TRUE(write_result.ok());
        EXPECT_EQ(preferred->last_endpoint, "[::1]:8301");

        // 无法解析的目标 endpoint 不调用 RDMA 尝试，直接回退。
        const int tries_before = preferred->attempt_calls;
        const auto invalid_result = client->WriteChunk(
            MakePreferredWriteRequest("preferred-invalid-endpoint", "no-port"));
        EXPECT_TRUE(invalid_result.ok());
        EXPECT_EQ(preferred->attempt_calls, tries_before);
        EXPECT_EQ(fallback->write_calls, 2);

        // 读路径不启用 RDMA，始终走 fallback。
        storedemo::StorageTransferReadRequest read_request;
        read_request.request_id = "preferred-read";
        read_request.target.node_id = "store-1";
        read_request.target.endpoint = "127.0.0.1:7301";
        read_request.identity.chunk_id = "obj~1~0";
        const auto read_result = client->ReadChunk(read_request);
        EXPECT_TRUE(read_result.ok());
        EXPECT_EQ(read_result.payload, "read-from-grpc");
        EXPECT_EQ(fallback->read_calls, 1);
    }

    TEST(RdmaTransportContractTest, DeriveRdmaEndpointRejectsInvalidInputs)
    {
        EXPECT_EQ(storedemo::DeriveRdmaEndpoint("127.0.0.1:7301", 1000),
                  std::optional<std::string>("127.0.0.1:8301"));
        EXPECT_EQ(storedemo::DeriveRdmaEndpoint("[::1]:7301", 0),
                  std::optional<std::string>("[::1]:7301"));
        EXPECT_FALSE(storedemo::DeriveRdmaEndpoint("", 1000).has_value());
        EXPECT_FALSE(storedemo::DeriveRdmaEndpoint("127.0.0.1", 1000).has_value());
        EXPECT_FALSE(storedemo::DeriveRdmaEndpoint("127.0.0.1:0", 1000).has_value());
        EXPECT_FALSE(storedemo::DeriveRdmaEndpoint("127.0.0.1:99999", 1000).has_value());
        EXPECT_FALSE(storedemo::DeriveRdmaEndpoint("127.0.0.1:65000", 1000).has_value());
        EXPECT_FALSE(storedemo::DeriveRdmaEndpoint("::1:7301", 1000).has_value());
    }

#if CQUPT_RDMA_CONTRACT_HAS_ASYNC_IMPL

    bool HasRdmaDevice()
    {
#ifdef __linux__
        std::error_code error;
        const std::filesystem::path devices("/sys/class/infiniband");
        return std::filesystem::exists(devices, error) && !std::filesystem::is_empty(devices, error);
#else
        return false;
#endif
    }

    class DeferredProbeService final : public raft::rdma::RdmaControlService
    {
    public:
        void Probe(google::protobuf::RpcController* controller,
                   const raft::rdma::ProbeRequest* request,
                   raft::rdma::ProbeResponse* response,
                   google::protobuf::Closure* done) override
        {
            std::lock_guard<std::mutex> lock(mutex_);
            contexts_.push_back(Context{request->probe_id(), controller, response, done, false});
            cv_.notify_all();
        }

        bool WaitForPending(std::size_t count, std::chrono::milliseconds timeout)
        {
            std::unique_lock<std::mutex> lock(mutex_);
            return cv_.wait_for(lock, timeout, [&]
                                { return static_cast<std::size_t>(std::count_if(
                                             contexts_.begin(), contexts_.end(),
                                             [](const Context& context) { return !context.completed; })) >= count; });
        }

        bool Complete(uint64_t probe_id, const std::string& message)
        {
            Context context;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                auto it = std::find_if(contexts_.begin(), contexts_.end(),
                                       [&](const Context& candidate)
                                       { return candidate.probe_id == probe_id && !candidate.completed; });
                if (it == contexts_.end())
                {
                    return false;
                }
                it->completed = true;
                context = *it;
            }

            context.response->set_probe_id(probe_id);
            context.response->set_ok(true);
            context.response->set_message(message);
            if (context.done != nullptr)
            {
                context.done->Run();
            }
            return true;
        }

        bool ReplayCompletedClosure(uint64_t probe_id)
        {
            Context context;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                auto it = std::find_if(contexts_.begin(), contexts_.end(),
                                       [&](const Context& candidate)
                                       { return candidate.probe_id == probe_id && candidate.completed; });
                if (it == contexts_.end())
                {
                    return false;
                }
                context = *it;
            }

            if (context.done != nullptr)
            {
                context.done->Run();
            }
            return true;
        }

        bool Fail(uint64_t probe_id, const std::string& reason)
        {
            Context context;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                auto it = std::find_if(contexts_.begin(), contexts_.end(),
                                       [&](const Context& candidate)
                                       { return candidate.probe_id == probe_id && !candidate.completed; });
                if (it == contexts_.end())
                {
                    return false;
                }
                it->completed = true;
                context = *it;
            }

            if (context.controller != nullptr)
            {
                context.controller->SetFailed(reason);
            }
            if (context.done != nullptr)
            {
                context.done->Run();
            }
            return true;
        }

    private:
        struct Context
        {
            uint64_t probe_id;
            google::protobuf::RpcController* controller;
            raft::rdma::ProbeResponse* response;
            google::protobuf::Closure* done;
            bool completed;
        };

        std::mutex mutex_;
        std::condition_variable cv_;
        std::vector<Context> contexts_;
    };

    class LoopbackPair
    {
    public:
        bool Start(google::protobuf::Service* service, std::string* error)
        {
            server_ = std::make_unique<rdma::RdmaServer>(service);
            if (!server_->Start("", "0", error))
            {
                return false;
            }

            const std::string address = server_->bound_address();
            const std::size_t separator = address.rfind(':');
            if (separator == std::string::npos)
            {
                if (error != nullptr)
                {
                    *error = "bound address is not host:service";
                }
                return false;
            }

            connection_ = std::make_unique<rdma::RdmaConnection>(address.substr(0, separator),
                                                                 address.substr(separator + 1));
            return connection_->Connect(error);
        }

        rdma::RdmaServer& server()
        {
            return *server_;
        }

        rdma::RdmaConnection& connection()
        {
            return *connection_;
        }

    private:
        std::unique_ptr<rdma::RdmaServer> server_;
        std::unique_ptr<rdma::RdmaConnection> connection_;
    };

    bool WaitForPendingRpcs(rdma::RdmaConnection& connection,
                            std::size_t expected,
                            std::chrono::milliseconds timeout)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline)
        {
            if (connection.pending_rpc_count() == expected)
            {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        return connection.pending_rpc_count() == expected;
    }

    class InProcessConnection final : public rdma::RdmaConnection
    {
    public:
        InProcessConnection() : rdma::RdmaConnection("in-process", "0")
        {
        }

        void set_server(rdma::RdmaServer* server)
        {
            server_ = server;
        }

        void DeliverResponse(const std::string& frame)
        {
            OnRpcResponse(frame.data(), frame.size());
        }

        int submissions() const
        {
            return submissions_;
        }

        const std::string& last_request_frame() const
        {
            return last_request_frame_;
        }

    protected:
        bool SubmitFramedRequest(std::string framed_request, std::string* error) override
        {
            last_request_frame_ = framed_request;
            ++submissions_;
            if (server_ == nullptr)
            {
                if (error != nullptr)
                {
                    *error = "no server bound";
                }
                return false;
            }

            server_->OnRpcRequest(framed_request.data(), framed_request.size());
            if (error != nullptr)
            {
                error->clear();
            }
            return true;
        }

    private:
        rdma::RdmaServer* server_ = nullptr;
        std::string last_request_frame_;
        int submissions_ = 0;
    };

    class InProcessServer final : public rdma::RdmaServer
    {
    public:
        explicit InProcessServer(google::protobuf::Service* service)
            : rdma::RdmaServer(service)
        {
        }

        void set_client(InProcessConnection* client)
        {
            client_ = client;
        }

        void set_response_delivery(std::function<void(const std::string&)> delivery)
        {
            response_delivery_ = std::move(delivery);
        }

        int responses() const
        {
            return responses_;
        }

        const std::string& last_response_frame() const
        {
            return last_response_frame_;
        }

    protected:
        bool SubmitFramedResponse(std::string framed_response, std::string* error) override
        {
            last_response_frame_ = framed_response;
            ++responses_;
            if (response_delivery_)
            {
                response_delivery_(framed_response);
                if (error != nullptr)
                {
                    error->clear();
                }
                return true;
            }
            if (client_ == nullptr)
            {
                if (error != nullptr)
                {
                    *error = "no client bound";
                }
                return false;
            }

            client_->DeliverResponse(framed_response);
            if (error != nullptr)
            {
                error->clear();
            }
            return true;
        }

    private:
        InProcessConnection* client_ = nullptr;
        std::function<void(const std::string&)> response_delivery_;
        std::string last_response_frame_;
        int responses_ = 0;
    };

    class FailingProbeService final : public raft::rdma::RdmaControlService
    {
    public:
        void Probe(google::protobuf::RpcController* controller,
                   const raft::rdma::ProbeRequest*,
                   raft::rdma::ProbeResponse*,
                   google::protobuf::Closure* done) override
        {
            controller->SetFailed("service failure");
            if (done != nullptr)
            {
                done->Run();
            }
        }
    };

    std::uint32_t ResponseStatusFromFrame(const std::string& frame)
    {
        return ReadUint32(frame, 14);
    }

    TEST(RdmaTransportContractTest, InProcessSyncServiceRpcCompletesFullChain)
    {
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(42);
        raft::rdma::ProbeResponse response;
        CountingClosure done;
        RecordingProbeService service;
        InProcessServer server(&service);
        InProcessConnection connection;
        connection.set_server(&server);
        server.set_client(&connection);
        raft::rdma::RdmaControlService::Stub stub(&connection);

        stub.Probe(&controller, &request, &response, &done);

        EXPECT_EQ(service.calls(), 1);
        EXPECT_EQ(server.responses(), 1);
        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_FALSE(controller.Failed());
        EXPECT_EQ(response.probe_id(), 42u);
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
        EXPECT_EQ(server.pending_request_count(), 0u);
    }

    TEST(RdmaTransportContractTest, InProcessAsyncServiceSendsResponseOnlyAfterCompletion)
    {
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(77);
        raft::rdma::ProbeResponse response;
        CountingClosure done;
        DeferredProbeService service;
        InProcessServer server(&service);
        InProcessConnection connection;
        connection.set_server(&server);
        server.set_client(&connection);
        raft::rdma::RdmaControlService::Stub stub(&connection);

        stub.Probe(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs.load(), 0);
        EXPECT_EQ(server.responses(), 0);
        EXPECT_EQ(connection.pending_rpc_count(), 1u);
        EXPECT_EQ(server.pending_request_count(), 1u);
        ASSERT_TRUE(service.WaitForPending(1, kAsyncTimeout));

        ASSERT_TRUE(service.Complete(77, "async-ok"));

        EXPECT_EQ(server.responses(), 1);
        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_FALSE(controller.Failed());
        EXPECT_EQ(response.probe_id(), 77u);
        EXPECT_EQ(response.message(), "async-ok");
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
        EXPECT_EQ(server.pending_request_count(), 0u);
    }

    TEST(RdmaTransportContractTest, InProcessConcurrentRequestsMatchResponsesByRequestId)
    {
        constexpr int kCallCount = 8;

        TestRpcController controllers[kCallCount];
        raft::rdma::ProbeRequest requests[kCallCount];
        raft::rdma::ProbeResponse responses[kCallCount];
        CountingClosure dones[kCallCount];
        DeferredProbeService service;
        InProcessServer server(&service);
        InProcessConnection connection;
        connection.set_server(&server);
        server.set_client(&connection);
        raft::rdma::RdmaControlService::Stub stub(&connection);

        for (int index = 0; index < kCallCount; ++index)
        {
            requests[index].set_probe_id(static_cast<std::uint64_t>(index + 1));
            stub.Probe(&controllers[index], &requests[index], &responses[index], &dones[index]);
        }

        ASSERT_TRUE(service.WaitForPending(kCallCount, kAsyncTimeout));
        EXPECT_EQ(server.pending_request_count(), static_cast<std::size_t>(kCallCount));
        EXPECT_EQ(connection.pending_rpc_count(), static_cast<std::size_t>(kCallCount));

        for (int index = kCallCount - 1; index >= 0; --index)
        {
            ASSERT_TRUE(service.Complete(static_cast<std::uint64_t>(index + 1),
                                         "resp-" + std::to_string(index + 1)));
        }

        for (int index = 0; index < kCallCount; ++index)
        {
            EXPECT_EQ(dones[index].runs.load(), 1);
            EXPECT_FALSE(controllers[index].Failed());
            EXPECT_EQ(responses[index].probe_id(), static_cast<std::uint64_t>(index + 1));
            EXPECT_EQ(responses[index].message(), "resp-" + std::to_string(index + 1));
        }
        EXPECT_EQ(server.pending_request_count(), 0u);
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, InProcessUnknownMethodReturnsFailureResponse)
    {
        RecordingProbeService service;
        InProcessServer server(&service);

        std::string request_frame;
        AppendUint(request_frame, 7, 2);
        AppendUint(request_frame, 4242, 8);
        AppendUint(request_frame, 0, 4);

        server.OnRpcRequest(request_frame.data(), request_frame.size());

        EXPECT_EQ(service.calls(), 0);
        EXPECT_EQ(server.responses(), 1);
        const std::string& response = server.last_response_frame();
        ASSERT_GE(response.size(), 18u);
        EXPECT_EQ(ReadUint64(response, 2), 4242u);
        EXPECT_NE(ResponseStatusFromFrame(response), 0u);
        EXPECT_EQ(server.pending_request_count(), 0u);
    }

    TEST(RdmaTransportContractTest, InProcessMalformedRequestIsRejectedWithoutCallingService)
    {
        RecordingProbeService service;
        InProcessServer server(&service);

        std::string mismatch;
        AppendUint(mismatch, 0, 2);
        AppendUint(mismatch, 99, 8);
        AppendUint(mismatch, 5, 4);
        mismatch.append("ab");

        server.OnRpcRequest(mismatch.data(), mismatch.size());

        EXPECT_EQ(service.calls(), 0);
        EXPECT_EQ(server.responses(), 1);
        EXPECT_EQ(ReadUint64(server.last_response_frame(), 2), 99u);
        EXPECT_NE(ResponseStatusFromFrame(server.last_response_frame()), 0u);

        server.OnRpcRequest(nullptr, 0);
        const char short_frame[] = {0x01, 0x02, 0x03};
        server.OnRpcRequest(short_frame, sizeof(short_frame));

        EXPECT_EQ(service.calls(), 0);
        EXPECT_EQ(server.responses(), 1);
    }

    TEST(RdmaTransportContractTest, InProcessServiceFailurePropagatesToClientController)
    {
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(5);
        raft::rdma::ProbeResponse response;
        CountingClosure done;
        FailingProbeService service;
        InProcessServer server(&service);
        InProcessConnection connection;
        connection.set_server(&server);
        server.set_client(&connection);
        raft::rdma::RdmaControlService::Stub stub(&connection);

        stub.Probe(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_EQ(controller.ErrorText(), "service failure");
        EXPECT_EQ(server.responses(), 1);
        EXPECT_EQ(server.pending_request_count(), 0u);
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, InProcessLateResponseForClosedClientIsDropped)
    {
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(88);
        raft::rdma::ProbeResponse response;
        CountingClosure done;
        DeferredProbeService service;
        InProcessServer server(&service);
        InProcessConnection connection;
        connection.set_server(&server);
        server.set_client(&connection);
        raft::rdma::RdmaControlService::Stub stub(&connection);

        stub.Probe(&controller, &request, &response, &done);
        ASSERT_TRUE(service.WaitForPending(1, kAsyncTimeout));

        connection.Close();
        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());

        ASSERT_TRUE(service.Complete(88, "too late"));

        EXPECT_EQ(server.responses(), 1);
        EXPECT_EQ(server.pending_request_count(), 0u);
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
        EXPECT_EQ(done.runs.load(), 1);
    }

    TEST(RdmaTransportContractTest, InProcessTransportFailureSkipsResponseSend)
    {
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(99);
        raft::rdma::ProbeResponse response;
        CountingClosure done;
        DeferredProbeService service;
        InProcessServer server(&service);
        InProcessConnection connection;
        connection.set_server(&server);
        server.set_client(&connection);
        raft::rdma::RdmaControlService::Stub stub(&connection);

        stub.Probe(&controller, &request, &response, &done);
        ASSERT_TRUE(service.WaitForPending(1, kAsyncTimeout));

        server.OnTransportFailure("client connection failed");
        ASSERT_TRUE(service.Complete(99, "after-failure"));

        EXPECT_EQ(server.responses(), 0);
        EXPECT_EQ(server.pending_request_count(), 0u);
        EXPECT_EQ(done.runs.load(), 0);
    }

    TEST(RdmaTransportContractTest, InProcessStopWaitsForPendingServiceCompletion)
    {
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(11);
        raft::rdma::ProbeResponse response;
        CountingClosure done;
        DeferredProbeService service;
        InProcessServer server(&service);
        InProcessConnection connection;
        connection.set_server(&server);
        server.set_client(&connection);
        raft::rdma::RdmaControlService::Stub stub(&connection);

        stub.Probe(&controller, &request, &response, &done);
        ASSERT_TRUE(service.WaitForPending(1, kAsyncTimeout));

        std::atomic<bool> stop_returned{false};
        std::thread stopper([&server, &stop_returned]
                            {
                                server.Stop();
                                stop_returned.store(true);
                            });

        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        EXPECT_FALSE(stop_returned.load());

        ASSERT_TRUE(service.Complete(11, "after-stop"));
        stopper.join();

        EXPECT_TRUE(stop_returned.load());
        EXPECT_EQ(server.responses(), 0);
        EXPECT_EQ(server.pending_request_count(), 0u);
        EXPECT_EQ(done.runs.load(), 0);
    }

    enum class PullStoreOutcome
    {
        kDurableSuccess,
        kAlreadyExists,
        kConflict,
        kChecksumMismatch,
        kIoError,
    };

    class PullSimulationStore
    {
    public:
        void set_outcome(PullStoreOutcome outcome)
        {
            outcome_ = outcome;
        }

        PullStoreOutcome outcome() const
        {
            return outcome_;
        }

        void BeginWrite()
        {
            ++write_calls_;
            write_in_progress_ = true;
        }

        void FinishWrite()
        {
            write_in_progress_ = false;
            ++completed_writes_;
        }

        std::size_t write_calls() const
        {
            return write_calls_;
        }

        std::size_t completed_writes() const
        {
            return completed_writes_;
        }

        bool write_in_progress() const
        {
            return write_in_progress_;
        }

    private:
        PullStoreOutcome outcome_ = PullStoreOutcome::kDurableSuccess;
        std::size_t write_calls_ = 0;
        std::size_t completed_writes_ = 0;
        bool write_in_progress_ = false;
    };

    class PullSimulationService final : public raft::rdma::RdmaControlService
    {
    public:
        explicit PullSimulationService(PullSimulationStore& store)
            : store_(store)
        {
        }

        void Probe(google::protobuf::RpcController* controller,
                   const raft::rdma::ProbeRequest* request,
                   raft::rdma::ProbeResponse* response,
                   google::protobuf::Closure* done) override
        {
            std::lock_guard<std::mutex> lock(mutex_);
            controller_ = controller;
            response_ = response;
            done_ = done;
            identity_ = request->probe_id();
            read_posted_ = true;
            read_completed_ = false;
            cv_.notify_all();
        }

        bool WaitForReadPosted(std::chrono::milliseconds timeout)
        {
            std::unique_lock<std::mutex> lock(mutex_);
            return cv_.wait_for(lock, timeout, [this] { return read_posted_; });
        }

        void SimulateReadCompletion()
        {
            std::lock_guard<std::mutex> lock(mutex_);
            read_completed_ = true;
        }

        bool read_completed() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return read_completed_;
        }

        bool store_pending() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return store_pending_;
        }

        bool BeginStoreWrite()
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!read_completed_ || store_pending_)
            {
                return false;
            }
            store_.BeginWrite();
            store_pending_ = true;
            cv_.notify_all();
            return true;
        }

        bool FinishStoreWrite()
        {
            google::protobuf::RpcController* controller = nullptr;
            raft::rdma::ProbeResponse* response = nullptr;
            google::protobuf::Closure* done = nullptr;
            std::uint64_t identity = 0;
            PullStoreOutcome outcome = PullStoreOutcome::kDurableSuccess;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (!store_pending_)
                {
                    return false;
                }
                controller = controller_;
                response = response_;
                done = done_;
                identity = identity_;
                outcome = store_.outcome();
                store_.FinishWrite();
                store_pending_ = false;
            }

            switch (outcome)
            {
            case PullStoreOutcome::kDurableSuccess:
            case PullStoreOutcome::kAlreadyExists:
                response->set_probe_id(identity);
                response->set_ok(true);
                response->set_message(outcome == PullStoreOutcome::kAlreadyExists ? "durable-already-exists"
                                                                                  : "durable-success");
                break;
            case PullStoreOutcome::kConflict:
                controller->SetFailed("chunk store conflict");
                break;
            case PullStoreOutcome::kChecksumMismatch:
                controller->SetFailed("chunk checksum mismatch");
                break;
            case PullStoreOutcome::kIoError:
                controller->SetFailed("chunk store io error");
                break;
            }

            if (done != nullptr)
            {
                done->Run();
            }
            return true;
        }

    private:
        PullSimulationStore& store_;
        mutable std::mutex mutex_;
        std::condition_variable cv_;
        google::protobuf::RpcController* controller_ = nullptr;
        raft::rdma::ProbeResponse* response_ = nullptr;
        google::protobuf::Closure* done_ = nullptr;
        std::uint64_t identity_ = 0;
        bool read_posted_ = false;
        bool read_completed_ = false;
        bool store_pending_ = false;
    };

    struct PullSimulationFixture
    {
        PullSimulationStore store;
        PullSimulationService service{store};
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        raft::rdma::ProbeResponse response;
        CountingClosure done;
        InProcessServer server{&service};
        InProcessConnection connection;

        void Wire()
        {
            connection.set_server(&server);
            server.set_client(&connection);
        }

        void DrainPendingRead()
        {
            service.SimulateReadCompletion();
            service.BeginStoreWrite();
            service.FinishStoreWrite();
        }
    };

    TEST(RdmaTransportContractTest, PullSimulationControlCallReturnsBeforeReadCompletion)
    {
        PullSimulationFixture fixture;
        fixture.Wire();
        fixture.request.set_probe_id(9001);
        raft::rdma::RdmaControlService::Stub stub(&fixture.connection);

        stub.Probe(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);

        ASSERT_TRUE(fixture.service.WaitForReadPosted(kAsyncTimeout));
        EXPECT_FALSE(fixture.service.read_completed());
        EXPECT_EQ(fixture.done.runs.load(), 0);
        EXPECT_EQ(fixture.server.responses(), 0);
        EXPECT_EQ(fixture.server.pending_request_count(), 1u);
        EXPECT_EQ(fixture.connection.pending_rpc_count(), 1u);
        EXPECT_FALSE(fixture.controller.Failed());

        fixture.DrainPendingRead();
        EXPECT_EQ(fixture.done.runs.load(), 1);
    }

    TEST(RdmaTransportContractTest, PullSimulationReadCompletionAloneDoesNotEmitDurableAck)
    {
        PullSimulationFixture fixture;
        fixture.Wire();
        fixture.request.set_probe_id(9002);
        raft::rdma::RdmaControlService::Stub stub(&fixture.connection);

        stub.Probe(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.service.WaitForReadPosted(kAsyncTimeout));

        fixture.service.SimulateReadCompletion();

        EXPECT_TRUE(fixture.service.read_completed());
        EXPECT_EQ(fixture.store.write_calls(), 0u);
        EXPECT_EQ(fixture.server.responses(), 0);
        EXPECT_EQ(fixture.done.runs.load(), 0);
        EXPECT_FALSE(fixture.controller.Failed());
        EXPECT_FALSE(fixture.response.ok());

        fixture.DrainPendingRead();
        EXPECT_EQ(fixture.done.runs.load(), 1);
    }

    TEST(RdmaTransportContractTest, PullSimulationNoAckWhileStoreWriteIsInFlight)
    {
        PullSimulationFixture fixture;
        fixture.Wire();
        fixture.request.set_probe_id(9003);
        raft::rdma::RdmaControlService::Stub stub(&fixture.connection);

        stub.Probe(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.service.WaitForReadPosted(kAsyncTimeout));
        fixture.service.SimulateReadCompletion();
        ASSERT_TRUE(fixture.service.BeginStoreWrite());

        EXPECT_TRUE(fixture.store.write_in_progress());
        EXPECT_EQ(fixture.store.write_calls(), 1u);
        EXPECT_EQ(fixture.store.completed_writes(), 0u);
        EXPECT_EQ(fixture.server.responses(), 0);
        EXPECT_EQ(fixture.done.runs.load(), 0);
        EXPECT_FALSE(fixture.controller.Failed());

        ASSERT_TRUE(fixture.service.FinishStoreWrite());
        EXPECT_EQ(fixture.done.runs.load(), 1);
    }

    TEST(RdmaTransportContractTest, PullSimulationDurableAckFollowsStoreWriteSuccess)
    {
        PullSimulationFixture fixture;
        fixture.Wire();
        fixture.store.set_outcome(PullStoreOutcome::kDurableSuccess);
        fixture.request.set_probe_id(9004);
        raft::rdma::RdmaControlService::Stub stub(&fixture.connection);

        stub.Probe(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.service.WaitForReadPosted(kAsyncTimeout));
        fixture.service.SimulateReadCompletion();
        ASSERT_TRUE(fixture.service.BeginStoreWrite());
        ASSERT_TRUE(fixture.service.FinishStoreWrite());

        EXPECT_EQ(fixture.store.completed_writes(), 1u);
        EXPECT_EQ(fixture.server.responses(), 1);
        EXPECT_EQ(fixture.done.runs.load(), 1);
        EXPECT_FALSE(fixture.controller.Failed());
        EXPECT_EQ(fixture.response.probe_id(), 9004u);
        EXPECT_TRUE(fixture.response.ok());
        EXPECT_EQ(fixture.response.message(), "durable-success");
        EXPECT_EQ(fixture.server.pending_request_count(), 0u);
        EXPECT_EQ(fixture.connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, PullSimulationStoreFailureDoesNotEmitDurableSuccess)
    {
        PullSimulationFixture fixture;
        fixture.Wire();
        fixture.store.set_outcome(PullStoreOutcome::kIoError);
        fixture.request.set_probe_id(9005);
        raft::rdma::RdmaControlService::Stub stub(&fixture.connection);

        stub.Probe(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.service.WaitForReadPosted(kAsyncTimeout));
        fixture.service.SimulateReadCompletion();
        ASSERT_TRUE(fixture.service.BeginStoreWrite());
        ASSERT_TRUE(fixture.service.FinishStoreWrite());

        EXPECT_EQ(fixture.done.runs.load(), 1);
        EXPECT_TRUE(fixture.controller.Failed());
        EXPECT_EQ(fixture.controller.ErrorText(), "chunk store io error");
        EXPECT_FALSE(fixture.response.ok());
        EXPECT_EQ(fixture.server.responses(), 1);
        EXPECT_EQ(fixture.server.pending_request_count(), 0u);
        EXPECT_EQ(fixture.connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, PullSimulationChecksumMismatchFailsWithoutPublishingChunk)
    {
        PullSimulationFixture fixture;
        fixture.Wire();
        fixture.store.set_outcome(PullStoreOutcome::kChecksumMismatch);
        fixture.request.set_probe_id(9006);
        raft::rdma::RdmaControlService::Stub stub(&fixture.connection);

        stub.Probe(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.service.WaitForReadPosted(kAsyncTimeout));
        fixture.service.SimulateReadCompletion();
        EXPECT_TRUE(fixture.service.read_completed());
        ASSERT_TRUE(fixture.service.BeginStoreWrite());
        ASSERT_TRUE(fixture.service.FinishStoreWrite());

        EXPECT_EQ(fixture.done.runs.load(), 1);
        EXPECT_TRUE(fixture.controller.Failed());
        EXPECT_EQ(fixture.controller.ErrorText(), "chunk checksum mismatch");
        EXPECT_FALSE(fixture.response.ok());
        EXPECT_EQ(fixture.connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, PullSimulationIdempotentDuplicateMapsToDurableSuccess)
    {
        PullSimulationFixture fixture;
        fixture.Wire();
        fixture.store.set_outcome(PullStoreOutcome::kAlreadyExists);
        fixture.request.set_probe_id(9007);
        raft::rdma::RdmaControlService::Stub stub(&fixture.connection);

        stub.Probe(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.service.WaitForReadPosted(kAsyncTimeout));
        fixture.service.SimulateReadCompletion();
        ASSERT_TRUE(fixture.service.BeginStoreWrite());
        ASSERT_TRUE(fixture.service.FinishStoreWrite());

        EXPECT_EQ(fixture.store.write_calls(), 1u);
        EXPECT_EQ(fixture.done.runs.load(), 1);
        EXPECT_FALSE(fixture.controller.Failed());
        EXPECT_TRUE(fixture.response.ok());
        EXPECT_EQ(fixture.response.message(), "durable-already-exists");
    }

    TEST(RdmaTransportContractTest, PullSimulationConflictMapsToFailure)
    {
        PullSimulationFixture fixture;
        fixture.Wire();
        fixture.store.set_outcome(PullStoreOutcome::kConflict);
        fixture.request.set_probe_id(9008);
        raft::rdma::RdmaControlService::Stub stub(&fixture.connection);

        stub.Probe(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.service.WaitForReadPosted(kAsyncTimeout));
        fixture.service.SimulateReadCompletion();
        ASSERT_TRUE(fixture.service.BeginStoreWrite());
        ASSERT_TRUE(fixture.service.FinishStoreWrite());

        EXPECT_EQ(fixture.done.runs.load(), 1);
        EXPECT_TRUE(fixture.controller.Failed());
        EXPECT_EQ(fixture.controller.ErrorText(), "chunk store conflict");
        EXPECT_FALSE(fixture.response.ok());
    }

    TEST(RdmaTransportContractTest, PullSimulationClientCloseDuringReadDropsLateResponse)
    {
        PullSimulationFixture fixture;
        fixture.Wire();
        fixture.request.set_probe_id(9009);
        raft::rdma::RdmaControlService::Stub stub(&fixture.connection);

        stub.Probe(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.service.WaitForReadPosted(kAsyncTimeout));

        fixture.connection.Close();
        EXPECT_EQ(fixture.done.runs.load(), 1);
        EXPECT_TRUE(fixture.controller.Failed());
        EXPECT_EQ(fixture.connection.pending_rpc_count(), 0u);

        fixture.service.SimulateReadCompletion();
        ASSERT_TRUE(fixture.service.BeginStoreWrite());
        ASSERT_TRUE(fixture.service.FinishStoreWrite());

        EXPECT_EQ(fixture.server.responses(), 1);
        EXPECT_EQ(fixture.done.runs.load(), 1);
        EXPECT_FALSE(fixture.response.ok());
        EXPECT_EQ(fixture.server.pending_request_count(), 0u);
    }

    TEST(RdmaTransportContractTest, PullSimulationServerTransportFailureSkipsAckButReleasesContext)
    {
        PullSimulationFixture fixture;
        fixture.Wire();
        fixture.request.set_probe_id(9010);
        raft::rdma::RdmaControlService::Stub stub(&fixture.connection);

        stub.Probe(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.service.WaitForReadPosted(kAsyncTimeout));
        fixture.service.SimulateReadCompletion();
        ASSERT_TRUE(fixture.service.BeginStoreWrite());

        fixture.server.OnTransportFailure("connection lost during pull");
        ASSERT_TRUE(fixture.service.FinishStoreWrite());

        EXPECT_EQ(fixture.server.responses(), 0);
        EXPECT_EQ(fixture.server.pending_request_count(), 0u);
        EXPECT_EQ(fixture.done.runs.load(), 0);

        fixture.connection.Close();
        EXPECT_EQ(fixture.done.runs.load(), 1);
        EXPECT_TRUE(fixture.controller.Failed());
        EXPECT_EQ(fixture.connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, PullAsyncRdmaReadCompletionAwaitsT009T010)
    {
        GTEST_SKIP() << "requires T009 RdmaMemoryRegion and T010 StorageRdmaService: "
                        "server must post an asynchronous RDMA READ and return from the Pull method "
                        "before the READ completion is delivered";
    }

    TEST(RdmaTransportContractTest, PullControlMessageSeparatesDescriptorFromChunkPayload)
    {
        raft::rdma::PullRequest request;
        request.set_chunk_id("object-1~7~0");
        request.set_offset(0);
        request.set_length(128ULL * 1024ULL * 1024ULL);
        request.set_remote_address(0x00007F0012345000ULL);
        request.set_remote_rkey(0x00ABCDEFu);
        request.set_descriptor_generation(42);
        request.mutable_checksum()->set_algorithm(raft::rdma::RDMA_CHUNK_CHECKSUM_ALGORITHM_SHA256);
        request.mutable_checksum()->set_value(std::string(64, 'a'));
        request.mutable_checksum()->set_size_bytes(128ULL * 1024ULL * 1024ULL);

        std::string bytes;
        ASSERT_TRUE(request.SerializeToString(&bytes));
        EXPECT_LT(bytes.size(), 512u);

        raft::rdma::PullRequest parsed;
        ASSERT_TRUE(parsed.ParseFromString(bytes));
        EXPECT_EQ(parsed.chunk_id(), "object-1~7~0");
        EXPECT_EQ(parsed.offset(), 0u);
        EXPECT_EQ(parsed.length(), 128ULL * 1024ULL * 1024ULL);
        EXPECT_EQ(parsed.remote_address(), 0x00007F0012345000ULL);
        EXPECT_EQ(parsed.remote_rkey(), 0x00ABCDEFu);
        EXPECT_EQ(parsed.descriptor_generation(), 42u);
        EXPECT_EQ(parsed.checksum().algorithm(), raft::rdma::RDMA_CHUNK_CHECKSUM_ALGORITHM_SHA256);
        EXPECT_EQ(parsed.checksum().value().size(), 64u);
        EXPECT_EQ(parsed.checksum().size_bytes(), 128ULL * 1024ULL * 1024ULL);
    }

    TEST(RdmaTransportContractTest, PullClientMemoryRegionLifetimeAwaitsT009)
    {
        GTEST_SKIP() << "requires T009 RdmaMemoryRegion: the client region must stay registered until "
                        "the final response proves the server READ finished, and a failed RPC alone "
                        "must not allow early deregistration";
    }

    TEST(RdmaTransportContractTest, PullServerMemoryRegionLifetimeAwaitsT009T010)
    {
        GTEST_SKIP() << "requires T009 RdmaMemoryRegion and T010 StorageRdmaService: the server target "
                        "region must stay registered through READ completion, checksum verification, "
                        "and ChunkStore use, with exactly one deregister/free on the final path";
    }

    TEST(RdmaTransportContractTest, PullDisconnectBeforeReadPostedAwaitsT005T009T010)
    {
        GTEST_SKIP() << "requires T005 transport plus T009/T010: disconnecting before the READ is posted "
                        "must release the pull context without any remote-side effect";
    }

    TEST(RdmaTransportContractTest, PullDisconnectAfterReadPostedAwaitsT005T009T010)
    {
        GTEST_SKIP() << "requires T005 transport plus T009/T010: an in-flight READ must be drained or "
                        "reconciled safely, with no use-after-free and no duplicate completion callback";
    }

    TEST(RdmaTransportContractTest, PullDisconnectAfterReadCompletionAwaitsT010)
    {
        GTEST_SKIP() << "requires T010 StorageRdmaService: when the connection drops after READ completion "
                        "but before the durable boundary, the result must not be reported as durable success";
    }

    TEST(RdmaTransportContractTest, PullRealChecksumVerificationAwaitsT010)
    {
        GTEST_SKIP() << "requires T010 storage adapter with the real chunk checksum contract: mismatched "
                        "bytes must never be published as a valid chunk or reported as durable success";
    }

    TEST(RdmaTransportContractTest, PullRealIdempotencyAgainstChunkStoreAwaitsT010)
    {
        GTEST_SKIP() << "requires T010 mapping to ChunkStore::WriteChunk(): duplicate identities must follow "
                        "the existing idempotent-duplicate or conflict rules without redefining them";
    }

    TEST(RdmaTransportContractTest, PullRealDurableAckOrderingAwaitsT010)
    {
        GTEST_SKIP() << "requires T010 StorageRdmaService: durable success may be emitted only after "
                        "ChunkStore::WriteChunk() reports durable success, never at RDMA READ completion";
    }

    TEST(RdmaTransportContractTest, RdmaRpcControllerContract)
    {
        rdma::RdmaRpcController controller;

        EXPECT_FALSE(controller.Failed());
        EXPECT_FALSE(controller.IsCanceled());
        EXPECT_TRUE(controller.ErrorText().empty());

        controller.SetFailed("controller failure");
        EXPECT_TRUE(controller.Failed());
        EXPECT_EQ(controller.ErrorText(), "controller failure");

        controller.Reset();
        EXPECT_FALSE(controller.Failed());
        EXPECT_FALSE(controller.IsCanceled());
        EXPECT_TRUE(controller.ErrorText().empty());
    }

    TEST(RdmaTransportContractTest, AsyncProbeCallReturnsBeforeServerCompletes)
    {
        if (!HasRdmaDevice())
        {
            GTEST_SKIP() << "no RDMA device is available in this environment";
        }

        DeferredProbeService service;
        LoopbackPair loopback;
        std::string error;
        if (!loopback.Start(&service, &error))
        {
            GTEST_SKIP() << "RDMA transport unavailable: " << error;
        }

        raft::rdma::RdmaControlService::Stub stub(&loopback.connection());
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(11);
        raft::rdma::ProbeResponse response;
        WaitingClosure done;

        stub.Probe(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs(), 0);
        EXPECT_EQ(loopback.connection().pending_rpc_count(), 1u);
        ASSERT_TRUE(service.WaitForPending(1, kAsyncTimeout));

        ASSERT_TRUE(service.Complete(11, "deferred-ok"));
        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));

        EXPECT_EQ(done.runs(), 1);
        EXPECT_FALSE(controller.Failed());
        EXPECT_EQ(response.probe_id(), 11u);
        EXPECT_TRUE(response.ok());
        EXPECT_EQ(response.message(), "deferred-ok");
        EXPECT_TRUE(WaitForPendingRpcs(loopback.connection(), 0, kAsyncTimeout));
    }

    TEST(RdmaTransportContractTest, OutOfOrderResponsesMatchTheirRequestIds)
    {
        if (!HasRdmaDevice())
        {
            GTEST_SKIP() << "no RDMA device is available in this environment";
        }

        DeferredProbeService service;
        LoopbackPair loopback;
        std::string error;
        if (!loopback.Start(&service, &error))
        {
            GTEST_SKIP() << "RDMA transport unavailable: " << error;
        }

        raft::rdma::RdmaControlService::Stub stub(&loopback.connection());
        TestRpcController controllers[3];
        raft::rdma::ProbeRequest requests[3];
        raft::rdma::ProbeResponse responses[3];
        WaitingClosure dones[3];
        const uint64_t ids[3] = {101, 102, 103};

        for (int index = 0; index < 3; ++index)
        {
            requests[index].set_probe_id(ids[index]);
            stub.Probe(&controllers[index], &requests[index], &responses[index], &dones[index]);
        }

        ASSERT_TRUE(service.WaitForPending(3, kAsyncTimeout));
        EXPECT_TRUE(WaitForPendingRpcs(loopback.connection(), 3, kAsyncTimeout));

        ASSERT_TRUE(service.Complete(103, "response-103"));
        ASSERT_TRUE(service.Complete(101, "response-101"));
        ASSERT_TRUE(service.Complete(102, "response-102"));

        for (int index = 0; index < 3; ++index)
        {
            ASSERT_TRUE(dones[index].WaitForRuns(1, kAsyncTimeout));
            EXPECT_EQ(dones[index].runs(), 1);
            EXPECT_EQ(responses[index].probe_id(), ids[index]);
            EXPECT_EQ(responses[index].message(), "response-" + std::to_string(ids[index]));
        }

        EXPECT_TRUE(WaitForPendingRpcs(loopback.connection(), 0, kAsyncTimeout));
    }

    TEST(RdmaTransportContractTest, ManyPendingCallsKeepRequestResourcesAlive)
    {
        if (!HasRdmaDevice())
        {
            GTEST_SKIP() << "no RDMA device is available in this environment";
        }

        constexpr int kCallCount = 32;

        DeferredProbeService service;
        LoopbackPair loopback;
        std::string error;
        if (!loopback.Start(&service, &error))
        {
            GTEST_SKIP() << "RDMA transport unavailable: " << error;
        }

        raft::rdma::RdmaControlService::Stub stub(&loopback.connection());
        std::vector<std::unique_ptr<TestRpcController>> controllers;
        std::vector<std::unique_ptr<raft::rdma::ProbeRequest>> requests;
        std::vector<std::unique_ptr<raft::rdma::ProbeResponse>> responses;
        std::vector<std::unique_ptr<WaitingClosure>> dones;
        controllers.reserve(kCallCount);
        requests.reserve(kCallCount);
        responses.reserve(kCallCount);
        dones.reserve(kCallCount);

        for (int index = 0; index < kCallCount; ++index)
        {
            controllers.push_back(std::make_unique<TestRpcController>());
            requests.push_back(std::make_unique<raft::rdma::ProbeRequest>());
            responses.push_back(std::make_unique<raft::rdma::ProbeResponse>());
            dones.push_back(std::make_unique<WaitingClosure>());

            const uint64_t probe_id = static_cast<uint64_t>(1000 + index);
            requests.back()->set_probe_id(probe_id);
            stub.Probe(controllers.back().get(),
                       requests.back().get(),
                       responses.back().get(),
                       dones.back().get());
        }

        ASSERT_TRUE(service.WaitForPending(kCallCount, kAsyncTimeout));
        EXPECT_TRUE(WaitForPendingRpcs(loopback.connection(), kCallCount, kAsyncTimeout));

        for (int index = kCallCount - 1; index >= 0; --index)
        {
            const uint64_t probe_id = static_cast<uint64_t>(1000 + index);
            ASSERT_TRUE(service.Complete(probe_id, "response-" + std::to_string(probe_id)));
        }

        for (int index = 0; index < kCallCount; ++index)
        {
            ASSERT_TRUE(dones[index]->WaitForRuns(1, kAsyncTimeout));
            EXPECT_EQ(dones[index]->runs(), 1);
            EXPECT_EQ(responses[index]->probe_id(), static_cast<uint64_t>(1000 + index));
        }

        EXPECT_TRUE(WaitForPendingRpcs(loopback.connection(), 0, kAsyncTimeout));
    }

    TEST(RdmaTransportContractTest, DuplicateResponseForCompletedRequestIsIgnored)
    {
        if (!HasRdmaDevice())
        {
            GTEST_SKIP() << "no RDMA device is available in this environment";
        }

        DeferredProbeService service;
        LoopbackPair loopback;
        std::string error;
        if (!loopback.Start(&service, &error))
        {
            GTEST_SKIP() << "RDMA transport unavailable: " << error;
        }

        raft::rdma::RdmaControlService::Stub stub(&loopback.connection());
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(55);
        raft::rdma::ProbeResponse response;
        WaitingClosure done;

        stub.Probe(&controller, &request, &response, &done);
        ASSERT_TRUE(service.WaitForPending(1, kAsyncTimeout));
        ASSERT_TRUE(service.Complete(55, "first"));
        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));

        ASSERT_TRUE(service.ReplayCompletedClosure(55));
        std::this_thread::sleep_for(kSettleDelay);

        EXPECT_EQ(done.runs(), 1);
        EXPECT_EQ(response.message(), "first");
    }

    TEST(RdmaTransportContractTest, ControllerErrorCompletesDoneExactlyOnce)
    {
        if (!HasRdmaDevice())
        {
            GTEST_SKIP() << "no RDMA device is available in this environment";
        }

        DeferredProbeService service;
        LoopbackPair loopback;
        std::string error;
        if (!loopback.Start(&service, &error))
        {
            GTEST_SKIP() << "RDMA transport unavailable: " << error;
        }

        raft::rdma::RdmaControlService::Stub stub(&loopback.connection());
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(66);
        raft::rdma::ProbeResponse response;
        WaitingClosure done;

        stub.Probe(&controller, &request, &response, &done);
        ASSERT_TRUE(service.WaitForPending(1, kAsyncTimeout));

        ASSERT_TRUE(service.Fail(66, "injected service failure"));
        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));

        EXPECT_TRUE(controller.Failed());
        EXPECT_EQ(controller.ErrorText(), "injected service failure");
        EXPECT_EQ(done.runs(), 1);
        EXPECT_TRUE(WaitForPendingRpcs(loopback.connection(), 0, kAsyncTimeout));
    }

    TEST(RdmaTransportContractTest, CallOnClosedConnectionFailsWithoutHanging)
    {
        if (!HasRdmaDevice())
        {
            GTEST_SKIP() << "no RDMA device is available in this environment";
        }

        DeferredProbeService service;
        LoopbackPair loopback;
        std::string error;
        if (!loopback.Start(&service, &error))
        {
            GTEST_SKIP() << "RDMA transport unavailable: " << error;
        }

        loopback.connection().Close();
        EXPECT_FALSE(loopback.connection().connected());

        raft::rdma::RdmaControlService::Stub stub(&loopback.connection());
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(77);
        raft::rdma::ProbeResponse response;
        WaitingClosure done;

        stub.Probe(&controller, &request, &response, &done);

        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));
        EXPECT_EQ(done.runs(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_EQ(loopback.connection().pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, CloseFailsPendingCallsDeterministically)
    {
        if (!HasRdmaDevice())
        {
            GTEST_SKIP() << "no RDMA device is available in this environment";
        }

        DeferredProbeService service;
        LoopbackPair loopback;
        std::string error;
        if (!loopback.Start(&service, &error))
        {
            GTEST_SKIP() << "RDMA transport unavailable: " << error;
        }

        raft::rdma::RdmaControlService::Stub stub(&loopback.connection());
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(88);
        raft::rdma::ProbeResponse response;
        WaitingClosure done;

        stub.Probe(&controller, &request, &response, &done);
        ASSERT_TRUE(service.WaitForPending(1, kAsyncTimeout));

        loopback.connection().Close();

        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));
        EXPECT_EQ(done.runs(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_TRUE(WaitForPendingRpcs(loopback.connection(), 0, kAsyncTimeout));

        loopback.connection().Close();
        std::this_thread::sleep_for(kSettleDelay);
        EXPECT_EQ(done.runs(), 1);
    }

    TEST(RdmaTransportContractTest, ConnectionUsesExactlyOneRcQp)
    {
        if (!HasRdmaDevice())
        {
            GTEST_SKIP() << "no RDMA device is available in this environment";
        }

        DeferredProbeService service;
        LoopbackPair loopback;
        std::string error;
        if (!loopback.Start(&service, &error))
        {
            GTEST_SKIP() << "RDMA transport unavailable: " << error;
        }

        EXPECT_EQ(loopback.connection().qp_count(), 1u);

        raft::rdma::RdmaControlService::Stub stub(&loopback.connection());
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(99);
        raft::rdma::ProbeResponse response;
        WaitingClosure done;

        stub.Probe(&controller, &request, &response, &done);
        ASSERT_TRUE(service.WaitForPending(1, kAsyncTimeout));
        ASSERT_TRUE(service.Complete(99, "qp-check"));
        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));

        EXPECT_EQ(loopback.connection().qp_count(), 1u);
        EXPECT_EQ(loopback.connection().pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, SequentialCallsReuseConnectionReceivePath)
    {
        if (!HasRdmaDevice())
        {
            GTEST_SKIP() << "no RDMA device is available in this environment";
        }

        DeferredProbeService service;
        LoopbackPair loopback;
        std::string error;
        if (!loopback.Start(&service, &error))
        {
            GTEST_SKIP() << "RDMA transport unavailable: " << error;
        }

        raft::rdma::RdmaControlService::Stub stub(&loopback.connection());

        for (uint64_t probe_id = 201; probe_id <= 203; ++probe_id)
        {
            TestRpcController controller;
            raft::rdma::ProbeRequest request;
            request.set_probe_id(probe_id);
            raft::rdma::ProbeResponse response;
            WaitingClosure done;

            stub.Probe(&controller, &request, &response, &done);
            ASSERT_TRUE(service.WaitForPending(1, kAsyncTimeout));
            ASSERT_TRUE(service.Complete(probe_id, "sequential-" + std::to_string(probe_id)));
            ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));

            EXPECT_EQ(done.runs(), 1);
            EXPECT_FALSE(controller.Failed());
            EXPECT_EQ(response.probe_id(), probe_id);
            EXPECT_EQ(response.message(), "sequential-" + std::to_string(probe_id));
            EXPECT_TRUE(WaitForPendingRpcs(loopback.connection(), 0, kAsyncTimeout));
        }
    }

    TEST(RdmaTransportContractTest, StoppedServerFailsPendingCallsWithoutCrash)
    {
        if (!HasRdmaDevice())
        {
            GTEST_SKIP() << "no RDMA device is available in this environment";
        }

        DeferredProbeService service;
        LoopbackPair loopback;
        std::string error;
        if (!loopback.Start(&service, &error))
        {
            GTEST_SKIP() << "RDMA transport unavailable: " << error;
        }

        loopback.server().Stop();

        raft::rdma::RdmaControlService::Stub stub(&loopback.connection());
        TestRpcController controller;
        raft::rdma::ProbeRequest request;
        request.set_probe_id(300);
        raft::rdma::ProbeResponse response;
        WaitingClosure done;

        stub.Probe(&controller, &request, &response, &done);

        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));
        EXPECT_EQ(done.runs(), 1);
        EXPECT_TRUE(controller.Failed());
    }

#if defined(CQUPT_RDMA_CONTRACT_HAS_STORAGE_RDMA_SERVICE)

    // 生成合法 chunk_id（object-1 / version 7 / chunk_index 0）。
    std::string MakeValidPullChunkId()
    {
        std::string chunk_id;
        storedemo::MakeChunkId("object-1", 7, 0, &chunk_id, nullptr);
        return chunk_id;
    }

    // 用现有 store 算法计算 SHA256 并映射成 proto checksum。
    raft::rdma::RdmaChunkChecksum MakePullChecksum(const std::string& payload)
    {
        storedemo::ChunkChecksum checksum;
        storedemo::ComputeChunkChecksum(payload, &checksum, nullptr);

        raft::rdma::RdmaChunkChecksum proto;
        proto.set_algorithm(raft::rdma::RDMA_CHUNK_CHECKSUM_ALGORITHM_SHA256);
        proto.set_value(checksum.value);
        proto.set_size_bytes(checksum.size_bytes);
        return proto;
    }

    // 构造 kOk + durable 的 WriteChunkResponse。
    storedemo::WriteChunkResponse MakeDurableWriteResponse(const std::string& chunk_id)
    {
        storedemo::WriteChunkResponse response;
        response.status = storedemo::StorageNodeStatusCode::kOk;
        response.durable = true;
        response.metadata.identity.chunk_id = chunk_id;
        return response;
    }

    // 记录完成顺序（"ack"）并支持带超时等待的 Closure。
    class OrderingClosure final : public google::protobuf::Closure
    {
    public:
        explicit OrderingClosure(std::shared_ptr<std::vector<std::string>> order)
            : order_(std::move(order))
        {
        }

        // 记录回调发生并唤醒等待者。
        void Run() override
        {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                ++runs_;
                if (order_ != nullptr)
                {
                    order_->push_back("ack");
                }
            }
            cv_.notify_all();
        }

        // 等待回调至少执行 expected 次。
        bool WaitForRuns(int expected, std::chrono::milliseconds timeout)
        {
            std::unique_lock<std::mutex> lock(mutex_);
            return cv_.wait_for(lock, timeout, [this, expected] { return runs_ >= expected; });
        }

        // 返回当前回调次数。
        int runs() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return runs_;
        }

    private:
        mutable std::mutex mutex_;
        std::condition_variable cv_;
        std::shared_ptr<std::vector<std::string>> order_;
        int runs_ = 0;
    };

    // ChunkStore 测试替身：记录 WriteChunk 请求/次数，返回可配置结果并写顺序日志。
    class RecordingChunkStore final : public storedemo::ChunkStore
    {
    public:
        explicit RecordingChunkStore(std::shared_ptr<std::vector<std::string>> order)
            : order_(std::move(order))
        {
        }

        // 记录一次 WriteChunk 调用，返回 set_response 配置的结果。
        storedemo::WriteChunkResponse WriteChunk(const storedemo::WriteChunkRequest& request) override
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++write_calls_;
            last_request_ = request;
            if (order_ != nullptr)
            {
                order_->push_back("store");
            }
            return response_;
        }

        // Pull 测试不使用读取接口，返回默认结果。
        storedemo::ReadChunkResponse ReadChunk(const storedemo::ReadChunkRequest&) override
        {
            return {};
        }

        // Pull 测试不使用删除接口，返回默认结果。
        storedemo::DeleteChunkResponse DeleteChunk(const storedemo::DeleteChunkRequest&) override
        {
            return {};
        }

        // Pull 测试不使用 stat 接口，返回默认结果。
        storedemo::StatChunkResponse StatChunk(const storedemo::StatChunkRequest&) override
        {
            return {};
        }

        // Pull 测试不使用 list 接口，返回默认结果。
        storedemo::ListChunksResponse ListChunks(const storedemo::ListChunksRequest&) override
        {
            return {};
        }

        // 设置下一次 WriteChunk 返回的响应。
        void set_response(storedemo::WriteChunkResponse response)
        {
            std::lock_guard<std::mutex> lock(mutex_);
            response_ = std::move(response);
        }

        // 返回 WriteChunk 调用次数。
        std::size_t write_calls() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return write_calls_;
        }

        // 返回最近一次 WriteChunk 收到的请求。
        storedemo::WriteChunkRequest last_request() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return last_request_;
        }

    private:
        mutable std::mutex mutex_;
        std::shared_ptr<std::vector<std::string>> order_;
        storedemo::WriteChunkResponse response_;
        storedemo::WriteChunkRequest last_request_;
        std::size_t write_calls_ = 0;
    };

    // READ 后端测试替身：真实 malloc 目标区（不注册），捕获请求与完成回调供测试手动驱动。
    class FakeStorageRdmaReadBackend final : public storedemo::StorageRdmaReadBackend
    {
    public:
        // 分配目标区；可通过 SetCreateFailure 配置失败路径。
        std::unique_ptr<rdma::RdmaMemoryRegion> CreateTargetRegion(std::size_t size,
                                                                   std::string* error) override
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++create_calls_;
            if (!create_ok_)
            {
                if (error != nullptr)
                {
                    *error = create_error_;
                }
                return nullptr;
            }
            return rdma::RdmaMemoryRegion::Allocate(size, error);
        }

        // 捕获 READ 请求与完成回调后立即返回；可通过 SetSubmitFailure 配置失败路径。
        bool SubmitRead(rdma::RdmaMemoryRegion& target,
                        const raft::rdma::PullRequest& request,
                        ReadCompletion completion,
                        std::string* error) override
        {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                ++submit_calls_;
                target_ = &target;
                request_ = request;
                completion_ = std::move(completion);
                if (!submit_ok_)
                {
                    if (error != nullptr)
                    {
                        *error = submit_error_;
                    }
                }
                else if (error != nullptr)
                {
                    error->clear();
                }
            }
            cv_.notify_all();
            return submit_ok_;
        }

        // 等待至少一次 SubmitRead 被调用。
        bool WaitForSubmission(std::chrono::milliseconds timeout)
        {
            std::unique_lock<std::mutex> lock(mutex_);
            return cv_.wait_for(lock, timeout, [this] { return submit_calls_ > 0; });
        }

        // 配置 CreateTargetRegion 返回失败及错误文本。
        void SetCreateFailure(std::string error)
        {
            std::lock_guard<std::mutex> lock(mutex_);
            create_ok_ = false;
            create_error_ = std::move(error);
        }

        // 配置 SubmitRead 返回失败及错误文本。
        void SetSubmitFailure(std::string error)
        {
            std::lock_guard<std::mutex> lock(mutex_);
            submit_ok_ = false;
            submit_error_ = std::move(error);
        }

        // 模拟 READ 把字节写入目标区。
        void SetTargetBytes(const std::string& payload)
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (target_ != nullptr && target_->data() != nullptr)
            {
                std::memcpy(target_->data(), payload.data(), payload.size());
            }
        }

        // 触发 READ 完成回调；可重复调用以验证 service 的恰好一次保护。
        void CompleteRead(bool ok, std::string error = {})
        {
            ReadCompletion completion;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                completion = completion_;
            }
            if (completion)
            {
                completion(ok, std::move(error));
            }
        }

        // 返回 CreateTargetRegion 调用次数。
        int create_calls() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return create_calls_;
        }

        // 返回 SubmitRead 调用次数。
        int submit_calls() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return submit_calls_;
        }

    private:
        mutable std::mutex mutex_;
        std::condition_variable cv_;
        bool create_ok_ = true;
        std::string create_error_;
        bool submit_ok_ = true;
        std::string submit_error_;
        int create_calls_ = 0;
        int submit_calls_ = 0;
        rdma::RdmaMemoryRegion* target_ = nullptr;
        raft::rdma::PullRequest request_;
        ReadCompletion completion_;
    };

    // Pull 测试夹具：组装 service + 替身，统一维护顺序日志与合法请求。
    struct PullServiceFixture
    {
        explicit PullServiceFixture(storedemo::BoundedStorageExecutor* executor = nullptr)
            : service(std::make_shared<storedemo::StorageRdmaService>(store, &backend, executor))
        {
            request.set_chunk_id(MakeValidPullChunkId());
        }

        // 设置 length / remote_address / remote_rkey / checksum 描述符。
        void SetPayloadDescriptor(const std::string& payload)
        {
            request.set_length(payload.size());
            request.set_remote_address(0x00007F0000100000ULL);
            request.set_remote_rkey(0x1234);
            *request.mutable_checksum() = MakePullChecksum(payload);
        }

        std::shared_ptr<std::vector<std::string>> order = std::make_shared<std::vector<std::string>>();
        std::shared_ptr<RecordingChunkStore> store = std::make_shared<RecordingChunkStore>(order);
        FakeStorageRdmaReadBackend backend;
        TestRpcController controller;
        raft::rdma::PullRequest request;
        raft::rdma::PullResponse response;
        OrderingClosure done{order};
        std::shared_ptr<storedemo::StorageRdmaService> service;
    };

    TEST(RdmaTransportContractTest, PullServiceSubmitsReadAndReturnsBeforeCompletion)
    {
        PullServiceFixture fixture;
        const std::string payload = "hello-pull-chunk";
        fixture.SetPayloadDescriptor(payload);
        fixture.store->set_response(MakeDurableWriteResponse(fixture.request.chunk_id()));

        fixture.service->Pull(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);

        ASSERT_TRUE(fixture.backend.WaitForSubmission(kAsyncTimeout));
        EXPECT_EQ(fixture.done.runs(), 0);
        EXPECT_EQ(fixture.store->write_calls(), 0u);
        EXPECT_FALSE(fixture.controller.Failed());

        fixture.backend.SetTargetBytes(payload);
        fixture.backend.CompleteRead(true);

        EXPECT_EQ(fixture.done.runs(), 1);
        EXPECT_EQ(fixture.store->write_calls(), 1u);
        EXPECT_FALSE(fixture.controller.Failed());
        EXPECT_TRUE(fixture.response.ok());
        EXPECT_TRUE(fixture.response.durable());
        EXPECT_EQ(fixture.response.chunk_id(), fixture.request.chunk_id());
    }

    TEST(RdmaTransportContractTest, PullServiceForwardsIdentityChecksumAndPayloadToChunkStore)
    {
        PullServiceFixture fixture;
        const std::string payload = "chunk-bytes-0123456789";
        fixture.SetPayloadDescriptor(payload);
        fixture.store->set_response(MakeDurableWriteResponse(fixture.request.chunk_id()));

        fixture.service->Pull(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.backend.WaitForSubmission(kAsyncTimeout));

        fixture.backend.SetTargetBytes(payload);
        fixture.backend.CompleteRead(true);

        ASSERT_EQ(fixture.store->write_calls(), 1u);
        const storedemo::WriteChunkRequest recorded = fixture.store->last_request();
        EXPECT_FALSE(recorded.request_id.empty());
        EXPECT_EQ(recorded.identity.chunk_id, fixture.request.chunk_id());
        EXPECT_FALSE(recorded.identity.object_id.empty());
        EXPECT_EQ(recorded.identity.version, 7u);
        EXPECT_EQ(recorded.identity.chunk_index, 0u);
        EXPECT_EQ(recorded.identity.offset, 0u);
        ASSERT_TRUE(recorded.expected_size.has_value());
        EXPECT_EQ(*recorded.expected_size, payload.size());
        EXPECT_EQ(recorded.expected_checksum.algorithm, storedemo::ChunkChecksumAlgorithm::kSha256);
        EXPECT_EQ(recorded.expected_checksum.value, MakePullChecksum(payload).value());
        EXPECT_EQ(recorded.payload, payload);

        EXPECT_EQ(fixture.done.runs(), 1);
        ASSERT_EQ(fixture.order->size(), 2u);
        EXPECT_EQ((*fixture.order)[0], "store");
        EXPECT_EQ((*fixture.order)[1], "ack");
    }

    TEST(RdmaTransportContractTest, PullServiceReadFailureSkipsStoreAndFails)
    {
        PullServiceFixture fixture;
        const std::string payload = "read-failure-chunk";
        fixture.SetPayloadDescriptor(payload);

        fixture.service->Pull(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.backend.WaitForSubmission(kAsyncTimeout));

        fixture.backend.CompleteRead(false, "simulated READ failure");

        EXPECT_EQ(fixture.done.runs(), 1);
        EXPECT_EQ(fixture.store->write_calls(), 0u);
        EXPECT_TRUE(fixture.controller.Failed());
        EXPECT_EQ(fixture.controller.ErrorText(), "simulated READ failure");
        EXPECT_FALSE(fixture.response.ok());
        EXPECT_FALSE(fixture.response.durable());
    }

    TEST(RdmaTransportContractTest, PullServiceStoreFailureDoesNotReturnDurableAck)
    {
        PullServiceFixture fixture;
        const std::string payload = "store-failure-chunk";
        fixture.SetPayloadDescriptor(payload);

        storedemo::WriteChunkResponse failure;
        failure.status = storedemo::StorageNodeStatusCode::kIoError;
        failure.error_detail = "disk full";
        failure.durable = false;
        fixture.store->set_response(failure);

        fixture.service->Pull(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.backend.WaitForSubmission(kAsyncTimeout));
        fixture.backend.SetTargetBytes(payload);
        fixture.backend.CompleteRead(true);

        EXPECT_EQ(fixture.store->write_calls(), 1u);
        EXPECT_EQ(fixture.done.runs(), 1);
        EXPECT_TRUE(fixture.controller.Failed());
        EXPECT_EQ(fixture.controller.ErrorText(), "disk full");
        EXPECT_FALSE(fixture.response.ok());
        EXPECT_FALSE(fixture.response.durable());
    }

    TEST(RdmaTransportContractTest, PullServiceChecksumMismatchIsReportedAsFailure)
    {
        PullServiceFixture fixture;
        const std::string payload = "checksum-mismatch-chunk";
        fixture.SetPayloadDescriptor(payload);

        storedemo::WriteChunkResponse mismatch;
        mismatch.status = storedemo::StorageNodeStatusCode::kChecksumMismatch;
        mismatch.error_detail = "chunk checksum mismatch";
        mismatch.durable = false;
        fixture.store->set_response(mismatch);

        fixture.service->Pull(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.backend.WaitForSubmission(kAsyncTimeout));
        fixture.backend.SetTargetBytes("corrupted-bytes");
        fixture.backend.CompleteRead(true);

        EXPECT_EQ(fixture.done.runs(), 1);
        EXPECT_TRUE(fixture.controller.Failed());
        EXPECT_EQ(fixture.controller.ErrorText(), "chunk checksum mismatch");
        EXPECT_FALSE(fixture.response.ok());
        EXPECT_FALSE(fixture.response.durable());
    }

    TEST(RdmaTransportContractTest, PullServiceIdempotentDuplicateReturnsDurableAlreadyExists)
    {
        PullServiceFixture fixture;
        const std::string payload = "duplicate-chunk-bytes";
        fixture.SetPayloadDescriptor(payload);

        storedemo::WriteChunkResponse duplicate;
        duplicate.status = storedemo::StorageNodeStatusCode::kOk;
        duplicate.durable = true;
        duplicate.already_exists = true;
        duplicate.metadata.identity.chunk_id = fixture.request.chunk_id();
        fixture.store->set_response(duplicate);

        fixture.service->Pull(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.backend.WaitForSubmission(kAsyncTimeout));
        fixture.backend.SetTargetBytes(payload);
        fixture.backend.CompleteRead(true);

        EXPECT_EQ(fixture.done.runs(), 1);
        EXPECT_FALSE(fixture.controller.Failed());
        EXPECT_TRUE(fixture.response.ok());
        EXPECT_TRUE(fixture.response.durable());
        EXPECT_TRUE(fixture.response.already_exists());
    }

    TEST(RdmaTransportContractTest, PullServiceConflictDoesNotReturnSuccess)
    {
        PullServiceFixture fixture;
        const std::string payload = "conflicting-chunk-bytes";
        fixture.SetPayloadDescriptor(payload);

        storedemo::WriteChunkResponse conflict;
        conflict.status = storedemo::StorageNodeStatusCode::kConflict;
        conflict.error_detail = "chunk identity conflicts with existing content";
        conflict.durable = false;
        fixture.store->set_response(conflict);

        fixture.service->Pull(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.backend.WaitForSubmission(kAsyncTimeout));
        fixture.backend.SetTargetBytes(payload);
        fixture.backend.CompleteRead(true);

        EXPECT_EQ(fixture.done.runs(), 1);
        EXPECT_TRUE(fixture.controller.Failed());
        EXPECT_FALSE(fixture.response.ok());
        EXPECT_FALSE(fixture.response.durable());
    }

    TEST(RdmaTransportContractTest, PullServiceDuplicateReadCompletionRunsOnce)
    {
        PullServiceFixture fixture;
        const std::string payload = "double-completion-chunk";
        fixture.SetPayloadDescriptor(payload);
        fixture.store->set_response(MakeDurableWriteResponse(fixture.request.chunk_id()));

        fixture.service->Pull(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.backend.WaitForSubmission(kAsyncTimeout));
        fixture.backend.SetTargetBytes(payload);

        fixture.backend.CompleteRead(true);
        fixture.backend.CompleteRead(true);

        EXPECT_EQ(fixture.store->write_calls(), 1u);
        EXPECT_EQ(fixture.done.runs(), 1);
        EXPECT_FALSE(fixture.controller.Failed());
    }

    TEST(RdmaTransportContractTest, PullServiceMissingBackendFailsExplicitly)
    {
        std::shared_ptr<RecordingChunkStore> store =
            std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());
        storedemo::StorageRdmaService service(store, nullptr);

        TestRpcController controller;
        raft::rdma::PullRequest request;
        request.set_chunk_id(MakeValidPullChunkId());
        request.set_length(1);
        request.set_remote_address(0x1000);
        request.set_remote_rkey(1);
        *request.mutable_checksum() = MakePullChecksum("x");
        raft::rdma::PullResponse response;
        CountingClosure done;

        service.Pull(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_NE(controller.ErrorText().find("backend"), std::string::npos);
        EXPECT_EQ(store->write_calls(), 0u);
    }

    TEST(RdmaTransportContractTest, PullServiceTargetRegionFailureFailsBeforeRead)
    {
        PullServiceFixture fixture;
        const std::string payload = "no-region-chunk";
        fixture.SetPayloadDescriptor(payload);
        fixture.backend.SetCreateFailure("no registered protection domain");

        fixture.service->Pull(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);

        EXPECT_EQ(fixture.done.runs(), 1);
        EXPECT_TRUE(fixture.controller.Failed());
        EXPECT_EQ(fixture.controller.ErrorText(), "no registered protection domain");
        EXPECT_EQ(fixture.backend.submit_calls(), 0);
        EXPECT_EQ(fixture.store->write_calls(), 0u);
    }

    TEST(RdmaTransportContractTest, PullServiceSubmitFailureFailsBeforeStore)
    {
        PullServiceFixture fixture;
        const std::string payload = "submit-failure-chunk";
        fixture.SetPayloadDescriptor(payload);
        fixture.backend.SetSubmitFailure("ibv_post_send failed");

        fixture.service->Pull(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);

        EXPECT_EQ(fixture.done.runs(), 1);
        EXPECT_TRUE(fixture.controller.Failed());
        EXPECT_EQ(fixture.controller.ErrorText(), "ibv_post_send failed");
        EXPECT_EQ(fixture.store->write_calls(), 0u);
    }

    TEST(RdmaTransportContractTest, PullServiceRejectsInvalidRequestBeforeRead)
    {
        const auto expect_rejected = [](const std::function<void(raft::rdma::PullRequest&)>& mutate)
        {
            PullServiceFixture fixture;
            const std::string payload = "x";
            fixture.SetPayloadDescriptor(payload);
            mutate(fixture.request);

            fixture.service->Pull(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);

            EXPECT_EQ(fixture.done.runs(), 1);
            EXPECT_TRUE(fixture.controller.Failed());
            EXPECT_EQ(fixture.backend.submit_calls(), 0);
            EXPECT_EQ(fixture.store->write_calls(), 0u);
        };

        expect_rejected([](raft::rdma::PullRequest& request) { request.set_chunk_id(""); });
        expect_rejected([](raft::rdma::PullRequest& request) { request.set_length(0); });
        expect_rejected([](raft::rdma::PullRequest& request)
                        { request.set_length(storedemo::kProductionChunkSizeBytes + 1); });
        expect_rejected([](raft::rdma::PullRequest& request) { request.set_remote_address(0); });
        expect_rejected([](raft::rdma::PullRequest& request) { request.set_remote_rkey(0); });
        expect_rejected([](raft::rdma::PullRequest& request)
                        {
                            request.set_remote_address(std::numeric_limits<std::uint64_t>::max());
                            request.set_length(2);
                        });
        expect_rejected([](raft::rdma::PullRequest& request) { request.clear_checksum(); });
        expect_rejected([](raft::rdma::PullRequest& request) { request.mutable_checksum()->set_value(""); });
    }

    TEST(RdmaTransportContractTest, PullServiceAcceptsMaximumChunkSizeBoundary)
    {
        PullServiceFixture fixture;
        fixture.request.set_chunk_id(MakeValidPullChunkId());
        fixture.request.set_length(storedemo::kProductionChunkSizeBytes);
        fixture.request.set_remote_address(0x1000);
        fixture.request.set_remote_rkey(1);
        fixture.request.mutable_checksum()->set_algorithm(raft::rdma::RDMA_CHUNK_CHECKSUM_ALGORITHM_SHA256);
        fixture.request.mutable_checksum()->set_value(std::string(64, 'a'));
        fixture.request.mutable_checksum()->set_size_bytes(storedemo::kProductionChunkSizeBytes);

        fixture.service->Pull(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);

        EXPECT_EQ(fixture.done.runs(), 0);
        ASSERT_TRUE(fixture.backend.WaitForSubmission(kAsyncTimeout));

        fixture.backend.CompleteRead(false, "test-stop");
        EXPECT_EQ(fixture.done.runs(), 1);
    }

    TEST(RdmaTransportContractTest, PullServiceRunsStorePhaseOnBoundedExecutor)
    {
        storedemo::BoundedStorageExecutor executor({2, 16});
        PullServiceFixture fixture(&executor);
        const std::string payload = "executor-payload";
        fixture.SetPayloadDescriptor(payload);
        fixture.store->set_response(MakeDurableWriteResponse(fixture.request.chunk_id()));

        fixture.service->Pull(&fixture.controller, &fixture.request, &fixture.response, &fixture.done);
        ASSERT_TRUE(fixture.backend.WaitForSubmission(kAsyncTimeout));
        fixture.backend.SetTargetBytes(payload);
        fixture.backend.CompleteRead(true);

        ASSERT_TRUE(fixture.done.WaitForRuns(1, kAsyncTimeout));
        EXPECT_EQ(fixture.store->write_calls(), 1u);
        EXPECT_FALSE(fixture.controller.Failed());
        EXPECT_TRUE(fixture.response.durable());

        const storedemo::StorageExecutorShutdownResult shutdown = executor.Shutdown();
        EXPECT_TRUE(shutdown.stopped);
    }

    TEST(RdmaTransportContractTest, PullServiceEndToEndThroughRdmaServerCompletesAfterStoreWrite)
    {
        PullServiceFixture fixture;
        const std::string payload = "end-to-end-pull";
        fixture.SetPayloadDescriptor(payload);
        fixture.store->set_response(MakeDurableWriteResponse(fixture.request.chunk_id()));

        InProcessServer server(fixture.service.get());
        InProcessConnection connection;
        connection.set_server(&server);
        server.set_client(&connection);

        raft::rdma::RdmaControlService::Stub stub(&connection);
        WaitingClosure done;

        stub.Pull(&fixture.controller, &fixture.request, &fixture.response, &done);
        ASSERT_TRUE(fixture.backend.WaitForSubmission(kAsyncTimeout));
        EXPECT_EQ(done.runs(), 0);
        EXPECT_EQ(fixture.store->write_calls(), 0u);
        EXPECT_EQ(server.responses(), 0);

        fixture.backend.SetTargetBytes(payload);
        fixture.backend.CompleteRead(true);

        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));
        EXPECT_EQ(fixture.store->write_calls(), 1u);
        EXPECT_FALSE(fixture.controller.Failed());
        EXPECT_TRUE(fixture.response.ok());
        EXPECT_TRUE(fixture.response.durable());
        EXPECT_EQ(server.responses(), 1);
        EXPECT_EQ(server.pending_request_count(), 0u);
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, PullServiceClientCloseDuringReadDropsLateAck)
    {
        PullServiceFixture fixture;
        const std::string payload = "client-close-pull";
        fixture.SetPayloadDescriptor(payload);
        fixture.store->set_response(MakeDurableWriteResponse(fixture.request.chunk_id()));

        InProcessServer server(fixture.service.get());
        InProcessConnection connection;
        connection.set_server(&server);
        server.set_client(&connection);

        raft::rdma::RdmaControlService::Stub stub(&connection);
        WaitingClosure done;

        stub.Pull(&fixture.controller, &fixture.request, &fixture.response, &done);
        ASSERT_TRUE(fixture.backend.WaitForSubmission(kAsyncTimeout));

        connection.Close();
        EXPECT_EQ(done.runs(), 1);
        EXPECT_TRUE(fixture.controller.Failed());

        fixture.backend.SetTargetBytes(payload);
        fixture.backend.CompleteRead(true);

        EXPECT_EQ(fixture.store->write_calls(), 1u);
        EXPECT_EQ(server.responses(), 1);
        EXPECT_EQ(done.runs(), 1);
        EXPECT_EQ(server.pending_request_count(), 0u);
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
    }

    TEST(RdmaTransportContractTest, PullServiceServerTransportFailureSkipsAckButFinishesContext)
    {
        PullServiceFixture fixture;
        const std::string payload = "server-failure-pull";
        fixture.SetPayloadDescriptor(payload);
        fixture.store->set_response(MakeDurableWriteResponse(fixture.request.chunk_id()));

        InProcessServer server(fixture.service.get());
        WaitingClosure done;
        InProcessConnection connection;
        connection.set_server(&server);
        server.set_client(&connection);

        raft::rdma::RdmaControlService::Stub stub(&connection);

        stub.Pull(&fixture.controller, &fixture.request, &fixture.response, &done);
        ASSERT_TRUE(fixture.backend.WaitForSubmission(kAsyncTimeout));

        server.OnTransportFailure("client link down");

        fixture.backend.SetTargetBytes(payload);
        fixture.backend.CompleteRead(true);

        EXPECT_EQ(fixture.store->write_calls(), 1u);
        EXPECT_EQ(server.responses(), 0);
        EXPECT_EQ(server.pending_request_count(), 0u);
        EXPECT_EQ(done.runs(), 0);

        connection.Close();
        EXPECT_EQ(done.runs(), 1);
        EXPECT_TRUE(fixture.controller.Failed());
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
    }

#endif

    // 可控存储替身：WriteChunk 阻塞到 ReleaseWrite，用于验证 durable ACK 时序。
    class GatedChunkStore final : public storedemo::ChunkStore
    {
    public:
        storedemo::WriteChunkResponse WriteChunk(const storedemo::WriteChunkRequest& request) override
        {
            std::unique_lock<std::mutex> lock(mutex_);
            last_request_ = request;
            ++write_calls_;
            write_started_ = true;
            cv_.notify_all();
            cv_.wait(lock, [this] { return released_; });
            return response_;
        }

        storedemo::ReadChunkResponse ReadChunk(const storedemo::ReadChunkRequest&) override
        {
            return {};
        }

        storedemo::DeleteChunkResponse DeleteChunk(const storedemo::DeleteChunkRequest&) override
        {
            return {};
        }

        storedemo::StatChunkResponse StatChunk(const storedemo::StatChunkRequest&) override
        {
            return {};
        }

        storedemo::ListChunksResponse ListChunks(const storedemo::ListChunksRequest&) override
        {
            return {};
        }

        void set_response(storedemo::WriteChunkResponse response)
        {
            std::lock_guard<std::mutex> lock(mutex_);
            response_ = std::move(response);
        }

        void ReleaseWrite()
        {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                released_ = true;
            }
            cv_.notify_all();
        }

        bool WaitForWriteStarted(std::chrono::milliseconds timeout)
        {
            std::unique_lock<std::mutex> lock(mutex_);
            return cv_.wait_for(lock, timeout, [this] { return write_started_; });
        }

        std::size_t write_calls() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return write_calls_;
        }

        storedemo::WriteChunkRequest last_request() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return last_request_;
        }

    private:
        mutable std::mutex mutex_;
        std::condition_variable cv_;
        storedemo::WriteChunkResponse response_;
        storedemo::WriteChunkRequest last_request_;
        std::size_t write_calls_ = 0;
        bool write_started_ = false;
        bool released_ = false;
    };

    // 记录每次 WriteChunk 请求，验证后一次写入不影响前一次已拷贝的数据。
    class SequenceChunkStore final : public storedemo::ChunkStore
    {
    public:
        storedemo::WriteChunkResponse WriteChunk(const storedemo::WriteChunkRequest& request) override
        {
            std::lock_guard<std::mutex> lock(mutex_);
            requests_.push_back(request);
            return response_;
        }

        storedemo::ReadChunkResponse ReadChunk(const storedemo::ReadChunkRequest&) override
        {
            return {};
        }

        storedemo::DeleteChunkResponse DeleteChunk(const storedemo::DeleteChunkRequest&) override
        {
            return {};
        }

        storedemo::StatChunkResponse StatChunk(const storedemo::StatChunkRequest&) override
        {
            return {};
        }

        storedemo::ListChunksResponse ListChunks(const storedemo::ListChunksRequest&) override
        {
            return {};
        }

        void set_response(storedemo::WriteChunkResponse response)
        {
            std::lock_guard<std::mutex> lock(mutex_);
            response_ = std::move(response);
        }

        std::vector<storedemo::WriteChunkRequest> requests() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return requests_;
        }

    private:
        mutable std::mutex mutex_;
        storedemo::WriteChunkResponse response_;
        std::vector<storedemo::WriteChunkRequest> requests_;
    };

    raft::rdma::PushReadyRequest MakePushReadyRequest(const std::string& chunk_id,
                                                      const std::string& payload,
                                                      std::uint32_t slot_id,
                                                      std::uint64_t connection_generation,
                                                      std::uint64_t pool_generation,
                                                      std::uint64_t slot_generation)
    {
        raft::rdma::PushReadyRequest request;
        request.set_chunk_id(chunk_id);
        request.set_offset(0);
        request.set_length(payload.size());
        *request.mutable_checksum() = MakePullChecksum(payload);
        request.set_slot_id(slot_id);
        request.set_connection_generation(connection_generation);
        request.set_pool_generation(pool_generation);
        request.set_slot_generation(slot_generation);
        return request;
    }

    void WriteSlotBytes(rdma::ClientSlotPool& pool, std::uint32_t slot_id, const std::string& payload)
    {
        void* target = const_cast<void*>(pool.slot_data(slot_id));
        if (target != nullptr)
        {
            std::memcpy(target, payload.data(), payload.size());
        }
    }

    bool WaitForServerPendingRequests(rdma::RdmaServer& server,
                                      std::size_t expected,
                                      std::chrono::milliseconds timeout)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline)
        {
            if (server.pending_request_count() == expected)
            {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        return server.pending_request_count() == expected;
    }

    struct PushServiceFixture
    {
        PushServiceFixture(FakeSlotMemoryProvider& provider,
                           std::shared_ptr<storedemo::ChunkStore> store,
                           storedemo::BoundedStorageExecutor* executor = nullptr,
                           std::size_t slot_count = 2,
                           std::size_t slot_capacity = 4096,
                           std::uint64_t connection_generation = 3,
                           std::uint64_t pool_generation = 4,
                           const std::string& node_id = "storage-node-1")
        {
            std::string error;
            pool = MakeSlotPool(provider,
                                slot_count,
                                slot_capacity,
                                connection_generation,
                                pool_generation,
                                node_id,
                                &error);
            service = std::make_unique<storedemo::StorageRdmaService>(
                std::move(store), nullptr, executor, pool.get());
        }

        std::unique_ptr<rdma::ClientSlotPool> pool;
        std::unique_ptr<storedemo::StorageRdmaService> service;
    };

    // 客户端 Push 测试连接：捕获 WRITE 提交并可手动驱动 completion，READY 走真实 RPC 链路。
    class PushWriteConnection final : public rdma::RdmaConnection
    {
    public:
        PushWriteConnection() : rdma::RdmaConnection("in-process", "0")
        {
        }

        void set_server(rdma::RdmaServer* server)
        {
            server_ = server;
        }

        void DeliverResponse(const std::string& frame)
        {
            OnRpcResponse(frame.data(), frame.size());
        }

        bool WaitForWriteSubmission(std::chrono::milliseconds timeout)
        {
            std::unique_lock<std::mutex> lock(mutex_);
            return cv_.wait_for(lock, timeout, [this] { return write_submissions_ > 0; });
        }

        void CompleteWrite(bool ok, std::string error = {})
        {
            rdma::RdmaWriteCompletion completion;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                completion = write_completion_;
            }
            if (completion)
            {
                completion(ok, std::move(error));
            }
        }

        int write_submissions() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return write_submissions_;
        }

        rdma::RdmaWriteRequest last_write() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return last_write_;
        }

    protected:
        bool SubmitFramedRequest(std::string framed_request, std::string* error) override
        {
            if (server_ == nullptr)
            {
                if (error != nullptr)
                {
                    *error = "no server bound";
                }
                return false;
            }
            server_->OnRpcRequest(framed_request.data(), framed_request.size());
            if (error != nullptr)
            {
                error->clear();
            }
            return true;
        }

        bool SubmitWrite(const rdma::RdmaWriteRequest& request,
                         rdma::RdmaWriteCompletion completion,
                         std::string* error) override
        {
            std::lock_guard<std::mutex> lock(mutex_);
            last_write_ = request;
            write_completion_ = std::move(completion);
            ++write_submissions_;
            cv_.notify_all();
            if (error != nullptr)
            {
                error->clear();
            }
            return true;
        }

    private:
        rdma::RdmaServer* server_ = nullptr;
        mutable std::mutex mutex_;
        std::condition_variable cv_;
        rdma::RdmaWriteRequest last_write_;
        rdma::RdmaWriteCompletion write_completion_;
        int write_submissions_ = 0;
    };

    TEST(RdmaTransportContractTest, PushWritePostReturnsBeforeCompletion)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());
        PushServiceFixture fixture(provider, store);
        const std::string payload = "push-post-async";
        const std::string chunk_id = MakeValidPullChunkId();
        store->set_response(MakeDurableWriteResponse(chunk_id));

        std::string error;
        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*fixture.pool), &error)) << error;
        const std::optional<rdma::RemoteSlot> slot =
            map.SelectFreeSlot("storage-node-1", payload.size(), &error);
        ASSERT_TRUE(slot.has_value()) << error;

        std::unique_ptr<rdma::RdmaMemoryRegion> source =
            rdma::RdmaMemoryRegion::Allocate(payload.size(), &error);
        ASSERT_NE(source, nullptr) << error;
        std::memcpy(source->data(), payload.data(), payload.size());

        raft::rdma::PushReadyRequest ready =
            MakePushReadyRequest(chunk_id, payload, slot->slot_id, 3, 4, 4);

        PushWriteConnection connection;
        InProcessServer server(fixture.service.get());
        server.set_response_delivery(
            [&connection](const std::string& frame) { connection.DeliverResponse(frame); });
        connection.set_server(&server);

        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        WaitingClosure done;

        ASSERT_TRUE(connection.PushChunk(*slot, *source, ready, &controller, &response, &done, &error)) << error;
        ASSERT_TRUE(connection.WaitForWriteSubmission(kAsyncTimeout));

        EXPECT_EQ(connection.write_submissions(), 1);
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
        EXPECT_EQ(server.responses(), 0);
        EXPECT_EQ(done.runs(), 0);
        EXPECT_EQ(store->write_calls(), 0u);
        EXPECT_EQ(connection.last_write().length, payload.size());
        EXPECT_EQ(connection.last_write().remote_addr, slot->remote_addr);
        EXPECT_EQ(connection.last_write().remote_rkey, slot->rkey);
    }

    TEST(RdmaTransportContractTest, PushWriteBufferLifetime)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());
        PushServiceFixture fixture(provider, store);
        const std::string payload = "push-buffer-lifetime";
        const std::string chunk_id = MakeValidPullChunkId();
        store->set_response(MakeDurableWriteResponse(chunk_id));

        std::string error;
        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*fixture.pool), &error)) << error;
        const std::optional<rdma::RemoteSlot> slot =
            map.SelectFreeSlot("storage-node-1", payload.size(), &error);
        ASSERT_TRUE(slot.has_value()) << error;

        std::unique_ptr<rdma::RdmaMemoryRegion> source =
            rdma::RdmaMemoryRegion::Allocate(payload.size(), &error);
        ASSERT_NE(source, nullptr) << error;
        std::memcpy(source->data(), payload.data(), payload.size());

        raft::rdma::PushReadyRequest ready =
            MakePushReadyRequest(chunk_id, payload, slot->slot_id, 3, 4, 4);

        PushWriteConnection connection;
        InProcessServer server(fixture.service.get());
        server.set_response_delivery(
            [&connection](const std::string& frame) { connection.DeliverResponse(frame); });
        connection.set_server(&server);

        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        WaitingClosure done;

        ASSERT_TRUE(connection.PushChunk(*slot, *source, ready, &controller, &response, &done, &error)) << error;
        ASSERT_TRUE(connection.WaitForWriteSubmission(kAsyncTimeout));
        EXPECT_EQ(server.responses(), 0);

        WriteSlotBytes(*fixture.pool, slot->slot_id, payload);
        connection.CompleteWrite(true);

        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));
        EXPECT_TRUE(response.durable());
        ASSERT_EQ(store->write_calls(), 1u);
        EXPECT_EQ(store->last_request().payload, payload);

        EXPECT_NE(source->data(), nullptr);
        EXPECT_EQ(source->size(), payload.size());
        EXPECT_EQ(fixture.pool->Slot(slot->slot_id)->state, rdma::SlotState::kFree);
    }

    TEST(RdmaTransportContractTest, PushReadyIsPostedFromWriteCompletionOnSameRcQp)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());
        PushServiceFixture fixture(provider, store);
        const std::string payload = "push-same-qp";
        const std::string chunk_id = MakeValidPullChunkId();
        store->set_response(MakeDurableWriteResponse(chunk_id));

        std::string error;
        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*fixture.pool), &error)) << error;
        const std::optional<rdma::RemoteSlot> slot =
            map.SelectFreeSlot("storage-node-1", payload.size(), &error);
        ASSERT_TRUE(slot.has_value()) << error;

        std::unique_ptr<rdma::RdmaMemoryRegion> source =
            rdma::RdmaMemoryRegion::Allocate(payload.size(), &error);
        ASSERT_NE(source, nullptr) << error;
        std::memcpy(source->data(), payload.data(), payload.size());

        raft::rdma::PushReadyRequest ready =
            MakePushReadyRequest(chunk_id, payload, slot->slot_id, 3, 4, 4);

        PushWriteConnection connection;
        InProcessServer server(fixture.service.get());
        server.set_response_delivery(
            [&connection](const std::string& frame) { connection.DeliverResponse(frame); });
        connection.set_server(&server);

        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        WaitingClosure done;

        ASSERT_TRUE(connection.PushChunk(*slot, *source, ready, &controller, &response, &done, &error)) << error;
        ASSERT_TRUE(connection.WaitForWriteSubmission(kAsyncTimeout));
        EXPECT_EQ(server.responses(), 0);

        WriteSlotBytes(*fixture.pool, slot->slot_id, payload);
        connection.CompleteWrite(true);

        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));
        EXPECT_FALSE(controller.Failed());
        EXPECT_EQ(connection.write_submissions(), 1);
        EXPECT_EQ(server.responses(), 1);
        EXPECT_TRUE(response.durable());
    }

    TEST(RdmaTransportContractTest, PushFailedWriteCompletionDoesNotPostReady)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());
        PushServiceFixture fixture(provider, store);
        const std::string payload = "push-write-failure";
        const std::string chunk_id = MakeValidPullChunkId();

        std::string error;
        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*fixture.pool), &error)) << error;
        const std::optional<rdma::RemoteSlot> slot =
            map.SelectFreeSlot("storage-node-1", payload.size(), &error);
        ASSERT_TRUE(slot.has_value()) << error;

        std::unique_ptr<rdma::RdmaMemoryRegion> source =
            rdma::RdmaMemoryRegion::Allocate(payload.size(), &error);
        ASSERT_NE(source, nullptr) << error;

        raft::rdma::PushReadyRequest ready =
            MakePushReadyRequest(chunk_id, payload, slot->slot_id, 3, 4, 4);

        PushWriteConnection connection;
        InProcessServer server(fixture.service.get());
        server.set_response_delivery(
            [&connection](const std::string& frame) { connection.DeliverResponse(frame); });
        connection.set_server(&server);

        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        WaitingClosure done;

        ASSERT_TRUE(connection.PushChunk(*slot, *source, ready, &controller, &response, &done, &error)) << error;
        ASSERT_TRUE(connection.WaitForWriteSubmission(kAsyncTimeout));

        connection.CompleteWrite(false, "simulated write failure");

        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));
        EXPECT_TRUE(controller.Failed());
        EXPECT_EQ(controller.ErrorText(), "simulated write failure");
        EXPECT_EQ(server.responses(), 0);
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
        EXPECT_EQ(store->write_calls(), 0u);
    }

    TEST(RdmaTransportContractTest, PushReadyMessageCarriesSlotChunkAndGeneration)
    {
        raft::rdma::PushReadyRequest request;
        request.set_chunk_id("object-1~7~0");
        request.set_length(4096);
        request.set_slot_id(1);
        request.set_connection_generation(3);
        request.set_pool_generation(4);
        request.set_slot_generation(4);

        std::string bytes;
        ASSERT_TRUE(request.SerializeToString(&bytes));
        EXPECT_LT(bytes.size(), 512u);

        raft::rdma::PushReadyRequest parsed;
        ASSERT_TRUE(parsed.ParseFromString(bytes));
        EXPECT_EQ(parsed.chunk_id(), "object-1~7~0");
        EXPECT_EQ(parsed.length(), 4096u);
        EXPECT_EQ(parsed.slot_id(), 1u);
        EXPECT_EQ(parsed.connection_generation(), 3u);
        EXPECT_EQ(parsed.pool_generation(), 4u);
        EXPECT_EQ(parsed.slot_generation(), 4u);
    }

    TEST(RdmaTransportContractTest, PushClientSlotPoolsAreConnectionScopedForTwoClients)
    {
        FakeSlotMemoryProvider provider_a;
        FakeSlotMemoryProvider provider_b;
        std::string error;

        std::unique_ptr<rdma::ClientSlotPool> pool_a =
            MakeSlotPool(provider_a, 2, 4096, 1, 1, "storage-node-a", &error);
        ASSERT_NE(pool_a, nullptr) << error;
        std::unique_ptr<rdma::ClientSlotPool> pool_b =
            MakeSlotPool(provider_b, 2, 4096, 2, 2, "storage-node-b", &error);
        ASSERT_NE(pool_b, nullptr) << error;

        EXPECT_NE(pool_a->storage_node_id(), pool_b->storage_node_id());
        EXPECT_NE(pool_a->connection_generation(), pool_b->connection_generation());

        const std::vector<rdma::RemoteSlot> slots_a = pool_a->Snapshot();
        const std::vector<rdma::RemoteSlot> slots_b = pool_b->Snapshot();
        ASSERT_EQ(slots_a.size(), 2u);
        ASSERT_EQ(slots_b.size(), 2u);
        EXPECT_EQ(slots_a[0].slot_id, slots_b[0].slot_id);
        EXPECT_NE(slots_a[0].remote_addr, slots_b[0].remote_addr);

        ASSERT_TRUE(pool_a->MarkReady(0, 1, &error)) << error;
        EXPECT_EQ(pool_b->Slot(0)->state, rdma::SlotState::kFree);
    }

    TEST(RdmaTransportContractTest, PushSameSlotIdAcrossPoolsIsNotInterchangeable)
    {
        FakeSlotMemoryProvider provider_a;
        FakeSlotMemoryProvider provider_b;
        auto store_a = std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());
        auto store_b = std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());

        PushServiceFixture fixture_a(provider_a, store_a, nullptr, 2, 4096, 3, 4, "storage-node-a");
        PushServiceFixture fixture_b(provider_b, store_b, nullptr, 2, 4096, 5, 6, "storage-node-b");

        const std::string payload = "push-node-a-chunk";
        const std::string chunk_id = MakeValidPullChunkId();
        store_a->set_response(MakeDurableWriteResponse(chunk_id));

        WriteSlotBytes(*fixture_a.pool, 0, payload);
        raft::rdma::PushReadyRequest request = MakePushReadyRequest(chunk_id, payload, 0, 3, 4, 4);
        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        CountingClosure done;

        fixture_a.service->PushReady(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(response.durable());
        EXPECT_EQ(store_a->write_calls(), 1u);
        EXPECT_EQ(store_b->write_calls(), 0u);

        ASSERT_TRUE(fixture_b.pool->Slot(0).has_value());
        EXPECT_EQ(fixture_b.pool->Slot(0)->state, rdma::SlotState::kFree);
        EXPECT_NE(fixture_a.pool->Slot(0)->remote_addr, fixture_b.pool->Slot(0)->remote_addr);
    }

    TEST(RdmaTransportContractTest, PushPoolExhaustionDoesNotAffectOtherClient)
    {
        FakeSlotMemoryProvider provider_a;
        FakeSlotMemoryProvider provider_b;
        std::string error;

        std::unique_ptr<rdma::ClientSlotPool> pool_a =
            MakeSlotPool(provider_a, 2, 4096, 1, 1, "storage-node-a", &error);
        ASSERT_NE(pool_a, nullptr) << error;
        std::unique_ptr<rdma::ClientSlotPool> pool_b =
            MakeSlotPool(provider_b, 2, 4096, 1, 1, "storage-node-b", &error);
        ASSERT_NE(pool_b, nullptr) << error;

        rdma::RemoteSlotMap map_a;
        ASSERT_TRUE(map_a.StorePool(MakeRemotePool(*pool_a), &error)) << error;
        ASSERT_TRUE(map_a.SelectFreeSlot("storage-node-a", 1, &error).has_value()) << error;
        ASSERT_TRUE(map_a.SelectFreeSlot("storage-node-a", 1, &error).has_value()) << error;
        EXPECT_EQ(map_a.free_slot_count("storage-node-a"), 0u);
        EXPECT_FALSE(map_a.SelectFreeSlot("storage-node-a", 1, &error).has_value());

        EXPECT_EQ(pool_b->Slot(0)->state, rdma::SlotState::kFree);
        EXPECT_EQ(pool_b->Slot(1)->state, rdma::SlotState::kFree);
    }

    TEST(RdmaTransportContractTest, PushClientMirrorCannotInventSlots)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 1, 1, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        EXPECT_FALSE(map.SelectFreeSlot("storage-node-1", 1, &error).has_value());
        EXPECT_FALSE(map.HasPool("storage-node-1"));

        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;
        EXPECT_FALSE(map.SelectFreeSlot("other-storage-node", 1, &error).has_value());
        EXPECT_FALSE(map.ValidateGenerations("storage-node-1", 2, 1, &error));
        EXPECT_TRUE(map.ValidateGenerations("storage-node-1", 1, 1, &error));

        ASSERT_TRUE(map.SelectFreeSlot("storage-node-1", 1, &error).has_value()) << error;
        EXPECT_FALSE(map.MarkReady("storage-node-1", 99, 1, &error));
        EXPECT_FALSE(error.empty());
    }

    TEST(RdmaTransportContractTest, PushSlotStateMachineFollowsFreeWritingReadyFlushingFree)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 1, 1, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;

        const std::optional<rdma::RemoteSlot> selected = map.SelectFreeSlot("storage-node-1", 1, &error);
        ASSERT_TRUE(selected.has_value()) << error;
        EXPECT_EQ(selected->state, rdma::SlotState::kWriting);

        ASSERT_TRUE(map.MarkReady("storage-node-1", selected->slot_id, 1, &error)) << error;
        EXPECT_EQ(map.Slot("storage-node-1", selected->slot_id)->state, rdma::SlotState::kReady);

        ASSERT_TRUE(map.MarkFlushing("storage-node-1", selected->slot_id, 1, &error)) << error;
        EXPECT_EQ(map.Slot("storage-node-1", selected->slot_id)->state, rdma::SlotState::kFlushing);

        ASSERT_TRUE(map.ReleaseSlot("storage-node-1", selected->slot_id, 1, &error)) << error;
        EXPECT_EQ(map.Slot("storage-node-1", selected->slot_id)->state, rdma::SlotState::kFree);
    }

    TEST(RdmaTransportContractTest, PushIllegalSlotTransitionsAreRejected)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 1, 1, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;

        const std::optional<rdma::RemoteSlot> selected = map.SelectFreeSlot("storage-node-1", 1, &error);
        ASSERT_TRUE(selected.has_value()) << error;

        EXPECT_FALSE(map.MarkFlushing("storage-node-1", selected->slot_id, 1, &error));
        EXPECT_FALSE(map.ReleaseSlot("storage-node-1", selected->slot_id, 1, &error));
        EXPECT_FALSE(map.MarkReady("storage-node-1", selected->slot_id, 2, &error));

        ASSERT_TRUE(map.MarkReady("storage-node-1", selected->slot_id, 1, &error)) << error;
        EXPECT_FALSE(map.MarkReady("storage-node-1", selected->slot_id, 1, &error));
        EXPECT_FALSE(map.AbortWriting("storage-node-1", selected->slot_id, 1, &error));
        EXPECT_FALSE(map.MarkFlushing("storage-node-1", selected->slot_id, 2, &error));
        EXPECT_EQ(map.Slot("storage-node-1", selected->slot_id)->state, rdma::SlotState::kReady);
    }

    TEST(RdmaTransportContractTest, PushBusySlotCannotBeReallocated)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 1, 1, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;

        const std::optional<rdma::RemoteSlot> first = map.SelectFreeSlot("storage-node-1", 1, &error);
        const std::optional<rdma::RemoteSlot> second = map.SelectFreeSlot("storage-node-1", 1, &error);
        ASSERT_TRUE(first.has_value()) << error;
        ASSERT_TRUE(second.has_value()) << error;
        EXPECT_NE(first->slot_id, second->slot_id);

        EXPECT_FALSE(map.SelectFreeSlot("storage-node-1", 1, &error).has_value());
        EXPECT_NE(error.find("no free slot available"), std::string::npos);
        EXPECT_EQ(map.free_slot_count("storage-node-1"), 0u);
    }

    TEST(RdmaTransportContractTest, PushStaleConnectionGenerationIsRejected)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 7, 8, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;

        EXPECT_FALSE(map.ValidateGenerations("storage-node-1", 6, 8, &error));
        EXPECT_NE(error.find("connection generation"), std::string::npos);
        EXPECT_TRUE(map.ValidateGenerations("storage-node-1", 7, 8, &error));
    }

    TEST(RdmaTransportContractTest, PushStalePoolGenerationIsRejected)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 7, 8, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;

        EXPECT_FALSE(map.ValidateGenerations("storage-node-1", 7, 6, &error));
        EXPECT_NE(error.find("pool generation"), std::string::npos);
    }

    TEST(RdmaTransportContractTest, PushStaleSlotGenerationIsRejected)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 1, 4, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;
        const std::optional<rdma::RemoteSlot> selected = map.SelectFreeSlot("storage-node-1", 1, &error);
        ASSERT_TRUE(selected.has_value()) << error;

        EXPECT_FALSE(map.MarkReady("storage-node-1", selected->slot_id, 3, &error));
        EXPECT_NE(error.find("generation"), std::string::npos);
        EXPECT_TRUE(map.MarkReady("storage-node-1", selected->slot_id, 4, &error));
    }

    TEST(RdmaTransportContractTest, PushReconnectAndStoreRestartInvalidateOldDescriptors)
    {
        FakeSlotMemoryProvider first_provider;
        FakeSlotMemoryProvider second_provider;
        std::string error;

        std::unique_ptr<rdma::ClientSlotPool> first_pool =
            MakeSlotPool(first_provider, 2, 4096, 1, 1, "storage-node-1", &error);
        ASSERT_NE(first_pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*first_pool), &error)) << error;
        const std::optional<rdma::RemoteSlot> stale = map.SelectFreeSlot("storage-node-1", 1, &error);
        ASSERT_TRUE(stale.has_value()) << error;
        const std::uint64_t stale_generation = stale->generation;
        const std::uint32_t stale_slot_id = stale->slot_id;

        map.InvalidatePool("storage-node-1");
        EXPECT_FALSE(map.SelectFreeSlot("storage-node-1", 1, &error).has_value());

        std::unique_ptr<rdma::ClientSlotPool> refreshed_pool =
            MakeSlotPool(second_provider, 2, 4096, 2, 2, "storage-node-1", &error);
        ASSERT_NE(refreshed_pool, nullptr) << error;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*refreshed_pool), &error)) << error;

        const std::optional<rdma::RemoteSlot> refreshed = map.SelectFreeSlot("storage-node-1", 1, &error);
        ASSERT_TRUE(refreshed.has_value()) << error;

        EXPECT_FALSE(map.MarkReady("storage-node-1", stale_slot_id, stale_generation, &error));
        EXPECT_FALSE(map.MarkReady("storage-node-1", refreshed->slot_id, stale_generation, &error));
        EXPECT_TRUE(map.MarkReady("storage-node-1", refreshed->slot_id, refreshed->generation, &error));
    }

    TEST(RdmaTransportContractTest, PushSameSlotIdDifferentGenerationIsRejected)
    {
        FakeSlotMemoryProvider provider;
        std::string error;
        std::unique_ptr<rdma::ClientSlotPool> pool =
            MakeSlotPool(provider, 2, 4096, 1, 5, "storage-node-1", &error);
        ASSERT_NE(pool, nullptr) << error;

        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*pool), &error)) << error;
        const std::optional<rdma::RemoteSlot> selected = map.SelectFreeSlot("storage-node-1", 1, &error);
        ASSERT_TRUE(selected.has_value()) << error;

        EXPECT_FALSE(map.MarkReady("storage-node-1", selected->slot_id, 4, &error));
        EXPECT_NE(error.find("generation"), std::string::npos);
        EXPECT_TRUE(map.MarkReady("storage-node-1", selected->slot_id, 5, &error));
    }

    TEST(RdmaTransportContractTest, PushChunkRequiresWritingSlot)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());
        PushServiceFixture fixture(provider, store);
        const std::string payload = "push-requires-writing";
        const std::string chunk_id = MakeValidPullChunkId();

        std::string error;
        rdma::RemoteSlot free_slot;
        const std::vector<rdma::RemoteSlot> slots = fixture.pool->Snapshot();
        ASSERT_FALSE(slots.empty());
        free_slot = slots.front();
        EXPECT_EQ(free_slot.state, rdma::SlotState::kFree);

        std::unique_ptr<rdma::RdmaMemoryRegion> source =
            rdma::RdmaMemoryRegion::Allocate(payload.size(), &error);
        ASSERT_NE(source, nullptr) << error;
        std::memcpy(source->data(), payload.data(), payload.size());

        raft::rdma::PushReadyRequest ready =
            MakePushReadyRequest(chunk_id, payload, free_slot.slot_id, 3, 4, 4);

        PushWriteConnection connection;
        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        CountingClosure done;

        EXPECT_FALSE(connection.PushChunk(free_slot, *source, ready, &controller, &response, &done, &error));
        EXPECT_NE(error.find("WRITING"), std::string::npos);
        EXPECT_EQ(connection.write_submissions(), 0);
        EXPECT_EQ(done.runs.load(), 0);
    }

    TEST(RdmaTransportContractTest, PushReadyForWrongSlotIsRejected)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());
        PushServiceFixture fixture(provider, store);
        const std::string payload = "push-wrong-slot";
        const std::string chunk_id = MakeValidPullChunkId();

        raft::rdma::PushReadyRequest request = MakePushReadyRequest(chunk_id, payload, 99, 3, 4, 4);
        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        CountingClosure done;

        fixture.service->PushReady(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_NE(controller.ErrorText().find("slot"), std::string::npos);
        EXPECT_FALSE(response.durable());
        EXPECT_EQ(store->write_calls(), 0u);
    }

    TEST(RdmaTransportContractTest, PushStaleGenerationReadyIsRejected)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());
        PushServiceFixture fixture(provider, store);
        const std::string payload = "push-stale-generation";
        const std::string chunk_id = MakeValidPullChunkId();

        const auto reject = [&fixture, &store, &chunk_id, &payload](raft::rdma::PushReadyRequest request)
        {
            TestRpcController controller;
            raft::rdma::PushReadyResponse response;
            CountingClosure done;
            fixture.service->PushReady(&controller, &request, &response, &done);
            EXPECT_EQ(done.runs.load(), 1);
            EXPECT_TRUE(controller.Failed());
            EXPECT_FALSE(response.durable());
        };

        raft::rdma::PushReadyRequest stale_connection = MakePushReadyRequest(chunk_id, payload, 0, 2, 4, 4);
        reject(stale_connection);

        raft::rdma::PushReadyRequest stale_pool = MakePushReadyRequest(chunk_id, payload, 0, 3, 3, 4);
        reject(stale_pool);

        raft::rdma::PushReadyRequest stale_slot = MakePushReadyRequest(chunk_id, payload, 0, 3, 4, 3);
        reject(stale_slot);

        EXPECT_EQ(store->write_calls(), 0u);
    }

    TEST(RdmaTransportContractTest, PushDuplicateReadyIsRejected)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<GatedChunkStore>();
        const std::string payload = "push-duplicate-ready";
        const std::string chunk_id = MakeValidPullChunkId();
        store->set_response(MakeDurableWriteResponse(chunk_id));

        storedemo::BoundedStorageExecutor executor({1, 8});
        PushServiceFixture fixture(provider, store, &executor);
        WriteSlotBytes(*fixture.pool, 0, payload);

        raft::rdma::PushReadyRequest request = MakePushReadyRequest(chunk_id, payload, 0, 3, 4, 4);
        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        WaitingClosure done;

        fixture.service->PushReady(&controller, &request, &response, &done);
        ASSERT_TRUE(store->WaitForWriteStarted(kAsyncTimeout));
        EXPECT_EQ(store->write_calls(), 1u);

        TestRpcController duplicate_controller;
        raft::rdma::PushReadyResponse duplicate_response;
        CountingClosure duplicate_done;
        fixture.service->PushReady(&duplicate_controller, &request, &duplicate_response, &duplicate_done);

        EXPECT_EQ(duplicate_done.runs.load(), 1);
        EXPECT_TRUE(duplicate_controller.Failed());
        EXPECT_NE(duplicate_controller.ErrorText().find("busy"), std::string::npos);
        EXPECT_EQ(store->write_calls(), 1u);
        EXPECT_EQ(fixture.pool->Slot(0)->state, rdma::SlotState::kFlushing);

        store->ReleaseWrite();
        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));
        EXPECT_TRUE(response.durable());
        EXPECT_EQ(fixture.pool->Slot(0)->state, rdma::SlotState::kFree);
        EXPECT_TRUE(executor.Shutdown().stopped);
    }

    TEST(RdmaTransportContractTest, PushReadyExceedingSlotCapacityIsRejected)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());
        PushServiceFixture fixture(provider, store, nullptr, 2, 64);
        const std::string chunk_id = MakeValidPullChunkId();
        const std::string oversized(128, 'x');

        raft::rdma::PushReadyRequest request = MakePushReadyRequest(chunk_id, oversized, 0, 3, 4, 4);
        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        CountingClosure done;

        fixture.service->PushReady(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_NE(controller.ErrorText().find("capacity"), std::string::npos);
        EXPECT_FALSE(response.durable());
        EXPECT_EQ(store->write_calls(), 0u);

        std::string error;
        rdma::RemoteSlotMap map;
        ASSERT_TRUE(map.StorePool(MakeRemotePool(*fixture.pool), &error)) << error;
        const std::optional<rdma::RemoteSlot> slot = map.SelectFreeSlot("storage-node-1", 64, &error);
        ASSERT_TRUE(slot.has_value()) << error;

        std::unique_ptr<rdma::RdmaMemoryRegion> source =
            rdma::RdmaMemoryRegion::Allocate(oversized.size(), &error);
        ASSERT_NE(source, nullptr) << error;

        raft::rdma::PushReadyRequest oversized_ready =
            MakePushReadyRequest(chunk_id, oversized, slot->slot_id, 3, 4, 4);

        PushWriteConnection connection;
        TestRpcController client_controller;
        raft::rdma::PushReadyResponse client_response;
        CountingClosure client_done;

        EXPECT_FALSE(connection.PushChunk(*slot,
                                          *source,
                                          oversized_ready,
                                          &client_controller,
                                          &client_response,
                                          &client_done,
                                          &error));
        EXPECT_NE(error.find("capacity"), std::string::npos);
        EXPECT_EQ(connection.write_submissions(), 0);
        EXPECT_EQ(client_done.runs.load(), 0);
    }

    TEST(RdmaTransportContractTest, PushNoDurableAckBeforeStoreWriteCompletes)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<GatedChunkStore>();
        const std::string payload = "push-no-early-ack";
        const std::string chunk_id = MakeValidPullChunkId();
        store->set_response(MakeDurableWriteResponse(chunk_id));

        storedemo::BoundedStorageExecutor executor({1, 8});
        PushServiceFixture fixture(provider, store, &executor);
        WriteSlotBytes(*fixture.pool, 0, payload);

        raft::rdma::PushReadyRequest request = MakePushReadyRequest(chunk_id, payload, 0, 3, 4, 4);
        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        WaitingClosure done;

        fixture.service->PushReady(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs(), 0);
        EXPECT_FALSE(response.durable());
        ASSERT_TRUE(store->WaitForWriteStarted(kAsyncTimeout));
        EXPECT_EQ(done.runs(), 0);
        EXPECT_FALSE(response.durable());
        EXPECT_EQ(fixture.pool->Slot(0)->state, rdma::SlotState::kFlushing);

        store->ReleaseWrite();

        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));
        EXPECT_TRUE(response.durable());
        EXPECT_FALSE(controller.Failed());
        EXPECT_EQ(fixture.pool->Slot(0)->state, rdma::SlotState::kFree);
        EXPECT_TRUE(executor.Shutdown().stopped);
    }

    TEST(RdmaTransportContractTest, PushStoreFailureReturnsFailureNotDurableAck)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());
        PushServiceFixture fixture(provider, store);
        const std::string payload = "push-store-failure";
        const std::string chunk_id = MakeValidPullChunkId();

        storedemo::WriteChunkResponse failure;
        failure.status = storedemo::StorageNodeStatusCode::kIoError;
        failure.error_detail = "push disk full";
        failure.durable = false;
        store->set_response(failure);

        WriteSlotBytes(*fixture.pool, 0, payload);
        raft::rdma::PushReadyRequest request = MakePushReadyRequest(chunk_id, payload, 0, 3, 4, 4);
        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        CountingClosure done;

        fixture.service->PushReady(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_EQ(controller.ErrorText(), "push disk full");
        EXPECT_FALSE(response.ok());
        EXPECT_FALSE(response.durable());
        EXPECT_TRUE(response.slot_reusable());
        EXPECT_EQ(fixture.pool->Slot(0)->state, rdma::SlotState::kFree);
    }

    TEST(RdmaTransportContractTest, PushDurableAckOnlyAfterWriteChunkSuccess)
    {
        FakeSlotMemoryProvider provider;
        auto order = std::make_shared<std::vector<std::string>>();
        auto store = std::make_shared<RecordingChunkStore>(order);
        PushServiceFixture fixture(provider, store);
        const std::string payload = "push-durable-order";
        const std::string chunk_id = MakeValidPullChunkId();
        store->set_response(MakeDurableWriteResponse(chunk_id));

        WriteSlotBytes(*fixture.pool, 0, payload);
        raft::rdma::PushReadyRequest request = MakePushReadyRequest(chunk_id, payload, 0, 3, 4, 4);
        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        OrderingClosure done(order);

        fixture.service->PushReady(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs(), 1);
        EXPECT_FALSE(controller.Failed());
        EXPECT_TRUE(response.ok());
        EXPECT_TRUE(response.durable());
        EXPECT_TRUE(response.slot_reusable());
        ASSERT_EQ(order->size(), 2u);
        EXPECT_EQ((*order)[0], "store");
        EXPECT_EQ((*order)[1], "ack");
    }

    TEST(RdmaTransportContractTest, PushChecksumMismatchAndConflictDoNotPublish)
    {
        const auto expect_rejected = [](storedemo::StorageNodeStatusCode status, const std::string& detail)
        {
            FakeSlotMemoryProvider provider;
            auto store = std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());
            PushServiceFixture fixture(provider, store);
            const std::string payload = "push-reject";
            const std::string chunk_id = MakeValidPullChunkId();

            storedemo::WriteChunkResponse failure;
            failure.status = status;
            failure.error_detail = detail;
            failure.durable = false;
            store->set_response(failure);

            WriteSlotBytes(*fixture.pool, 0, payload);
            raft::rdma::PushReadyRequest request = MakePushReadyRequest(chunk_id, payload, 0, 3, 4, 4);
            TestRpcController controller;
            raft::rdma::PushReadyResponse response;
            CountingClosure done;

            fixture.service->PushReady(&controller, &request, &response, &done);

            EXPECT_EQ(done.runs.load(), 1);
            EXPECT_TRUE(controller.Failed());
            EXPECT_FALSE(response.ok());
            EXPECT_FALSE(response.durable());
            EXPECT_EQ(fixture.pool->Slot(0)->state, rdma::SlotState::kFree);
        };

        expect_rejected(storedemo::StorageNodeStatusCode::kChecksumMismatch, "chunk checksum mismatch");
        expect_rejected(storedemo::StorageNodeStatusCode::kConflict, "chunk identity conflict");
    }

    TEST(RdmaTransportContractTest, PushSlotReuseOnlyAfterDurableAck)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<GatedChunkStore>();
        const std::string first_payload = "push-first-chunk";
        const std::string second_payload = "push-second-chunk";
        const std::string chunk_id = MakeValidPullChunkId();
        store->set_response(MakeDurableWriteResponse(chunk_id));

        storedemo::BoundedStorageExecutor executor({1, 8});
        PushServiceFixture fixture(provider, store, &executor);
        WriteSlotBytes(*fixture.pool, 0, first_payload);

        raft::rdma::PushReadyRequest first_request =
            MakePushReadyRequest(chunk_id, first_payload, 0, 3, 4, 4);
        TestRpcController first_controller;
        raft::rdma::PushReadyResponse first_response;
        WaitingClosure first_done;

        fixture.service->PushReady(&first_controller, &first_request, &first_response, &first_done);
        ASSERT_TRUE(store->WaitForWriteStarted(kAsyncTimeout));

        std::string error;
        EXPECT_FALSE(fixture.pool->MarkReady(0, 4, &error));
        EXPECT_EQ(fixture.pool->Slot(0)->state, rdma::SlotState::kFlushing);

        store->ReleaseWrite();
        ASSERT_TRUE(first_done.WaitForRuns(1, kAsyncTimeout));
        EXPECT_TRUE(first_response.durable());
        EXPECT_TRUE(first_response.slot_reusable());
        EXPECT_EQ(fixture.pool->Slot(0)->state, rdma::SlotState::kFree);

        WriteSlotBytes(*fixture.pool, 0, second_payload);
        raft::rdma::PushReadyRequest second_request =
            MakePushReadyRequest(chunk_id, second_payload, 0, 3, 4, 4);
        TestRpcController second_controller;
        raft::rdma::PushReadyResponse second_response;
        WaitingClosure second_done;

        fixture.service->PushReady(&second_controller, &second_request, &second_response, &second_done);

        ASSERT_TRUE(second_done.WaitForRuns(1, kAsyncTimeout));
        EXPECT_TRUE(second_response.durable());
        EXPECT_EQ(fixture.pool->Slot(0)->state, rdma::SlotState::kFree);
        EXPECT_TRUE(executor.Shutdown().stopped);
    }

    TEST(RdmaTransportContractTest, PushSlotReuseRequiresSafeDmaAndStoreCompletion)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<GatedChunkStore>();
        const std::string payload = "push-safe-reuse";
        const std::string chunk_id = MakeValidPullChunkId();

        storedemo::WriteChunkResponse failure;
        failure.status = storedemo::StorageNodeStatusCode::kIoError;
        failure.error_detail = "transient io error";
        failure.durable = false;
        store->set_response(failure);

        storedemo::BoundedStorageExecutor executor({1, 8});
        PushServiceFixture fixture(provider, store, &executor);
        WriteSlotBytes(*fixture.pool, 0, payload);

        raft::rdma::PushReadyRequest request = MakePushReadyRequest(chunk_id, payload, 0, 3, 4, 4);
        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        WaitingClosure done;

        fixture.service->PushReady(&controller, &request, &response, &done);
        ASSERT_TRUE(store->WaitForWriteStarted(kAsyncTimeout));

        EXPECT_EQ(fixture.pool->Slot(0)->state, rdma::SlotState::kFlushing);
        EXPECT_EQ(done.runs(), 0);

        store->ReleaseWrite();
        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));

        EXPECT_TRUE(controller.Failed());
        EXPECT_FALSE(response.durable());
        EXPECT_TRUE(response.slot_reusable());
        EXPECT_EQ(fixture.pool->Slot(0)->state, rdma::SlotState::kFree);
        EXPECT_TRUE(executor.Shutdown().stopped);
    }

    TEST(RdmaTransportContractTest, PushSecondWriteDoesNotCorruptFirstChunk)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<SequenceChunkStore>();
        PushServiceFixture fixture(provider, store);
        const std::string first_payload = "first-chunk-bytes";
        const std::string second_payload = "second-chunk-bytes";
        const std::string chunk_id = MakeValidPullChunkId();
        store->set_response(MakeDurableWriteResponse(chunk_id));

        WriteSlotBytes(*fixture.pool, 0, first_payload);
        raft::rdma::PushReadyRequest first_request =
            MakePushReadyRequest(chunk_id, first_payload, 0, 3, 4, 4);
        TestRpcController first_controller;
        raft::rdma::PushReadyResponse first_response;
        CountingClosure first_done;

        fixture.service->PushReady(&first_controller, &first_request, &first_response, &first_done);
        EXPECT_EQ(first_done.runs.load(), 1);
        EXPECT_TRUE(first_response.durable());

        WriteSlotBytes(*fixture.pool, 0, second_payload);
        raft::rdma::PushReadyRequest second_request =
            MakePushReadyRequest(chunk_id, second_payload, 0, 3, 4, 4);
        TestRpcController second_controller;
        raft::rdma::PushReadyResponse second_response;
        CountingClosure second_done;

        fixture.service->PushReady(&second_controller, &second_request, &second_response, &second_done);
        EXPECT_EQ(second_done.runs.load(), 1);
        EXPECT_TRUE(second_response.durable());

        const std::vector<storedemo::WriteChunkRequest> requests = store->requests();
        ASSERT_EQ(requests.size(), 2u);
        EXPECT_EQ(requests[0].payload, first_payload);
        EXPECT_EQ(requests[1].payload, second_payload);
    }

    TEST(RdmaTransportContractTest, PushRejectsWhenNoFreeSlotBeforeWriteAwaitsT012T013)
    {
        GTEST_SKIP() << "requires T012/T013: temporary exhaustion of the client’s own pool must be rejected "
                        "before posting RDMA WRITE";
    }

    TEST(RdmaTransportContractTest, PushRejectsInsufficientSlotCapacityBeforeWriteAwaitsT012T013)
    {
        GTEST_SKIP() << "requires T012/T013: when no assigned slot has sufficient capacity, the write must be "
                        "rejected before posting RDMA WRITE";
    }

    TEST(RdmaTransportContractTest, PushOversizedChunkIsInvalidNotResourceExhaustionAwaitsT012T013)
    {
        GTEST_SKIP() << "requires T012/T013: a chunk above the system maximum must be invalid input, not "
                        "temporary resource exhaustion";
    }

    TEST(RdmaTransportContractTest, PushPreTransferResourceRejectionMapsToRejectedBeforeTransferAwaitsT013)
    {
        GTEST_SKIP() << "requires T013: a resource rejection before any remote data operation maps to "
                        "rejected_before_transfer and never to success";
    }

    TEST(RdmaTransportContractTest, PushPostWriteUnknownStateMapsToRemoteStateUncertainAwaitsT014)
    {
        GTEST_SKIP() << "requires T013/T014: a connection failure after posting RDMA WRITE maps to "
                        "remote_state_uncertain, not rejected_before_transfer";
    }

    TEST(RdmaTransportContractTest, PushAsyncContextOutlivesWriteReadyAndStorePhases)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<GatedChunkStore>();
        const std::string payload = "push-async-context";
        const std::string chunk_id = MakeValidPullChunkId();
        store->set_response(MakeDurableWriteResponse(chunk_id));

        storedemo::BoundedStorageExecutor executor({1, 8});
        PushServiceFixture fixture(provider, store, &executor);
        WriteSlotBytes(*fixture.pool, 0, payload);

        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        WaitingClosure done;

        InProcessServer server(fixture.service.get());
        InProcessConnection connection;
        connection.set_server(&server);
        server.set_client(&connection);
        raft::rdma::RdmaControlService::Stub stub(&connection);

        raft::rdma::PushReadyRequest request = MakePushReadyRequest(chunk_id, payload, 0, 3, 4, 4);

        stub.PushReady(&controller, &request, &response, &done);
        ASSERT_TRUE(store->WaitForWriteStarted(kAsyncTimeout));

        server.OnTransportFailure("connection lost during push");

        store->ReleaseWrite();

        EXPECT_EQ(store->write_calls(), 1u);
        EXPECT_EQ(server.responses(), 0);
        ASSERT_TRUE(WaitForServerPendingRequests(server, 0, kAsyncTimeout));
        EXPECT_EQ(done.runs(), 0);

        connection.Close();

        ASSERT_TRUE(done.WaitForRuns(1, kAsyncTimeout));
        EXPECT_TRUE(controller.Failed());
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
        EXPECT_TRUE(executor.Shutdown().stopped);
    }

    TEST(RdmaTransportContractTest, PushCloseDuringReadyDoesNotDoubleComplete)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<GatedChunkStore>();
        const std::string payload = "push-close-race";
        const std::string chunk_id = MakeValidPullChunkId();
        store->set_response(MakeDurableWriteResponse(chunk_id));

        storedemo::BoundedStorageExecutor executor({1, 8});
        PushServiceFixture fixture(provider, store, &executor);
        WriteSlotBytes(*fixture.pool, 0, payload);

        InProcessServer server(fixture.service.get());
        InProcessConnection connection;
        connection.set_server(&server);
        server.set_client(&connection);
        raft::rdma::RdmaControlService::Stub stub(&connection);

        raft::rdma::PushReadyRequest request = MakePushReadyRequest(chunk_id, payload, 0, 3, 4, 4);
        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        WaitingClosure done;

        stub.PushReady(&controller, &request, &response, &done);
        ASSERT_TRUE(store->WaitForWriteStarted(kAsyncTimeout));

        server.OnTransportFailure("push close race");

        std::atomic<bool> stop_returned{false};
        std::thread stopper([&server, &stop_returned]
                            {
                                server.Stop();
                                stop_returned.store(true);
                            });

        connection.Close();
        EXPECT_EQ(done.runs(), 1);
        EXPECT_TRUE(controller.Failed());

        store->ReleaseWrite();
        stopper.join();

        EXPECT_TRUE(stop_returned.load());
        EXPECT_EQ(done.runs(), 1);
        EXPECT_EQ(store->write_calls(), 1u);
        EXPECT_EQ(server.responses(), 0);
        EXPECT_EQ(server.pending_request_count(), 0u);
        EXPECT_EQ(connection.pending_rpc_count(), 0u);
        EXPECT_TRUE(executor.Shutdown().stopped);
    }

    TEST(RdmaTransportContractTest, PushDisconnectInvalidatesSlotsWithoutReuse)
    {
        FakeSlotMemoryProvider provider;
        auto store = std::make_shared<RecordingChunkStore>(std::make_shared<std::vector<std::string>>());
        PushServiceFixture fixture(provider, store);
        const std::string payload = "push-invalidated";
        const std::string chunk_id = MakeValidPullChunkId();

        fixture.pool->Invalidate();
        EXPECT_FALSE(fixture.pool->valid());

        WriteSlotBytes(*fixture.pool, 0, payload);
        raft::rdma::PushReadyRequest request = MakePushReadyRequest(chunk_id, payload, 0, 3, 4, 4);
        TestRpcController controller;
        raft::rdma::PushReadyResponse response;
        CountingClosure done;

        fixture.service->PushReady(&controller, &request, &response, &done);

        EXPECT_EQ(done.runs.load(), 1);
        EXPECT_TRUE(controller.Failed());
        EXPECT_NE(controller.ErrorText().find("invalidated"), std::string::npos);
        EXPECT_FALSE(response.durable());
        EXPECT_FALSE(response.slot_reusable());
        EXPECT_EQ(store->write_calls(), 0u);
        EXPECT_TRUE(fixture.pool->Snapshot().empty());
    }

#endif
}
