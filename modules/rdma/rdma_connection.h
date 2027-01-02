#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include <google/protobuf/service.h>

#include "rdma/rdma_slot_pool.h"

namespace raft
{
    namespace rdma
    {
        class PushReadyRequest;
        class PushReadyResponse;
    }
}

namespace rdma
{
    namespace detail
    {
        class ConnectionOwner;
    }

    struct PendingRpc
    {
        std::uint64_t request_id = 0;
        google::protobuf::RpcController* controller = nullptr;
        google::protobuf::Message* response = nullptr;
        google::protobuf::Closure* done = nullptr;
    };

    struct RdmaWriteRequest
    {
        std::uint64_t local_addr = 0;
        std::uint32_t local_lkey = 0;
        std::uint64_t remote_addr = 0;
        std::uint32_t remote_rkey = 0;
        std::size_t length = 0;
    };

    using RdmaWriteCompletion = std::function<void(bool ok, std::string error)>;

    class RdmaConnection : public google::protobuf::RpcChannel
    {
    public:
        RdmaConnection(std::string host, std::string service);
        ~RdmaConnection() override;

        void CallMethod(const google::protobuf::MethodDescriptor* method,
                        google::protobuf::RpcController* controller,
                        const google::protobuf::Message* request,
                        google::protobuf::Message* response,
                        google::protobuf::Closure* done) override;

        // Push：向服务端 Slot 提交异步 RDMA WRITE；WRITE 成功后经同一连接发送 READY。
        bool PushChunk(const RemoteSlot& slot,
                       RdmaMemoryRegion& source,
                       const raft::rdma::PushReadyRequest& ready_request,
                       google::protobuf::RpcController* controller,
                       raft::rdma::PushReadyResponse* response,
                       google::protobuf::Closure* done,
                       std::string* error);

        bool Connect(std::string* error = nullptr);
        bool connected() const;
        std::size_t qp_count() const;

        void Close();
        void OnTransportFailure(const std::string& reason);
        void OnRpcResponse(const void* data, std::size_t length);
        std::size_t pending_rpc_count() const;

    protected:
        virtual bool SubmitFramedRequest(std::string framed_request, std::string* error);

        // 在连接所属 RC QP 上提交异步 RDMA WRITE；完成由 CQ 线程回调（T005 实现）。
        virtual bool SubmitWrite(const RdmaWriteRequest& request,
                                 RdmaWriteCompletion completion,
                                 std::string* error);

        bool RegisterPendingRpc(PendingRpc pending);
        std::optional<PendingRpc> TakePendingRpc(std::uint64_t request_id);
        std::vector<PendingRpc> DrainPendingRpcs();

    private:
        std::optional<std::uint64_t> NextRequestId();

        static void FailPendingRpc(const PendingRpc& pending, const std::string& reason);

        std::string host_;
        std::string service_;
        std::atomic<std::uint64_t> next_request_id_{1};
        std::atomic<bool> request_id_exhausted_{false};
        std::atomic<bool> closed_{false};
        std::atomic<bool> connected_{false};
        mutable std::mutex pending_mutex_;
        std::unordered_map<std::uint64_t, PendingRpc> pending_rpcs_;

        std::mutex lifecycle_mutex_;
        std::shared_ptr<detail::ConnectionOwner> owner_;
        std::thread owner_thread_;
    };
}
