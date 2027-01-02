#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <google/protobuf/service.h>

namespace rdma
{
    namespace detail
    {
        class ConnectionOwner;
        class TransportBackend;
    }

    class RdmaServer
    {
    public:
        explicit RdmaServer(google::protobuf::Service* service);
        ~RdmaServer();

        bool Start(std::string host, std::string service, std::string* error = nullptr);
        void Stop();
        std::string bound_address() const;

        void OnRpcRequest(const void* data, std::size_t length);
        void OnTransportFailure(const std::string& reason);
        std::size_t pending_request_count() const;

    protected:
        virtual bool SubmitFramedResponse(std::string framed_response, std::string* error);

    private:
        struct ServerRpcContext;
        struct ServerConnection;
        class ServiceCompletionClosure;

        void AcceptLoop();
        void HandleRpcRequest(const void* data, std::size_t length, ServerConnection* connection);
        void CompleteRequest(std::shared_ptr<ServerRpcContext> context);
        void FinishRequest();
        void SendFailureResponse(ServerConnection* connection, std::uint64_t request_id, const std::string& reason);
        bool SubmitConnectionResponse(ServerConnection* connection, std::string framed_response, std::string* error);

        google::protobuf::Service* service_ = nullptr;
        mutable std::mutex mutex_;
        std::condition_variable idle_cv_;
        std::atomic<bool> stopped_{false};
        std::atomic<bool> transport_failed_{false};
        std::size_t in_flight_ = 0;
        std::string bound_address_;

        std::mutex lifecycle_mutex_;
        std::mutex connections_mutex_;
        std::vector<std::shared_ptr<ServerConnection>> connections_;
        std::unique_ptr<detail::TransportBackend> listener_;
        std::thread accept_thread_;
    };
}
