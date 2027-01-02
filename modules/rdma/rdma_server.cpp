#include "rdma/rdma_server.h"

#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>

#include "rdma/rdma_pipeline.h"
#include "rdma/rdma_rpc_controller.h"
#include "rdma/rdma_transport_backend.h"

namespace rdma
{
    namespace
    {
        constexpr std::size_t kRequestFrameHeaderSize = 14u;
        constexpr std::size_t kResponseFrameHeaderSize = 18u;
        constexpr std::uint32_t kRpcStatusOk = 0u;
        constexpr std::uint32_t kRpcStatusFailed = 1u;

        void AppendLittleEndian(std::string& out, std::uint64_t value, int byte_count)
        {
            for (int index = 0; index < byte_count; ++index)
            {
                out.push_back(static_cast<char>((value >> (8 * index)) & 0xFFu));
            }
        }

        std::uint64_t ReadLittleEndian(const unsigned char* data, int byte_count)
        {
            std::uint64_t value = 0;
            for (int index = 0; index < byte_count; ++index)
            {
                value |= static_cast<std::uint64_t>(data[index]) << (8 * index);
            }
            return value;
        }

        std::string EncodeResponseFrame(std::uint64_t request_id,
                                        std::uint32_t status,
                                        const std::string& payload)
        {
            std::string frame;
            frame.reserve(kResponseFrameHeaderSize + payload.size());
            AppendLittleEndian(frame, 0, 2);
            AppendLittleEndian(frame, request_id, 8);
            AppendLittleEndian(frame, static_cast<std::uint64_t>(payload.size()), 4);
            AppendLittleEndian(frame, static_cast<std::uint64_t>(status), 4);
            frame.append(payload);
            return frame;
        }
    }

    struct RdmaServer::ServerConnection
    {
        std::unique_ptr<detail::ConnectionOwner> owner;
        std::thread owner_thread;
    };

    struct RdmaServer::ServerRpcContext
    {
        std::uint64_t request_id = 0;
        std::unique_ptr<google::protobuf::Message> request;
        std::unique_ptr<google::protobuf::Message> response;
        RdmaRpcController controller;
        ServerConnection* connection = nullptr;
    };

    class RdmaServer::ServiceCompletionClosure final : public google::protobuf::Closure
    {
    public:
        ServiceCompletionClosure(RdmaServer* server, std::shared_ptr<ServerRpcContext> context)
            : server_(server),
              context_(std::move(context))
        {
        }

        void Run() override
        {
            server_->CompleteRequest(context_);
            delete this;
        }

    private:
        RdmaServer* server_;
        std::shared_ptr<ServerRpcContext> context_;
    };

    RdmaServer::RdmaServer(google::protobuf::Service* service)
        : service_(service)
    {
    }

    RdmaServer::~RdmaServer()
    {
        Stop();
    }

    bool RdmaServer::Start(std::string host, std::string service, std::string* error)
    {
        if (service_ == nullptr)
        {
            if (error != nullptr)
            {
                *error = "RdmaServer requires a non-null service";
            }
            return false;
        }

        if (stopped_.load(std::memory_order_acquire))
        {
            if (error != nullptr)
            {
                *error = "RdmaServer is already stopped";
            }
            return false;
        }

        std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
        if (listener_ != nullptr)
        {
            if (error != nullptr)
            {
                *error = "RdmaServer is already started";
            }
            return false;
        }

        std::string backend_error;
        std::unique_ptr<detail::TransportBackend> listener = detail::CreateTransportBackend(&backend_error);
        if (listener == nullptr)
        {
            if (error != nullptr)
            {
                *error = backend_error.empty() ? std::string("RDMA transport is unavailable") : backend_error;
            }
            return false;
        }

        if (!listener->Listen(host, service, &backend_error))
        {
            if (error != nullptr)
            {
                *error = backend_error.empty() ? std::string("RDMA server listen failed") : backend_error;
            }
            listener->Teardown();
            return false;
        }

        const std::string address = listener->BoundAddress();
        {
            std::lock_guard<std::mutex> lock(mutex_);
            bound_address_ = address;
        }
        listener_ = std::move(listener);
        accept_thread_ = std::thread([this]()
                                     { AcceptLoop(); });

        if (error != nullptr)
        {
            error->clear();
        }
        return true;
    }

    void RdmaServer::Stop()
    {
        std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);

        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopped_.store(true, std::memory_order_release);
        }

        if (listener_ != nullptr)
        {
            listener_->RequestStop();
        }
        if (accept_thread_.joinable() && accept_thread_.get_id() != std::this_thread::get_id())
        {
            accept_thread_.join();
        }

        std::vector<std::shared_ptr<ServerConnection>> connections;
        {
            std::lock_guard<std::mutex> lock(connections_mutex_);
            connections.swap(connections_);
        }
        for (const auto& connection : connections)
        {
            if (connection->owner != nullptr)
            {
                connection->owner->RequestStop();
            }
        }
        for (auto& connection : connections)
        {
            if (connection->owner_thread.joinable() &&
                connection->owner_thread.get_id() != std::this_thread::get_id())
            {
                connection->owner_thread.join();
            }
        }

        {
            std::unique_lock<std::mutex> lock(mutex_);
            idle_cv_.wait(lock, [this]
                          { return in_flight_ == 0; });
        }

        connections.clear();

        if (listener_ != nullptr)
        {
            listener_->Teardown();
            listener_.reset();
        }
    }

    std::string RdmaServer::bound_address() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return bound_address_;
    }

    void RdmaServer::OnTransportFailure(const std::string& reason)
    {
        (void)reason;

        transport_failed_.store(true, std::memory_order_release);
        std::lock_guard<std::mutex> lock(mutex_);
        stopped_.store(true, std::memory_order_release);
    }

    std::size_t RdmaServer::pending_request_count() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return in_flight_;
    }

    void RdmaServer::AcceptLoop()
    {
        while (!stopped_.load(std::memory_order_acquire))
        {
            if (listener_ == nullptr)
            {
                break;
            }

            std::string error;
            std::unique_ptr<detail::TransportBackend> backend = listener_->Accept(&error);
            if (backend == nullptr)
            {
                if (stopped_.load(std::memory_order_acquire))
                {
                    break;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
                continue;
            }

            auto connection = std::make_shared<ServerConnection>();
            connection->owner = std::make_unique<detail::ConnectionOwner>(std::move(backend));
            ServerConnection* raw_connection = connection.get();
            connection->owner->SetFrameHandler([this, raw_connection](const void* data, std::size_t length)
                                               { HandleRpcRequest(data, length, raw_connection); });

            {
                std::lock_guard<std::mutex> lock(connections_mutex_);
                if (stopped_.load(std::memory_order_acquire))
                {
                    connection->owner->RequestStop();
                    continue;
                }
                connections_.push_back(connection);
            }
            connection->owner_thread = std::thread([owner = connection->owner.get()]()
                                                   { owner->Run(); });
        }
    }

    void RdmaServer::OnRpcRequest(const void* data, std::size_t length)
    {
        HandleRpcRequest(data, length, nullptr);
    }

    void RdmaServer::HandleRpcRequest(const void* data, std::size_t length, ServerConnection* connection)
    {
        if (stopped_.load(std::memory_order_acquire) || service_ == nullptr)
        {
            return;
        }

        if (data == nullptr || length < kRequestFrameHeaderSize)
        {
            return;
        }

        const auto* bytes = static_cast<const unsigned char*>(data);
        const std::uint64_t method_index = ReadLittleEndian(bytes, 2);
        const std::uint64_t request_id = ReadLittleEndian(bytes + 2, 8);
        const std::uint64_t payload_length = ReadLittleEndian(bytes + 10, 4);

        if (payload_length != static_cast<std::uint64_t>(length - kRequestFrameHeaderSize) ||
            payload_length > static_cast<std::uint64_t>(std::numeric_limits<int>::max()))
        {
            SendFailureResponse(connection, request_id, "RdmaServer: malformed RPC request frame");
            return;
        }

        const google::protobuf::ServiceDescriptor* service_descriptor = service_->GetDescriptor();
        const google::protobuf::MethodDescriptor* method = nullptr;
        if (service_descriptor != nullptr &&
            method_index < static_cast<std::uint64_t>(service_descriptor->method_count()))
        {
            method = service_descriptor->method(static_cast<int>(method_index));
        }

        if (method == nullptr)
        {
            SendFailureResponse(connection,
                                request_id,
                                "RdmaServer: unknown RPC method index " + std::to_string(method_index));
            return;
        }

        auto context = std::make_shared<ServerRpcContext>();
        context->request_id = request_id;
        context->connection = connection;
        context->request.reset(service_->GetRequestPrototype(method).New());
        context->response.reset(service_->GetResponsePrototype(method).New());

        if (context->request == nullptr || context->response == nullptr)
        {
            SendFailureResponse(connection, request_id, "RdmaServer: failed to allocate request/response prototypes");
            return;
        }

        if (!context->request->ParseFromArray(bytes + kRequestFrameHeaderSize, static_cast<int>(payload_length)))
        {
            SendFailureResponse(connection, request_id, "RdmaServer: failed to parse RPC request");
            return;
        }

        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stopped_.load(std::memory_order_acquire))
            {
                return;
            }
            ++in_flight_;
        }

        auto* done = new ServiceCompletionClosure(this, context);
        service_->CallMethod(method, &context->controller, context->request.get(), context->response.get(), done);
    }

    bool RdmaServer::SubmitFramedResponse(std::string framed_response, std::string* error)
    {
        (void)framed_response;

        if (error != nullptr)
        {
            *error = "RdmaServer: no active connection for framed response";
        }
        return false;
    }

    bool RdmaServer::SubmitConnectionResponse(ServerConnection* connection,
                                              std::string framed_response,
                                              std::string* error)
    {
        if (connection == nullptr || connection->owner == nullptr)
        {
            if (error != nullptr)
            {
                *error = "RdmaServer: connection is not available";
            }
            return false;
        }

        detail::SubmitItem item;
        item.kind = detail::SubmitKind::kFrame;
        item.frame = std::move(framed_response);
        if (!connection->owner->PushSubmit(std::move(item)))
        {
            if (error != nullptr)
            {
                *error = "RdmaServer: connection submit failed or queue is full";
            }
            return false;
        }

        if (error != nullptr)
        {
            error->clear();
        }
        return true;
    }

    void RdmaServer::CompleteRequest(std::shared_ptr<ServerRpcContext> context)
    {
        if (!stopped_.load(std::memory_order_acquire) && !transport_failed_.load(std::memory_order_acquire))
        {
            std::string payload;
            std::uint32_t status = kRpcStatusOk;

            if (context->controller.Failed())
            {
                status = kRpcStatusFailed;
                payload = context->controller.ErrorText();
            }
            else if (!context->response->SerializeToString(&payload))
            {
                status = kRpcStatusFailed;
                payload = "RdmaServer: failed to serialize RPC response";
            }

            std::string frame = EncodeResponseFrame(context->request_id, status, payload);
            std::string error;
            if (context->connection != nullptr)
            {
                SubmitConnectionResponse(context->connection, std::move(frame), &error);
            }
            else
            {
                SubmitFramedResponse(std::move(frame), &error);
            }
        }

        FinishRequest();
    }

    void RdmaServer::FinishRequest()
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (in_flight_ > 0)
            {
                --in_flight_;
            }
        }
        idle_cv_.notify_all();
    }

    void RdmaServer::SendFailureResponse(ServerConnection* connection,
                                         std::uint64_t request_id,
                                         const std::string& reason)
    {
        if (stopped_.load(std::memory_order_acquire) || transport_failed_.load(std::memory_order_acquire))
        {
            return;
        }

        std::string frame = EncodeResponseFrame(request_id, kRpcStatusFailed, reason);
        std::string error;
        if (connection != nullptr)
        {
            SubmitConnectionResponse(connection, std::move(frame), &error);
        }
        else
        {
            SubmitFramedResponse(std::move(frame), &error);
        }
    }
}
