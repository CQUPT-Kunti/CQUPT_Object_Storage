#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "rdma/rdma_transport_backend.h"

namespace rdma
{
    namespace detail
    {
        // 有界队列默认容量（常量，不做运行时调优）。
        inline constexpr std::size_t kSubmitQueueDepth = 256;
        inline constexpr std::size_t kReadyQueueDepth = 64;
        inline constexpr std::size_t kDoneQueueDepth = 64;
        inline constexpr std::size_t kCompletionQueueDepth = 256;

        inline constexpr std::size_t kRecvPrePosted = 8;
        inline constexpr std::size_t kRecvBufferBytes = 64u * 1024u;
        inline constexpr std::size_t kCqPollBudget = 32;
        inline constexpr std::size_t kSubmitBudget = 16;

        enum class ConnectionState : std::uint8_t
        {
            kDisconnected,
            kConnecting,
            kReady,
            kClosing,
            kClosed,
        };

        enum class RequestState : std::uint8_t
        {
            kSubmitted,
            kWaitSend,
            kWaitResponse,
            kCompleted,
            kWaitResource,
            kWaitRead,
            kReady,
            kProcessing,
            kResponseReady,
            kWaitWrite,
            kFinished,
            kFailed,
            kDraining,
        };

        struct CreditState
        {
            std::uint32_t sq_available = 0;
            std::uint32_t rq_available = 0;
            std::uint32_t read_outstanding = 0;
            std::uint32_t max_recv_wr = 0;
            std::uint32_t max_rd_atomic = 0;
        };

        struct RequestContext;
        struct WrContext;

        enum class SubmitKind : std::uint8_t
        {
            kFrame,
            kWrite,
        };

        struct SubmitItem
        {
            SubmitKind kind = SubmitKind::kFrame;
            std::uint64_t request_id = 0;
            std::string frame;
            RdmaWorkRequest write;
            std::function<void(bool ok, std::string error)> on_write_done;
        };

        struct RpcOutcome
        {
            bool ok = false;
            std::string error;
            std::string response_frame;
        };

        struct ReadyItem
        {
            std::shared_ptr<RequestContext> request;
        };

        struct DoneItem
        {
            std::shared_ptr<RequestContext> request;
            RpcOutcome outcome;
        };

        struct CompletionItem
        {
            std::uint64_t request_id = 0;
            RpcOutcome outcome;
        };

        // 单连接 owner：独占一条连接的全部流水线状态与平台后端。
        class ConnectionOwner
        {
        public:
            explicit ConnectionOwner(std::unique_ptr<TransportBackend> backend);
            ~ConnectionOwner();

            ConnectionOwner(const ConnectionOwner&) = delete;
            ConnectionOwner& operator=(const ConnectionOwner&) = delete;

            // 主循环：Run 循环执行直到 RequestStop；RunOnce 执行一轮阶段，返回是否推进。
            void Run();
            bool RunOnce();

            void RequestStop();
            bool stopped() const;
            ConnectionState state() const;

            // 平台事件回调：收到完整控制帧、或连接失败（均在 owner 线程调用，回调内不得阻塞）。
            using FrameHandler = std::function<void(const void* data, std::size_t length)>;
            using TransportFailureHandler = std::function<void(const std::string& reason)>;
            void SetFrameHandler(FrameHandler handler);
            void SetTransportFailureHandler(TransportFailureHandler handler);

            // 队列入口（跨线程安全；满或已停止返回 false，不阻塞）。
            bool PushSubmit(SubmitItem item);
            bool PushDone(DoneItem item);

            // 队列出口（供业务/回调执行器或测试消费）。
            bool PopReady(ReadyItem* out);
            bool PopCompletion(CompletionItem* out);

        private:
            struct Impl;
            std::unique_ptr<Impl> impl_;
        };
    }
}
