#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace rdma
{
    namespace detail
    {
        enum class WrOp : std::uint8_t
        {
            kSend,
            kRecv,
            kRead,
            kWrite,
        };

        enum class CompletionStatus : std::uint8_t
        {
            kSuccess,
            kRequestError,
            kConnectionError,
        };

        // 仅 status 为 kSuccess 时 opcode 有效；失败 CQE 不读取 opcode。
        struct Completion
        {
            std::uintptr_t wr_id = 0;
            CompletionStatus status = CompletionStatus::kSuccess;
            WrOp opcode = WrOp::kSend;
            std::uint32_t byte_len = 0;
        };

        enum class PostStatus : std::uint8_t
        {
            kOk,
            kNoResources,
            kTooLarge,
            kFatal,
        };

        // 批量 post 结果：posted 为 provider 实际接受的前缀数量（bad_wr 语义）。
        struct PostResult
        {
            PostStatus status = PostStatus::kOk;
            std::uint32_t posted = 0;
            std::string error;

            bool ok() const { return status == PostStatus::kOk; }
        };

        enum class RegionAccess : std::uint8_t
        {
            kLocal,
            kLocalWrite,
            kRemoteRead,
            kRemoteWrite,
        };

        struct MemoryRegionHandle
        {
            void* native = nullptr;
            std::uint32_t lkey = 0;
            std::uint32_t rkey = 0;
        };

        struct LocalWorkRequest
        {
            std::uintptr_t wr_id = 0;
            void* addr = nullptr;
            std::uint32_t lkey = 0;
            std::size_t length = 0;
        };

        struct RdmaWorkRequest
        {
            std::uintptr_t wr_id = 0;
            void* local_addr = nullptr;
            std::uint32_t lkey = 0;
            std::uint64_t remote_addr = 0;
            std::uint32_t remote_rkey = 0;
            std::size_t length = 0;
        };

        // 单连接平台后端：每实例一个 RC QP / 独立 CQ / comp channel。
        class TransportBackend
        {
        public:
            virtual ~TransportBackend() = default;

            virtual bool Connect(const std::string& host, const std::string& port, std::string* error) = 0;
            virtual bool Listen(const std::string& host, const std::string& port, std::string* error) = 0;
            virtual std::unique_ptr<TransportBackend> Accept(std::string* error) = 0;
            virtual std::string BoundAddress() const = 0;

            virtual PostResult PostSend(const std::vector<LocalWorkRequest>& requests) = 0;
            virtual PostResult PostRecv(const std::vector<LocalWorkRequest>& requests) = 0;
            virtual PostResult PostRead(const std::vector<RdmaWorkRequest>& requests) = 0;
            virtual PostResult PostWrite(const std::vector<RdmaWorkRequest>& requests) = 0;

            virtual std::size_t PollCq(std::size_t max, std::vector<Completion>* out) = 0;
            virtual bool NotifyCq(std::string* error) = 0;
            virtual bool WaitForWork(std::int32_t timeout_ms) = 0;
            virtual void Notify() = 0;

            // 请求停止阻塞中的 Accept/WaitForWork（不销毁资源；清理由 Teardown 完成）。
            virtual void RequestStop() = 0;
            virtual bool Failed() const = 0;
            virtual std::string FailureReason() const = 0;

            virtual bool RegisterRegion(void* addr,
                                        std::size_t length,
                                        RegionAccess access,
                                        MemoryRegionHandle* out,
                                        std::string* error) = 0;
            virtual bool DeregisterRegion(MemoryRegionHandle* region, std::string* error) = 0;

            virtual void Teardown() = 0;
        };

        // CQUPT_RDMA=ON 返回 Linux 后端；OFF 返回 nullptr 并写入明确 unavailable 错误。
        std::unique_ptr<TransportBackend> CreateTransportBackend(std::string* error);
    }
}
