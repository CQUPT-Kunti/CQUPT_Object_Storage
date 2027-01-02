#include "rdma/rdma_pipeline.h"

#include <cstdlib>
#include <cstring>
#include <deque>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <vector>

namespace rdma
{
    namespace detail
    {
        struct WrContext
        {
            WrOp type = WrOp::kSend;
            std::uint64_t request_id = 0;
            std::uint32_t slot_id = 0;
            void* buffer = nullptr;
            MemoryRegionHandle region;
            std::function<void(bool, std::string)> on_write_done;
        };

        namespace
        {
            constexpr std::int32_t kIdleWaitMs = 100;
        }

        struct ConnectionOwner::Impl
        {
            struct RecvBuffer
            {
                void* data = nullptr;
                MemoryRegionHandle region;
            };

            explicit Impl(std::unique_ptr<TransportBackend> backend_in)
                : backend(std::move(backend_in))
            {
            }

            std::unique_ptr<TransportBackend> backend;
            std::atomic<bool> stop{false};
            std::atomic<ConnectionState> state{ConnectionState::kDisconnected};

            std::mutex callback_mutex;
            FrameHandler frame_handler;
            TransportFailureHandler failure_handler;

            std::mutex submit_mutex;
            std::deque<SubmitItem> submit_q;

            std::mutex ready_mutex;
            std::deque<ReadyItem> ready_q;

            std::mutex done_mutex;
            std::deque<DoneItem> done_q;

            std::mutex completion_mutex;
            std::deque<CompletionItem> completion_q;

            // owner 独占状态
            std::vector<RecvBuffer> recv_buffers;
            std::vector<std::size_t> free_recv_indices;
            std::size_t recv_posted = 0;
            std::unordered_map<std::uintptr_t, WrContext*> outstanding;
            bool failure_notified = false;
            bool prepared = false;
            bool shutdown_done = false;

            void Fail(const std::string& reason)
            {
                if (failure_notified)
                {
                    return;
                }
                failure_notified = true;
                stop.store(true, std::memory_order_release);

                TransportFailureHandler handler;
                {
                    std::lock_guard<std::mutex> lock(callback_mutex);
                    handler = failure_handler;
                }
                if (handler)
                {
                    handler(reason);
                }
            }

            bool PrepareReceives()
            {
                if (prepared)
                {
                    return true;
                }
                prepared = true;
                if (backend == nullptr)
                {
                    return false;
                }

                recv_buffers.resize(kRecvPrePosted);
                for (std::size_t index = 0; index < kRecvPrePosted; ++index)
                {
                    void* memory = std::malloc(kRecvBufferBytes);
                    if (memory == nullptr)
                    {
                        Fail("RDMA receive buffer allocation failed");
                        return false;
                    }
                    recv_buffers[index].data = memory;
                    std::string error;
                    if (!backend->RegisterRegion(memory,
                                                 kRecvBufferBytes,
                                                 RegionAccess::kLocalWrite,
                                                 &recv_buffers[index].region,
                                                 &error))
                    {
                        std::free(memory);
                        recv_buffers[index].data = nullptr;
                        Fail("RDMA receive buffer registration failed: " + error);
                        return false;
                    }
                }

                free_recv_indices.clear();
                for (std::size_t index = 0; index < kRecvPrePosted; ++index)
                {
                    free_recv_indices.push_back(kRecvPrePosted - 1 - index);
                }
                return true;
            }

            void ReplenishRecvBuffers()
            {
                if (!prepared || backend == nullptr)
                {
                    return;
                }

                while (recv_posted < kRecvPrePosted && !free_recv_indices.empty() &&
                       !stop.load(std::memory_order_acquire) && !backend->Failed())
                {
                    const std::size_t index = free_recv_indices.back();
                    auto* context = new WrContext();
                    context->type = WrOp::kRecv;
                    context->slot_id = static_cast<std::uint32_t>(index);

                    LocalWorkRequest request;
                    request.wr_id = reinterpret_cast<std::uintptr_t>(context);
                    request.addr = recv_buffers[index].data;
                    request.lkey = recv_buffers[index].region.lkey;
                    request.length = kRecvBufferBytes;

                    outstanding[request.wr_id] = context;
                    const PostResult result = backend->PostRecv(std::vector<LocalWorkRequest>{request});
                    if (result.ok())
                    {
                        free_recv_indices.pop_back();
                        ++recv_posted;
                        continue;
                    }

                    outstanding.erase(request.wr_id);
                    delete context;
                    if (result.status == PostStatus::kNoResources)
                    {
                        break;
                    }
                    Fail("RDMA post RECV failed: " + result.error);
                    break;
                }
            }

            enum class SubmitOutcome
            {
                kDone,
                kRetry,
            };

            SubmitOutcome PostSubmitItem(SubmitItem& item)
            {
                if (backend == nullptr)
                {
                    return SubmitOutcome::kDone;
                }

                if (item.kind == SubmitKind::kWrite)
                {
                    auto* context = new WrContext();
                    context->type = WrOp::kWrite;
                    context->request_id = item.request_id;
                    context->on_write_done = std::move(item.on_write_done);

                    RdmaWorkRequest request = item.write;
                    request.wr_id = reinterpret_cast<std::uintptr_t>(context);
                    outstanding[request.wr_id] = context;

                    const PostResult result = backend->PostWrite(std::vector<RdmaWorkRequest>{request});
                    if (result.ok())
                    {
                        return SubmitOutcome::kDone;
                    }

                    outstanding.erase(request.wr_id);
                    item.on_write_done = std::move(context->on_write_done);
                    delete context;

                    if (result.status == PostStatus::kNoResources)
                    {
                        return SubmitOutcome::kRetry;
                    }

                    if (item.on_write_done)
                    {
                        item.on_write_done(false, "RDMA post WRITE failed: " + result.error);
                    }
                    return SubmitOutcome::kDone;
                }

                if (item.frame.empty())
                {
                    return SubmitOutcome::kDone;
                }

                void* buffer = std::malloc(item.frame.size());
                if (buffer == nullptr)
                {
                    Fail("RDMA send buffer allocation failed");
                    return SubmitOutcome::kDone;
                }
                std::memcpy(buffer, item.frame.data(), item.frame.size());

                auto* context = new WrContext();
                context->type = WrOp::kSend;
                context->request_id = item.request_id;
                context->buffer = buffer;

                std::string error;
                if (!backend->RegisterRegion(buffer,
                                             item.frame.size(),
                                             RegionAccess::kLocal,
                                             &context->region,
                                             &error))
                {
                    std::free(buffer);
                    delete context;
                    Fail("RDMA send buffer registration failed: " + error);
                    return SubmitOutcome::kDone;
                }

                LocalWorkRequest request;
                request.wr_id = reinterpret_cast<std::uintptr_t>(context);
                request.addr = buffer;
                request.lkey = context->region.lkey;
                request.length = item.frame.size();
                outstanding[request.wr_id] = context;

                const PostResult result = backend->PostSend(std::vector<LocalWorkRequest>{request});
                if (result.ok())
                {
                    return SubmitOutcome::kDone;
                }

                outstanding.erase(request.wr_id);
                backend->DeregisterRegion(&context->region, nullptr);
                std::free(buffer);
                delete context;

                if (result.status == PostStatus::kNoResources)
                {
                    return SubmitOutcome::kRetry;
                }

                Fail("RDMA post SEND failed: " + result.error);
                return SubmitOutcome::kDone;
            }

            bool DrainSubmitQueue()
            {
                bool worked = false;
                for (std::size_t budget = 0; budget < kSubmitBudget; ++budget)
                {
                    if (stop.load(std::memory_order_acquire) || backend == nullptr || backend->Failed())
                    {
                        break;
                    }

                    SubmitItem item;
                    {
                        std::lock_guard<std::mutex> lock(submit_mutex);
                        if (submit_q.empty())
                        {
                            break;
                        }
                        item = std::move(submit_q.front());
                        submit_q.pop_front();
                    }
                    worked = true;

                    if (PostSubmitItem(item) == SubmitOutcome::kRetry)
                    {
                        std::lock_guard<std::mutex> lock(submit_mutex);
                        submit_q.push_front(std::move(item));
                        break;
                    }
                }
                return worked;
            }

            void HandleCompletion(const Completion& completion)
            {
                const auto entry = outstanding.find(completion.wr_id);
                if (entry == outstanding.end())
                {
                    return;
                }
                WrContext* context = entry->second;
                outstanding.erase(entry);

                const bool ok = (completion.status == CompletionStatus::kSuccess);
                switch (context->type)
                {
                case WrOp::kRecv:
                {
                    const std::size_t index = context->slot_id;
                    delete context;
                    if (recv_posted > 0)
                    {
                        --recv_posted;
                    }

                    if (ok && index < recv_buffers.size() &&
                        completion.byte_len > 0 && completion.byte_len <= kRecvBufferBytes)
                    {
                        FrameHandler handler;
                        {
                            std::lock_guard<std::mutex> lock(callback_mutex);
                            handler = frame_handler;
                        }
                        if (handler)
                        {
                            handler(recv_buffers[index].data, completion.byte_len);
                        }
                    }
                    free_recv_indices.push_back(index);
                    break;
                }
                case WrOp::kSend:
                {
                    void* buffer = context->buffer;
                    MemoryRegionHandle region = context->region;
                    delete context;
                    if (backend != nullptr)
                    {
                        backend->DeregisterRegion(&region, nullptr);
                    }
                    std::free(buffer);
                    if (!ok && completion.status == CompletionStatus::kRequestError)
                    {
                        Fail("RDMA SEND completion failed");
                    }
                    break;
                }
                case WrOp::kWrite:
                {
                    auto callback = std::move(context->on_write_done);
                    delete context;
                    if (callback)
                    {
                        callback(ok, ok ? std::string() : std::string("RDMA WRITE completion failed"));
                    }
                    break;
                }
                case WrOp::kRead:
                {
                    delete context;
                    if (!ok && completion.status == CompletionStatus::kRequestError)
                    {
                        Fail("RDMA READ completion failed");
                    }
                    break;
                }
                }
            }

            void Shutdown()
            {
                if (shutdown_done)
                {
                    return;
                }
                shutdown_done = true;
                stop.store(true, std::memory_order_release);

                if (backend != nullptr)
                {
                    backend->Teardown();
                }

                for (const auto& entry : outstanding)
                {
                    WrContext* context = entry.second;
                    if (context == nullptr)
                    {
                        continue;
                    }
                    if (context->type == WrOp::kSend && context->buffer != nullptr)
                    {
                        std::free(context->buffer);
                    }
                    delete context;
                }
                outstanding.clear();

                for (auto& buffer : recv_buffers)
                {
                    if (buffer.data != nullptr)
                    {
                        std::free(buffer.data);
                    }
                }
                recv_buffers.clear();
                free_recv_indices.clear();
                recv_posted = 0;

                {
                    std::lock_guard<std::mutex> lock(submit_mutex);
                    submit_q.clear();
                }
                {
                    std::lock_guard<std::mutex> lock(ready_mutex);
                    ready_q.clear();
                }
                {
                    std::lock_guard<std::mutex> lock(done_mutex);
                    done_q.clear();
                }
                {
                    std::lock_guard<std::mutex> lock(completion_mutex);
                    completion_q.clear();
                }
            }
        };

        ConnectionOwner::ConnectionOwner(std::unique_ptr<TransportBackend> backend)
            : impl_(std::make_unique<Impl>(std::move(backend)))
        {
        }

        ConnectionOwner::~ConnectionOwner()
        {
            RequestStop();
            if (impl_ != nullptr)
            {
                impl_->Shutdown();
            }
        }

        void ConnectionOwner::Run()
        {
            Impl& state = *impl_;
            state.state.store(ConnectionState::kReady, std::memory_order_release);

            if (state.backend != nullptr)
            {
                std::string error;
                state.backend->NotifyCq(&error);
            }

            while (!state.stop.load(std::memory_order_acquire))
            {
                const bool worked = RunOnce();
                if (state.stop.load(std::memory_order_acquire))
                {
                    break;
                }
                if (!worked && state.backend != nullptr)
                {
                    state.backend->WaitForWork(kIdleWaitMs);
                }
            }

            state.Shutdown();
            state.state.store(ConnectionState::kClosed, std::memory_order_release);
        }

        bool ConnectionOwner::RunOnce()
        {
            Impl& state = *impl_;
            if (state.shutdown_done || state.backend == nullptr)
            {
                return false;
            }

            if (!state.prepared)
            {
                if (!state.PrepareReceives())
                {
                    return false;
                }
            }

            bool worked = false;

            std::vector<Completion> completions;
            const std::size_t polled = state.backend->PollCq(kCqPollBudget, &completions);
            if (polled > 0)
            {
                worked = true;
                for (const Completion& completion : completions)
                {
                    state.HandleCompletion(completion);
                }
            }

            if (!state.stop.load(std::memory_order_acquire) && !state.backend->Failed())
            {
                if (state.DrainSubmitQueue())
                {
                    worked = true;
                }
                state.ReplenishRecvBuffers();
            }

            if (state.backend->Failed())
            {
                state.Fail(state.backend->FailureReason());
                worked = true;
            }
            return worked;
        }

        void ConnectionOwner::RequestStop()
        {
            impl_->stop.store(true, std::memory_order_release);

            ConnectionState expected = impl_->state.load(std::memory_order_acquire);
            while (expected != ConnectionState::kClosed &&
                   !impl_->state.compare_exchange_weak(expected,
                                                       ConnectionState::kClosing,
                                                       std::memory_order_acq_rel))
            {
            }

            if (impl_->backend != nullptr)
            {
                impl_->backend->Notify();
            }
        }

        bool ConnectionOwner::stopped() const
        {
            return impl_->stop.load(std::memory_order_acquire);
        }

        ConnectionState ConnectionOwner::state() const
        {
            return impl_->state.load(std::memory_order_acquire);
        }

        void ConnectionOwner::SetFrameHandler(FrameHandler handler)
        {
            std::lock_guard<std::mutex> lock(impl_->callback_mutex);
            impl_->frame_handler = std::move(handler);
        }

        void ConnectionOwner::SetTransportFailureHandler(TransportFailureHandler handler)
        {
            std::lock_guard<std::mutex> lock(impl_->callback_mutex);
            impl_->failure_handler = std::move(handler);
        }

        bool ConnectionOwner::PushSubmit(SubmitItem item)
        {
            if (impl_->stop.load(std::memory_order_acquire))
            {
                return false;
            }

            bool pushed = false;
            {
                std::lock_guard<std::mutex> lock(impl_->submit_mutex);
                if (impl_->submit_q.size() < kSubmitQueueDepth)
                {
                    impl_->submit_q.push_back(std::move(item));
                    pushed = true;
                }
            }

            if (pushed && impl_->backend != nullptr)
            {
                impl_->backend->Notify();
            }
            return pushed;
        }

        bool ConnectionOwner::PushDone(DoneItem item)
        {
            if (impl_->stop.load(std::memory_order_acquire))
            {
                return false;
            }

            bool pushed = false;
            {
                std::lock_guard<std::mutex> lock(impl_->done_mutex);
                if (impl_->done_q.size() < kDoneQueueDepth)
                {
                    impl_->done_q.push_back(std::move(item));
                    pushed = true;
                }
            }

            if (pushed && impl_->backend != nullptr)
            {
                impl_->backend->Notify();
            }
            return pushed;
        }

        bool ConnectionOwner::PopReady(ReadyItem* out)
        {
            if (out == nullptr)
            {
                return false;
            }

            std::lock_guard<std::mutex> lock(impl_->ready_mutex);
            if (impl_->ready_q.empty())
            {
                return false;
            }
            *out = std::move(impl_->ready_q.front());
            impl_->ready_q.pop_front();
            return true;
        }

        bool ConnectionOwner::PopCompletion(CompletionItem* out)
        {
            if (out == nullptr)
            {
                return false;
            }

            std::lock_guard<std::mutex> lock(impl_->completion_mutex);
            if (impl_->completion_q.empty())
            {
                return false;
            }
            *out = std::move(impl_->completion_q.front());
            impl_->completion_q.pop_front();
            return true;
        }
    }
}
