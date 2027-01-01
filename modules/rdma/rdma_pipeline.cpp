#include "rdma/rdma_pipeline.h"

#include <deque>
#include <mutex>
#include <utility>

namespace rdma
{
    namespace detail
    {
        namespace
        {
            constexpr std::int32_t kIdleWaitMs = 100;
        }

        struct ConnectionOwner::Impl
        {
            explicit Impl(std::unique_ptr<TransportBackend> backend_in)
                : backend(std::move(backend_in))
            {
            }

            std::unique_ptr<TransportBackend> backend;
            std::atomic<bool> stop{false};
            std::atomic<ConnectionState> state{ConnectionState::kDisconnected};

            std::mutex submit_mutex;
            std::deque<SubmitItem> submit_q;

            std::mutex ready_mutex;
            std::deque<ReadyItem> ready_q;

            std::mutex done_mutex;
            std::deque<DoneItem> done_q;

            std::mutex completion_mutex;
            std::deque<CompletionItem> completion_q;
        };

        ConnectionOwner::ConnectionOwner(std::unique_ptr<TransportBackend> backend)
            : impl_(std::make_unique<Impl>(std::move(backend)))
        {
        }

        ConnectionOwner::~ConnectionOwner()
        {
            RequestStop();
        }

        void ConnectionOwner::Run()
        {
            while (!impl_->stop.load(std::memory_order_acquire))
            {
                if (!RunOnce() && impl_->backend != nullptr)
                {
                    impl_->backend->WaitForWork(kIdleWaitMs);
                }
            }
            impl_->state.store(ConnectionState::kClosed, std::memory_order_release);
        }

        bool ConnectionOwner::RunOnce()
        {
            // 六阶段主循环与 drain_completion_queue 在后续阶段实现。
            return false;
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
