#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "rdma/rdma_pipeline.h"
#include "rdma/rdma_transport_backend.h"

namespace
{
    using rdma::detail::Completion;
    using rdma::detail::ConnectionOwner;
    using rdma::detail::ConnectionState;
    using rdma::detail::kSubmitQueueDepth;
    using rdma::detail::LocalWorkRequest;
    using rdma::detail::MemoryRegionHandle;
    using rdma::detail::PostResult;
    using rdma::detail::PostStatus;
    using rdma::detail::RdmaWorkRequest;
    using rdma::detail::RegionAccess;
    using rdma::detail::SubmitItem;
    using rdma::detail::SubmitKind;
    using rdma::detail::TransportBackend;

    class FakeTransportBackend : public TransportBackend
    {
    public:
        bool Connect(const std::string& host, const std::string& port, std::string* error) override
        {
            if (error != nullptr)
            {
                error->clear();
            }
            bound_address_ = host + ":" + port;
            return true;
        }

        bool Listen(const std::string& host, const std::string& port, std::string* error) override
        {
            if (error != nullptr)
            {
                error->clear();
            }
            bound_address_ = host + ":" + port;
            return true;
        }

        std::unique_ptr<TransportBackend> Accept(std::string* error) override
        {
            if (error != nullptr)
            {
                *error = "FakeTransportBackend: Accept is not configured";
            }
            return nullptr;
        }

        std::string BoundAddress() const override
        {
            return bound_address_;
        }

        PostResult PostSend(const std::vector<LocalWorkRequest>& requests) override
        {
            posted_sends_ += requests.size();
            return MakePostResult(requests.size());
        }

        PostResult PostRecv(const std::vector<LocalWorkRequest>& requests) override
        {
            posted_recvs_ += requests.size();
            return MakePostResult(requests.size());
        }

        PostResult PostRead(const std::vector<RdmaWorkRequest>& requests) override
        {
            posted_reads_ += requests.size();
            return MakePostResult(requests.size());
        }

        PostResult PostWrite(const std::vector<RdmaWorkRequest>& requests) override
        {
            posted_writes_ += requests.size();
            return MakePostResult(requests.size());
        }

        std::size_t PollCq(std::size_t max, std::vector<Completion>* out) override
        {
            if (out == nullptr || max == 0 || completions_.empty())
            {
                return 0;
            }

            const std::size_t count = std::min(max, completions_.size());
            out->insert(out->end(),
                        completions_.begin(),
                        completions_.begin() + static_cast<std::ptrdiff_t>(count));
            completions_.erase(completions_.begin(),
                               completions_.begin() + static_cast<std::ptrdiff_t>(count));
            return count;
        }

        bool NotifyCq(std::string* error) override
        {
            if (error != nullptr)
            {
                error->clear();
            }
            cq_armed_ = true;
            return true;
        }

        bool WaitForWork(std::int32_t) override
        {
            return false;
        }

        void Notify() override
        {
            notified_ = true;
        }

        bool RegisterRegion(void*,
                            std::size_t,
                            RegionAccess,
                            MemoryRegionHandle* out,
                            std::string* error) override
        {
            if (out == nullptr)
            {
                if (error != nullptr)
                {
                    *error = "FakeTransportBackend: RegisterRegion requires output handle";
                }
                return false;
            }
            out->native = this;
            out->lkey = 1;
            out->rkey = 1;
            return true;
        }

        bool DeregisterRegion(MemoryRegionHandle* region, std::string* error) override
        {
            if (error != nullptr)
            {
                error->clear();
            }
            if (region != nullptr)
            {
                *region = MemoryRegionHandle{};
            }
            return true;
        }

        void Teardown() override
        {
            torn_down_ = true;
        }

        std::size_t posted_sends() const
        {
            return posted_sends_;
        }

        bool notified() const
        {
            return notified_;
        }

    private:
        static PostResult MakePostResult(std::size_t count)
        {
            PostResult result;
            result.status = PostStatus::kOk;
            result.posted = static_cast<std::uint32_t>(count);
            return result;
        }

        std::string bound_address_;
        std::size_t posted_sends_ = 0;
        std::size_t posted_recvs_ = 0;
        std::size_t posted_reads_ = 0;
        std::size_t posted_writes_ = 0;
        std::vector<Completion> completions_;
        bool cq_armed_ = false;
        bool notified_ = false;
        bool torn_down_ = false;
    };

    TEST(RdmaPipelineTransportTest, FakeBackendReportsPostedPrefix)
    {
        FakeTransportBackend backend;
        LocalWorkRequest request;
        request.wr_id = 11;

        const PostResult result = backend.PostSend({request});
        EXPECT_TRUE(result.ok());
        EXPECT_EQ(result.posted, 1u);
        EXPECT_EQ(backend.posted_sends(), 1u);
    }

    TEST(RdmaPipelineTransportTest, ConnectionOwnerStopsDeterministically)
    {
        auto backend = std::make_unique<FakeTransportBackend>();
        FakeTransportBackend* raw_backend = backend.get();
        ConnectionOwner owner(std::move(backend));

        EXPECT_FALSE(owner.stopped());
        owner.RequestStop();
        EXPECT_TRUE(owner.stopped());
        EXPECT_TRUE(raw_backend->notified());

        owner.Run();
        EXPECT_EQ(owner.state(), ConnectionState::kClosed);

        SubmitItem item;
        item.kind = SubmitKind::kFrame;
        EXPECT_FALSE(owner.PushSubmit(std::move(item)));
    }

    TEST(RdmaPipelineTransportTest, EmptyOwnerQueuesReturnFalse)
    {
        ConnectionOwner owner(std::make_unique<FakeTransportBackend>());
        rdma::detail::ReadyItem ready;
        rdma::detail::CompletionItem completion;
        EXPECT_FALSE(owner.PopReady(&ready));
        EXPECT_FALSE(owner.PopCompletion(&completion));
        EXPECT_FALSE(owner.PopReady(nullptr));
        EXPECT_FALSE(owner.PopCompletion(nullptr));
    }

    TEST(RdmaPipelineTransportTest, SubmitQueueStopsAcceptingAtDepth)
    {
        ConnectionOwner owner(std::make_unique<FakeTransportBackend>());
        SubmitItem item;
        item.kind = SubmitKind::kFrame;
        item.request_id = 1;
        item.frame = "frame";

        for (std::size_t index = 0; index < kSubmitQueueDepth; ++index)
        {
            ASSERT_TRUE(owner.PushSubmit(item));
        }
        EXPECT_FALSE(owner.PushSubmit(std::move(item)));
    }
}
