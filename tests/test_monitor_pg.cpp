#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "cluster/pg_layout.h"
#include "view/pg_directory.h"
#include "view/view_client.h"
#include "view/view_registry.h"
#include "view/view_service_impl.h"

namespace
{
    using viewdemo::GetLayoutRequest;
    using viewdemo::GetPGRouteRequest;
    using viewdemo::GetPGRouteResult;
    using viewdemo::PgDirectory;
    using viewdemo::PgGroupRole;
    using viewdemo::PgGroupStatusReport;
    using viewdemo::PgLayoutInfo;
    using viewdemo::PgLeaderHint;
    using viewdemo::PgMemberInfo;
    using viewdemo::PgReportStatus;
    using viewdemo::PgRoute;
    using viewdemo::ReportGroupStatusRequest;
    using viewdemo::ViewNodeClient;
    using viewdemo::ViewNodeRegistry;
    using viewdemo::ViewNodeServiceImpl;
    using viewdemo::ViewNodeServiceImplConfig;
    using viewdemo::ViewNodeType;
    using viewdemo::ViewRegistryConfig;
    using viewdemo::ViewRegistryStatusCode;

    constexpr const char *kClusterId = "cluster_monitor";
    constexpr std::uint64_t kMapEpoch = 7;
    constexpr std::uint32_t kPgCount = 2;
    constexpr std::uint32_t kReplicaCount = 3;

    clusterdemo::PgLayout MakeLayout()
    {
        clusterdemo::PgLayout layout;
        layout.cluster_id = kClusterId;
        layout.map_epoch = kMapEpoch;
        layout.pg_count = kPgCount;
        layout.hash_version = clusterdemo::kPgHashVersionV1;
        for (std::uint32_t pg_id = 0; pg_id < kPgCount; ++pg_id)
        {
            clusterdemo::PgGroupConfig group;
            group.pg_id = pg_id;
            for (std::uint32_t j = 0; j < kReplicaCount; ++j)
            {
                const std::uint32_t store_index = (pg_id + j) % kReplicaCount;
                group.members.push_back(clusterdemo::PgMemberConfig{
                    .store_id = "store-" + std::to_string(store_index),
                    .raft_id = static_cast<std::int32_t>(store_index + 1U),
                    .data_endpoint =
                        "127.0.0.1:" + std::to_string(10000 + store_index),
                    .raft_address = "127.0.0.1:" +
                                    std::to_string(20000 + pg_id * kReplicaCount +
                                                   store_index)});
            }
            layout.groups.push_back(std::move(group));
        }
        return layout;
    }

    PgGroupStatusReport MakeReport(const clusterdemo::PgLayout &layout,
                                   const std::uint32_t pg_id,
                                   const std::size_t member_index,
                                   std::string incarnation,
                                   const std::uint64_t sequence,
                                   const PgGroupRole role,
                                   const std::uint64_t term)
    {
        const auto &member = layout.groups[pg_id].members[member_index];
        return PgGroupStatusReport{
            .cluster_id = layout.cluster_id,
            .store_id = member.store_id,
            .raft_id = member.raft_id,
            .incarnation_id = std::move(incarnation),
            .sequence = sequence,
            .pg_id = pg_id,
            .role = role,
            .term = term,
            .observed_at_unix_ms = 1000};
    }

    class RunningMonitor
    {
    public:
        explicit RunningMonitor(
            std::shared_ptr<ViewNodeRegistry> registry,
            std::shared_ptr<PgDirectory> pg_directory)
            : registry_(std::move(registry)),
              service_(registry_,
                       ViewNodeServiceImplConfig{
                           .now_unix_ms = [this]() { return now_unix_ms_; }},
                       std::move(pg_directory))
        {
            grpc::ServerBuilder builder;
            builder.AddListeningPort("127.0.0.1:0",
                                     grpc::InsecureServerCredentials(),
                                     &selected_port_);
            builder.RegisterService(&service_);
            server_ = builder.BuildAndStart();
            if (server_ == nullptr || selected_port_ <= 0)
            {
                throw std::runtime_error("failed to start monitor test service");
            }

            endpoint_ = "127.0.0.1:" + std::to_string(selected_port_);
            auto channel = grpc::CreateChannel(
                endpoint_, grpc::InsecureChannelCredentials());
            if (!channel->WaitForConnected(std::chrono::system_clock::now() +
                                           std::chrono::seconds(5)))
            {
                throw std::runtime_error("monitor test channel not connected");
            }
            client_ = std::make_unique<ViewNodeClient>(std::move(channel),
                                                       endpoint_);
        }

        ~RunningMonitor()
        {
            if (server_ != nullptr)
            {
                server_->Shutdown();
                server_->Wait();
            }
        }

        ViewNodeClient &client()
        {
            return *client_;
        }

    private:
        std::uint64_t now_unix_ms_{1000};
        std::shared_ptr<ViewNodeRegistry> registry_;
        ViewNodeServiceImpl service_;
        std::unique_ptr<grpc::Server> server_;
        int selected_port_{0};
        std::string endpoint_;
        std::unique_ptr<ViewNodeClient> client_;
    };

    std::shared_ptr<ViewNodeRegistry> MakeRegistry()
    {
        auto registry = std::make_shared<ViewNodeRegistry>(ViewRegistryConfig{});
        viewdemo::NodeRegistration registration;
        registration.cluster_id = kClusterId;
        registration.node_id = "view-0";
        registration.node_type = ViewNodeType::kView;
        registration.endpoint = "127.0.0.1:19999";
        registration.observed_at_unix_ms = 100;
        registration.health.health = viewdemo::ViewNodeHealth::kHealthy;
        registration.health.disk_pressure =
            viewdemo::ViewNodeDiskPressure::kLow;
        const auto result = registry->RegisterNode(
            viewdemo::RegisterNodeRequest{.request_id = "register-view",
                                          .registration = registration});
        EXPECT_TRUE(result.summary.ok()) << result.summary.message;
        return registry;
    }

    // ---------------- PgDirectory unit tests ----------------

    TEST(PgDirectoryTest, UnknownPgIdReturnsNoRoute)
    {
        PgDirectory directory(MakeLayout());
        EXPECT_FALSE(directory.GetRoute(99).has_value());
    }

    TEST(PgDirectoryTest, RouteWithoutLeaderDoesNotFakeHint)
    {
        const auto layout = MakeLayout();
        PgDirectory directory(layout);
        const auto report = MakeReport(layout,
                                       0,
                                       0,
                                       "inc-a",
                                       1,
                                       PgGroupRole::kFollower,
                                       3);
        ASSERT_EQ(directory.Report(report), PgReportStatus::kAccepted);

        const auto route = directory.GetRoute(0);
        ASSERT_TRUE(route.has_value());
        EXPECT_EQ(route->map_epoch, kMapEpoch);
        ASSERT_EQ(route->members.size(), kReplicaCount);
        EXPECT_EQ(route->members[0].store_id, "store-0");
        EXPECT_FALSE(route->has_leader_hint());
    }

    TEST(PgDirectoryTest, RouteReturnsLeaderHint)
    {
        const auto layout = MakeLayout();
        PgDirectory directory(layout);
        ASSERT_EQ(directory.Report(MakeReport(layout,
                                              0,
                                              1,
                                              "inc-a",
                                              1,
                                              PgGroupRole::kLeader,
                                              5)),
                  PgReportStatus::kAccepted);

        const auto route = directory.GetRoute(0);
        ASSERT_TRUE(route.has_value());
        ASSERT_TRUE(route->has_leader_hint());
        EXPECT_EQ(route->leader_hint->store_id, "store-1");
        EXPECT_EQ(route->leader_hint->raft_id, 2);
        EXPECT_EQ(route->leader_hint->observed_term, 5);
    }

    TEST(PgDirectoryTest, SameIncarnationRejectsStaleTermAndSequence)
    {
        const auto layout = MakeLayout();
        PgDirectory directory(layout);
        ASSERT_EQ(directory.Report(MakeReport(layout,
                                              0,
                                              0,
                                              "inc-a",
                                              5,
                                              PgGroupRole::kLeader,
                                              5)),
                  PgReportStatus::kAccepted);

        EXPECT_EQ(directory.Report(MakeReport(layout,
                                              0,
                                              0,
                                              "inc-a",
                                              99,
                                              PgGroupRole::kFollower,
                                              4)),
                  PgReportStatus::kStaleIgnored);
        EXPECT_EQ(directory.Report(MakeReport(layout,
                                              0,
                                              0,
                                              "inc-a",
                                              5,
                                              PgGroupRole::kFollower,
                                              5)),
                  PgReportStatus::kStaleIgnored);

        const auto route = directory.GetRoute(0);
        ASSERT_TRUE(route.has_value());
        ASSERT_TRUE(route->has_leader_hint());
        EXPECT_EQ(route->leader_hint->observed_term, 5);
    }

    TEST(PgDirectoryTest, NewIncarnationReplacesAndOldIncarnationIsRejected)
    {
        const auto layout = MakeLayout();
        PgDirectory directory(layout);
        ASSERT_EQ(directory.Report(MakeReport(layout,
                                              0,
                                              0,
                                              "inc-a",
                                              10,
                                              PgGroupRole::kLeader,
                                              8)),
                  PgReportStatus::kAccepted);

        ASSERT_EQ(directory.Report(MakeReport(layout,
                                              0,
                                              0,
                                              "inc-b",
                                              1,
                                              PgGroupRole::kFollower,
                                              1)),
                  PgReportStatus::kAccepted);
        EXPECT_FALSE(directory.GetRoute(0)->has_leader_hint());

        // 旧代次迟到上报必须 stale，且不得恢复旧 hint。
        EXPECT_EQ(directory.Report(MakeReport(layout,
                                              0,
                                              0,
                                              "inc-a",
                                              11,
                                              PgGroupRole::kLeader,
                                              9)),
                  PgReportStatus::kStaleIgnored);
        EXPECT_FALSE(directory.GetRoute(0)->has_leader_hint());

        ASSERT_EQ(directory.Report(MakeReport(layout,
                                              0,
                                              0,
                                              "inc-b",
                                              2,
                                              PgGroupRole::kLeader,
                                              1)),
                  PgReportStatus::kAccepted);
        const auto route = directory.GetRoute(0);
        ASSERT_TRUE(route.has_value());
        ASSERT_TRUE(route->has_leader_hint());
        EXPECT_EQ(route->leader_hint->store_id, "store-0");
        EXPECT_EQ(route->leader_hint->observed_term, 1);
    }

    TEST(PgDirectoryTest, RejectsInvalidReports)
    {
        const auto layout = MakeLayout();
        PgDirectory directory(layout);
        const auto valid = MakeReport(layout,
                                      0,
                                      0,
                                      "inc-a",
                                      1,
                                      PgGroupRole::kFollower,
                                      1);

        auto report = valid;
        report.cluster_id = "other-cluster";
        EXPECT_EQ(directory.Report(report), PgReportStatus::kInvalidArgument);

        report = valid;
        report.pg_id = 99;
        EXPECT_EQ(directory.Report(report), PgReportStatus::kNotFound);

        report = valid;
        report.store_id = "store-x";
        EXPECT_EQ(directory.Report(report), PgReportStatus::kInvalidArgument);

        report = valid;
        report.raft_id = 99;
        EXPECT_EQ(directory.Report(report), PgReportStatus::kInvalidArgument);

        report = valid;
        report.incarnation_id.clear();
        EXPECT_EQ(directory.Report(report), PgReportStatus::kInvalidArgument);
    }

    TEST(PgDirectoryTest, SameTermMultipleLeadersPicksSmallestStoreId)
    {
        const auto layout = MakeLayout();
        PgDirectory directory(layout);
        ASSERT_EQ(directory.Report(MakeReport(layout,
                                              0,
                                              1,
                                              "inc-a",
                                              1,
                                              PgGroupRole::kLeader,
                                              5)),
                  PgReportStatus::kAccepted);
        ASSERT_EQ(directory.Report(MakeReport(layout,
                                              0,
                                              0,
                                              "inc-a",
                                              1,
                                              PgGroupRole::kLeader,
                                              5)),
                  PgReportStatus::kAccepted);
        ASSERT_EQ(directory.Report(MakeReport(layout,
                                              0,
                                              2,
                                              "inc-a",
                                              1,
                                              PgGroupRole::kLeader,
                                              4)),
                  PgReportStatus::kAccepted);

        const auto route = directory.GetRoute(0);
        ASSERT_TRUE(route.has_value());
        ASSERT_TRUE(route->has_leader_hint());
        EXPECT_EQ(route->leader_hint->store_id, "store-0");
        EXPECT_EQ(route->leader_hint->observed_term, 5);
    }

    TEST(PgDirectoryTest, ReportsDoNotChangeLayoutOrMapEpoch)
    {
        const auto layout = MakeLayout();
        PgDirectory directory(layout);
        const auto before = directory.GetRoute(0);
        ASSERT_TRUE(before.has_value());

        ASSERT_EQ(directory.Report(MakeReport(layout,
                                              0,
                                              0,
                                              "inc-a",
                                              1,
                                              PgGroupRole::kLeader,
                                              5)),
                  PgReportStatus::kAccepted);
        const auto after = directory.GetRoute(0);
        ASSERT_TRUE(after.has_value());

        EXPECT_EQ(directory.Layout().pg_count, layout.pg_count);
        EXPECT_EQ(directory.Layout().map_epoch, kMapEpoch);
        EXPECT_EQ(after->map_epoch, before->map_epoch);
        ASSERT_EQ(after->members.size(), before->members.size());
        for (std::size_t i = 0; i < before->members.size(); ++i)
        {
            EXPECT_EQ(after->members[i].store_id, before->members[i].store_id);
            EXPECT_EQ(after->members[i].raft_id, before->members[i].raft_id);
            EXPECT_EQ(after->members[i].data_endpoint,
                      before->members[i].data_endpoint);
            EXPECT_EQ(after->members[i].raft_address,
                      before->members[i].raft_address);
        }
    }

    // ---------------- Loopback gRPC tests ----------------

    TEST(MonitorRpcTest, ReturnsUnsupportedWithoutPgDirectory)
    {
        auto registry = MakeRegistry();
        RunningMonitor monitor(registry, nullptr);
        auto &client = monitor.client();

        const auto layout = client.GetLayout(
            GetLayoutRequest{.request_id = "layout", .cluster_id = kClusterId});
        ASSERT_TRUE(layout.transport_ok());
        EXPECT_EQ(layout.result.summary.status,
                  ViewRegistryStatusCode::kUnsupported);

        const auto route = client.GetPGRoute(GetPGRouteRequest{
            .request_id = "route", .cluster_id = kClusterId, .pg_id = 0});
        ASSERT_TRUE(route.transport_ok());
        EXPECT_EQ(route.result.summary.status,
                  ViewRegistryStatusCode::kUnsupported);

        ReportGroupStatusRequest report_request;
        report_request.request_id = "report";
        report_request.report.cluster_id = kClusterId;
        report_request.report.incarnation_id = "inc-a";
        report_request.report.role = PgGroupRole::kFollower;
        const auto report = client.ReportGroupStatus(report_request);
        ASSERT_TRUE(report.transport_ok());
        EXPECT_EQ(report.result.summary.status,
                  ViewRegistryStatusCode::kUnsupported);
    }

    TEST(MonitorRpcTest, LayoutRouteAndReportRoundTrip)
    {
        const auto layout = MakeLayout();
        auto directory = std::make_shared<PgDirectory>(layout);
        auto registry = MakeRegistry();
        RunningMonitor monitor(registry, directory);
        auto &client = monitor.client();

        const auto layout_result = client.GetLayout(
            GetLayoutRequest{.request_id = "layout", .cluster_id = kClusterId});
        ASSERT_TRUE(layout_result.transport_ok());
        ASSERT_TRUE(layout_result.result.ok())
            << layout_result.result.summary.message;
        EXPECT_EQ(layout_result.result.layout.cluster_id, kClusterId);
        EXPECT_EQ(layout_result.result.layout.pg_count, kPgCount);
        EXPECT_EQ(layout_result.result.layout.hash_version,
                  clusterdemo::kPgHashVersionV1);
        EXPECT_EQ(layout_result.result.layout.map_epoch, kMapEpoch);

        const auto no_hint = client.GetPGRoute(GetPGRouteRequest{
            .request_id = "route-0", .cluster_id = kClusterId, .pg_id = 0});
        ASSERT_TRUE(no_hint.transport_ok());
        ASSERT_TRUE(no_hint.result.ok());
        EXPECT_EQ(no_hint.result.route.map_epoch, kMapEpoch);
        ASSERT_EQ(no_hint.result.route.members.size(), kReplicaCount);
        EXPECT_EQ(no_hint.result.route.members[0].store_id, "store-0");
        EXPECT_FALSE(no_hint.result.route.has_leader_hint());

        ReportGroupStatusRequest report_request;
        report_request.request_id = "report-1";
        report_request.report =
            MakeReport(layout, 0, 1, "inc-a", 5, PgGroupRole::kLeader, 6);
        const auto accepted = client.ReportGroupStatus(report_request);
        ASSERT_TRUE(accepted.transport_ok());
        EXPECT_EQ(accepted.result.summary.status, ViewRegistryStatusCode::kOk);

        const auto with_hint = client.GetPGRoute(GetPGRouteRequest{
            .request_id = "route-1", .cluster_id = kClusterId, .pg_id = 0});
        ASSERT_TRUE(with_hint.transport_ok());
        ASSERT_TRUE(with_hint.result.ok());
        ASSERT_TRUE(with_hint.result.route.has_leader_hint());
        const PgLeaderHint &hint = *with_hint.result.route.leader_hint;
        EXPECT_EQ(hint.store_id, "store-1");
        EXPECT_EQ(hint.raft_id, 2);
        EXPECT_EQ(hint.observed_term, 6);
        EXPECT_EQ(with_hint.result.route.map_epoch, kMapEpoch);

        // 同 incarnation 低 term -> STALE_IGNORED，且 hint 不变。
        report_request.request_id = "report-stale";
        report_request.report =
            MakeReport(layout, 0, 1, "inc-a", 99, PgGroupRole::kFollower, 5);
        const auto stale = client.ReportGroupStatus(report_request);
        ASSERT_TRUE(stale.transport_ok());
        EXPECT_EQ(stale.result.summary.status,
                  ViewRegistryStatusCode::kStaleIgnored);

        const auto still_hint = client.GetPGRoute(GetPGRouteRequest{
            .request_id = "route-2", .cluster_id = kClusterId, .pg_id = 0});
        ASSERT_TRUE(still_hint.transport_ok());
        ASSERT_TRUE(still_hint.result.ok());
        ASSERT_TRUE(still_hint.result.route.has_leader_hint());
        EXPECT_EQ(still_hint.result.route.leader_hint->store_id, "store-1");
        EXPECT_EQ(still_hint.result.route.leader_hint->observed_term, 6);
    }

    TEST(MonitorRpcTest, MapsErrorStatusesAndKeepsLegacyClusterView)
    {
        const auto layout = MakeLayout();
        auto directory = std::make_shared<PgDirectory>(layout);
        auto registry = MakeRegistry();
        RunningMonitor monitor(registry, directory);
        auto &client = monitor.client();

        const auto bad_cluster = client.GetLayout(GetLayoutRequest{
            .request_id = "layout-bad", .cluster_id = "other-cluster"});
        ASSERT_TRUE(bad_cluster.transport_ok());
        EXPECT_EQ(bad_cluster.result.summary.status,
                  ViewRegistryStatusCode::kInvalidArgument);

        const auto unknown_pg = client.GetPGRoute(GetPGRouteRequest{
            .request_id = "route-unknown", .cluster_id = kClusterId, .pg_id = 99});
        ASSERT_TRUE(unknown_pg.transport_ok());
        EXPECT_EQ(unknown_pg.result.summary.status,
                  ViewRegistryStatusCode::kNotFound);

        ReportGroupStatusRequest report_request;
        report_request.request_id = "report-unknown";
        report_request.report =
            MakeReport(layout, 0, 0, "inc-a", 1, PgGroupRole::kFollower, 1);
        report_request.report.pg_id = 99;
        const auto unknown_report = client.ReportGroupStatus(report_request);
        ASSERT_TRUE(unknown_report.transport_ok());
        EXPECT_EQ(unknown_report.result.summary.status,
                  ViewRegistryStatusCode::kNotFound);

        report_request.request_id = "report-bad-cluster";
        report_request.report =
            MakeReport(layout, 0, 0, "inc-a", 1, PgGroupRole::kFollower, 1);
        report_request.report.cluster_id = "other-cluster";
        const auto invalid_report = client.ReportGroupStatus(report_request);
        ASSERT_TRUE(invalid_report.transport_ok());
        EXPECT_EQ(invalid_report.result.summary.status,
                  ViewRegistryStatusCode::kInvalidArgument);

        // 未注入 PgDirectory 的旧 GetClusterView 回归由既有测试覆盖；此处验证注入后仍可用。
        const auto cluster_view =
            client.GetClusterView(viewdemo::GetClusterViewRequest{
                .request_id = "cluster-view",
                .cluster_id = kClusterId,
                .include_dead_nodes = true,
                .include_warnings = false});
        ASSERT_TRUE(cluster_view.transport_ok());
        ASSERT_TRUE(cluster_view.result.ok())
            << cluster_view.result.summary.message;
        EXPECT_EQ(cluster_view.result.summary.status,
                  ViewRegistryStatusCode::kOk);
    }
} // namespace
