#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "cluster/pg_layout.h"
#include "store/chunk/local_disk_chunk_store.h"
#include "raft/group/group_id.h"
#include "store/raft/pg_group_host.h"
#include "store/raft/pg_placeholder_state_machine.h"
#include "view/pg_directory.h"
#include "view/pg_route_resolver.h"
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
            Stop();
        }

        void Stop()
        {
            if (server_ != nullptr)
            {
                server_->Shutdown();
                server_->Wait();
                server_.reset();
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

    // ---------------- Store group integration helpers ----------------

    std::vector<int> ReserveLoopbackPorts(const std::size_t count)
    {
        std::vector<int> fds;
        std::vector<int> ports;
        for (std::size_t i = 0; i < count; ++i)
        {
            const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
            if (fd < 0)
            {
                break;
            }
            sockaddr_in address{};
            address.sin_family = AF_INET;
            address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            address.sin_port = 0;
            socklen_t length = sizeof(address);
            if (::bind(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) != 0 ||
                ::getsockname(fd, reinterpret_cast<sockaddr *>(&address), &length) != 0)
            {
                ::close(fd);
                break;
            }
            fds.push_back(fd);
            ports.push_back(ntohs(address.sin_port));
        }
        for (const int fd : fds)
        {
            ::close(fd);
        }
        return ports;
    }

    std::vector<std::string> &TempDirs()
    {
        static std::vector<std::string> dirs;
        return dirs;
    }

    void CleanupTempDirs()
    {
        for (const auto &dir : TempDirs())
        {
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    }

    std::string MakeTempDir(const std::string &name)
    {
        static const bool cleanup_registered = []() {
            TempDirs();
            std::atexit(CleanupTempDirs);
            return true;
        }();
        static_cast<void>(cleanup_registered);
        static std::atomic<std::uint64_t> sequence{0};
        const auto stamp =
            std::chrono::steady_clock::now().time_since_epoch().count();
        const auto dir =
            std::filesystem::temp_directory_path() /
            ("cqupt_monitor_pg_" + name + "_" + std::to_string(stamp) + "_" +
             std::to_string(sequence.fetch_add(1)));
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
        std::filesystem::create_directories(dir, ec);
        TempDirs().push_back(dir.string());
        return dir.string();
    }

    template <typename Predicate>
    bool WaitUntil(Predicate predicate, const std::chrono::milliseconds timeout)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline)
        {
            if (predicate())
            {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return predicate();
    }

    clusterdemo::PgLayout MakeLoopbackLayout()
    {
        const std::size_t expected_ports =
            static_cast<std::size_t>(kPgCount) * kReplicaCount;
        const auto ports = ReserveLoopbackPorts(expected_ports);
        clusterdemo::PgLayout layout;
        if (ports.size() != expected_ports)
        {
            return layout;
        }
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
                        "127.0.0.1:" + std::to_string(11000 + store_index),
                    .raft_address =
                        "127.0.0.1:" +
                        std::to_string(ports[static_cast<std::size_t>(pg_id) *
                                                 kReplicaCount +
                                             store_index])});
            }
            layout.groups.push_back(std::move(group));
        }
        return layout;
    }

    std::int32_t FindLocalRaftId(const clusterdemo::PgLayout &layout,
                                 const std::string &store_id)
    {
        for (const auto &group : layout.groups)
        {
            for (const auto &member : group.members)
            {
                if (member.store_id == store_id)
                {
                    return member.raft_id;
                }
            }
        }
        return 0;
    }

    std::string FindLeaderStoreId(const clusterdemo::PgLayout &layout,
                                  const std::uint32_t pg_id,
                                  const std::int32_t leader_id)
    {
        for (const auto &group : layout.groups)
        {
            if (group.pg_id != pg_id)
            {
                continue;
            }
            for (const auto &member : group.members)
            {
                if (member.raft_id == leader_id)
                {
                    return member.store_id;
                }
            }
            break;
        }
        return {};
    }

    viewdemo::PgGroupRole ToClientPgRole(const std::string &role)
    {
        if (role == "Leader")
        {
            return viewdemo::PgGroupRole::kLeader;
        }
        if (role == "Candidate")
        {
            return viewdemo::PgGroupRole::kCandidate;
        }
        if (role == "Follower")
        {
            return viewdemo::PgGroupRole::kFollower;
        }
        return viewdemo::PgGroupRole::kUnspecified;
    }

    std::string DiagnosticsMessage(
        const std::vector<storedemo::GroupHostDiagnostic> &diagnostics)
    {
        std::string message;
        for (const auto &diagnostic : diagnostics)
        {
            if (!message.empty())
            {
                message += "; ";
            }
            message += "pg_id=" + std::to_string(diagnostic.pg_id) +
                       " phase=" + diagnostic.phase + ": " + diagnostic.message;
        }
        return message;
    }

    struct LeaderPick
    {
        std::size_t host_index{0};
        std::string store_id;
        std::int32_t raft_id{0};
        std::uint64_t term{0};
    };

    std::optional<LeaderPick> FindUniqueLeader(
        const clusterdemo::PgLayout &layout,
        const std::vector<std::unique_ptr<storedemo::PgGroupHost>> &hosts,
        const std::uint32_t pg_id,
        const std::uint64_t min_term = 0)
    {
        std::optional<LeaderPick> leader;
        for (std::size_t host_index = 0; host_index < hosts.size(); ++host_index)
        {
            if (hosts[host_index] == nullptr)
            {
                continue;
            }
            const std::string store_id = "store-" + std::to_string(host_index);
            for (const auto &status : hosts[host_index]->LocalStatuses())
            {
                if (status.pg_id != pg_id || status.role != "Leader" ||
                    status.term < min_term)
                {
                    continue;
                }
                if (leader.has_value())
                {
                    return std::nullopt;
                }
                leader = LeaderPick{host_index,
                                    store_id,
                                    FindLocalRaftId(layout, store_id),
                                    status.term};
            }
        }
        return leader;
    }

    void ReportAllHostStatuses(
        ViewNodeClient &client,
        const clusterdemo::PgLayout &layout,
        const std::vector<std::unique_ptr<storedemo::PgGroupHost>> &hosts,
        std::vector<std::uint64_t> *sequences,
        const std::string &incarnation_prefix)
    {
        for (std::size_t host_index = 0; host_index < hosts.size(); ++host_index)
        {
            if (hosts[host_index] == nullptr)
            {
                continue;
            }
            const std::string store_id = "store-" + std::to_string(host_index);
            const std::int32_t raft_id = FindLocalRaftId(layout, store_id);
            const std::string incarnation =
                incarnation_prefix + std::to_string(host_index);
            for (const auto &status : hosts[host_index]->LocalStatuses())
            {
                const auto role = ToClientPgRole(status.role);
                if (role == PgGroupRole::kUnspecified)
                {
                    continue;
                }
                const std::uint64_t sequence = (*sequences)[host_index]++;
                const auto result = client.ReportGroupStatus(
                    ReportGroupStatusRequest{
                        .request_id = "group-report-" + store_id + "-" +
                                      std::to_string(sequence),
                        .report = PgGroupStatusReport{
                            .cluster_id = layout.cluster_id,
                            .store_id = store_id,
                            .raft_id = raft_id,
                            .incarnation_id = incarnation,
                            .sequence = sequence,
                            .pg_id = status.pg_id,
                            .role = role,
                            .term = status.term,
                            .leader_store_id = FindLeaderStoreId(
                                layout, status.pg_id, status.leader_id),
                            .leader_raft_id =
                                static_cast<std::int32_t>(status.leader_id),
                            .observed_at_unix_ms = 1000 + sequence}});
                EXPECT_TRUE(result.transport_ok())
                    << result.rpc.grpc_error_message;
                EXPECT_EQ(result.result.summary.status,
                          ViewRegistryStatusCode::kOk)
                    << "pg_id=" << status.pg_id << " store=" << store_id
                    << " message=" << result.result.summary.message;
            }
        }
    }

    std::optional<PgRoute> FetchRoute(ViewNodeClient &client,
                                      const std::string &cluster_id,
                                      const std::uint32_t pg_id)
    {
        const auto result = client.GetPGRoute(GetPGRouteRequest{
            .request_id = "route-" + std::to_string(pg_id),
            .cluster_id = cluster_id,
            .pg_id = pg_id});
        EXPECT_TRUE(result.transport_ok()) << result.rpc.grpc_error_message;
        if (!result.result.ok())
        {
            return std::nullopt;
        }
        return result.result.route;
    }

    // ---------------- Placeholder state machine tests ----------------

    TEST(PgPlaceholderStateMachineTest, AppliesInternalEntriesAndSnapshotsBoundary)
    {
        storedemo::PgPlaceholderStateMachine machine;
        const std::vector<std::uint8_t> payload{1, 2, 3};
        const auto applied = machine.Apply(5, 2, payload);
        EXPECT_TRUE(applied.Ok);
        machine.OnInternalEntryApplied(7, 3);

        const auto boundary = machine.GetAppliedBoundary();
        ASSERT_TRUE(boundary.has_value());
        EXPECT_EQ(boundary->index, 7U);
        EXPECT_EQ(boundary->term, 3U);
        EXPECT_EQ(machine.ApplyCount(), 1U);

        const auto file =
            std::filesystem::path(MakeTempDir("placeholder_snapshot")) /
            "data.bin";
        const auto saved = machine.SaveSnapshot(file.string());
        ASSERT_TRUE(saved.Ok()) << saved.message;

        std::ifstream in(file, std::ios::binary);
        char magic[5]{};
        in.read(magic, 5);
        EXPECT_EQ(std::string(magic, 5), "PGPH1");

        storedemo::PgPlaceholderStateMachine restored;
        const auto loaded = restored.LoadSnapshot(file.string());
        ASSERT_TRUE(loaded.Ok()) << loaded.message;
        const auto restored_boundary = restored.GetAppliedBoundary();
        ASSERT_TRUE(restored_boundary.has_value());
        EXPECT_EQ(restored_boundary->index, 7U);
        EXPECT_EQ(restored_boundary->term, 3U);
        EXPECT_EQ(restored.ApplyCount(), 1U);

        std::ofstream corrupt(file, std::ios::binary | std::ios::trunc);
        corrupt << "BAD!!";
        corrupt.close();
        storedemo::PgPlaceholderStateMachine invalid;
        EXPECT_EQ(invalid.LoadSnapshot(file.string()).status,
                  raftdemo::SnapshotStatus::kCorruptedData);
    }

    // ---------------- Store group integration tests ----------------

    TEST(StoreGroupIntegrationTest,
         ThreeStoresElectReportFailoverAndKeepLayoutStable)
    {
        const auto layout = MakeLoopbackLayout();
        ASSERT_EQ(layout.groups.size(), kPgCount);

        std::vector<std::unique_ptr<storedemo::PgGroupHost>> hosts;
        std::vector<std::shared_ptr<storedemo::LocalDiskChunkStore>> chunk_stores;
        std::vector<std::string> roots;
        for (std::size_t store_index = 0; store_index < kReplicaCount; ++store_index)
        {
            const std::string store_id = "store-" + std::to_string(store_index);
            roots.push_back(MakeTempDir(store_id));
            auto chunk_store = std::make_shared<storedemo::LocalDiskChunkStore>(
                storedemo::LocalDiskChunkStoreConfig{
                    .data_dir = std::filesystem::path(roots.back()) / "chunks",
                    .node_id = store_id});
            ASSERT_TRUE(chunk_store->Initialize().ok());
            chunk_stores.push_back(chunk_store);
            storedemo::PgGroupHostOptions options;
            options.layout = layout;
            options.local_store_id = store_id;
            options.data_root = std::filesystem::path(roots.back()) / "raft";
            options.chunk_store = chunk_store;
            options.heartbeat_interval = std::chrono::milliseconds(50);
            options.election_timeout_min = std::chrono::milliseconds(500);
            options.election_timeout_max = std::chrono::milliseconds(1000);
            options.rpc_deadline = std::chrono::milliseconds(200);

            hosts.push_back(
                std::make_unique<storedemo::PgGroupHost>(std::move(options)));
            const auto started = hosts.back()->Start();
            ASSERT_EQ(started.created_groups, kPgCount)
                << DiagnosticsMessage(started.diagnostics);
            ASSERT_EQ(started.diagnostics.size(), 0U)
                << DiagnosticsMessage(started.diagnostics);
            ASSERT_EQ(hosts.back()->LocalStatuses().size(), kPgCount);
            for (const auto &status : hosts.back()->LocalStatuses())
            {
                EXPECT_EQ(status.group_id.type, raftdemo::kGroupTypeData);
                EXPECT_EQ(status.group_id,
                          storedemo::PgGroupHost::GroupIdForPg(status.pg_id));
            }

            const auto raft_root =
                std::filesystem::path(roots.back()) / "raft";
            EXPECT_TRUE(
                std::filesystem::is_directory(raft_root / "DATA_0" / "data"));
            EXPECT_TRUE(
                std::filesystem::is_directory(raft_root / "DATA_1" / "data"));
        }

        std::optional<LeaderPick> pg0_leader;
        std::optional<LeaderPick> pg1_leader;
        ASSERT_TRUE(WaitUntil(
            [&]
            {
                pg0_leader = FindUniqueLeader(layout, hosts, 0, 1);
                pg1_leader = FindUniqueLeader(layout, hosts, 1, 1);
                return pg0_leader.has_value() && pg1_leader.has_value();
            },
            std::chrono::seconds(10)));

        auto directory = std::make_shared<PgDirectory>(layout);
        auto registry = MakeRegistry();
        RunningMonitor monitor(registry, directory);
        auto &client = monitor.client();

        std::vector<std::uint64_t> sequences(kReplicaCount, 1);
        auto report_until_route_matches =
            [&](const std::uint64_t min_term,
                std::optional<LeaderPick> *leader_out) -> std::optional<PgRoute>
        {
            for (int attempt = 0; attempt < 20; ++attempt)
            {
                ReportAllHostStatuses(client, layout, hosts, &sequences, "inc-a");
                const auto leader = FindUniqueLeader(layout, hosts, 0, min_term);
                const auto route = FetchRoute(client, layout.cluster_id, 0);
                if (leader.has_value() && route.has_value() &&
                    route->has_leader_hint() &&
                    route->leader_hint->store_id == leader->store_id &&
                    route->leader_hint->raft_id == leader->raft_id &&
                    route->leader_hint->observed_term == leader->term)
                {
                    *leader_out = leader;
                    return route;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
            return std::nullopt;
        };

        const auto initial_route = report_until_route_matches(1, &pg0_leader);
        ASSERT_TRUE(initial_route.has_value());
        ASSERT_TRUE(pg0_leader.has_value());
        ASSERT_TRUE(initial_route->has_leader_hint());
        EXPECT_EQ(initial_route->leader_hint->store_id, pg0_leader->store_id);
        EXPECT_EQ(initial_route->leader_hint->raft_id, pg0_leader->raft_id);
        EXPECT_EQ(initial_route->leader_hint->observed_term, pg0_leader->term);
        EXPECT_EQ(initial_route->map_epoch, layout.map_epoch);
        ASSERT_EQ(initial_route->members.size(), kReplicaCount);
        for (std::size_t i = 0; i < initial_route->members.size(); ++i)
        {
            const auto &actual = initial_route->members[i];
            const auto &expected = layout.groups[0].members[i];
            EXPECT_EQ(actual.store_id, expected.store_id);
            EXPECT_EQ(actual.raft_id, expected.raft_id);
            EXPECT_EQ(actual.data_endpoint, expected.data_endpoint);
            EXPECT_EQ(actual.raft_address, expected.raft_address);
        }

        // B03：额外注册一个未在固定 PGMap 中的 StorageNode，布局与路由不变。
        const auto layout_before = client.GetLayout(
            GetLayoutRequest{.request_id = "layout-before",
                             .cluster_id = layout.cluster_id});
        ASSERT_TRUE(layout_before.transport_ok());
        ASSERT_TRUE(layout_before.result.ok());

        viewdemo::NodeRegistration extra_registration;
        extra_registration.cluster_id = layout.cluster_id;
        extra_registration.node_id = "store-extra";
        extra_registration.node_type = ViewNodeType::kStorage;
        extra_registration.endpoint = "127.0.0.1:29999";
        extra_registration.control_plane_endpoint = "127.0.0.1:29999";
        extra_registration.data_plane_endpoint = "127.0.0.1:29999";
        extra_registration.data_dir_fingerprint = "/tmp/store-extra";
        extra_registration.observed_at_unix_ms = 100;
        extra_registration.health.health = viewdemo::ViewNodeHealth::kHealthy;
        extra_registration.health.disk_pressure =
            viewdemo::ViewNodeDiskPressure::kLow;
        extra_registration.capacity.total_capacity_bytes =
            64ULL * 1024ULL * 1024ULL;
        extra_registration.capacity.available_capacity_bytes =
            64ULL * 1024ULL * 1024ULL;
        const auto registered = client.RegisterNode(viewdemo::RegisterNodeRequest{
            .request_id = "register-extra",
            .registration = extra_registration});
        ASSERT_TRUE(registered.transport_ok());
        ASSERT_TRUE(registered.result.ok()) << registered.result.summary.message;

        const auto layout_after = client.GetLayout(
            GetLayoutRequest{.request_id = "layout-after",
                             .cluster_id = layout.cluster_id});
        ASSERT_TRUE(layout_after.transport_ok());
        ASSERT_TRUE(layout_after.result.ok());
        EXPECT_EQ(layout_after.result.layout.cluster_id,
                  layout_before.result.layout.cluster_id);
        EXPECT_EQ(layout_after.result.layout.pg_count,
                  layout_before.result.layout.pg_count);
        EXPECT_EQ(layout_after.result.layout.hash_version,
                  layout_before.result.layout.hash_version);
        EXPECT_EQ(layout_after.result.layout.map_epoch,
                  layout_before.result.layout.map_epoch);
        const auto route_after_register =
            FetchRoute(client, layout.cluster_id, 0);
        ASSERT_TRUE(route_after_register.has_value());
        ASSERT_TRUE(route_after_register->has_leader_hint());
        EXPECT_EQ(route_after_register->leader_hint->store_id,
                  initial_route->leader_hint->store_id);
        EXPECT_EQ(route_after_register->leader_hint->observed_term,
                  initial_route->leader_hint->observed_term);
        EXPECT_EQ(route_after_register->members.size(),
                  initial_route->members.size());

        // 停掉 PG0 的 Leader：换主后仅 term/hint 变化，布局/成员/map_epoch 不变。
        const LeaderPick old_leader = *pg0_leader;
        hosts[old_leader.host_index]->Stop();
        hosts[old_leader.host_index]->Stop();
        EXPECT_TRUE(hosts[old_leader.host_index]->LocalStatuses().empty());

        std::optional<LeaderPick> new_leader;
        ASSERT_TRUE(WaitUntil(
            [&]
            {
                new_leader =
                    FindUniqueLeader(layout, hosts, 0, old_leader.term + 1);
                return new_leader.has_value();
            },
            std::chrono::seconds(10)));
        const auto failed_over_route =
            report_until_route_matches(old_leader.term + 1, &new_leader);
        ASSERT_TRUE(new_leader.has_value());
        EXPECT_NE(new_leader->store_id, old_leader.store_id);
        ASSERT_TRUE(failed_over_route.has_value());
        ASSERT_TRUE(failed_over_route->has_leader_hint());
        EXPECT_EQ(failed_over_route->leader_hint->store_id,
                  new_leader->store_id);
        EXPECT_EQ(failed_over_route->leader_hint->raft_id,
                  new_leader->raft_id);
        EXPECT_EQ(failed_over_route->leader_hint->observed_term,
                  new_leader->term);
        EXPECT_GT(failed_over_route->leader_hint->observed_term,
                  initial_route->leader_hint->observed_term);
        EXPECT_EQ(failed_over_route->map_epoch, initial_route->map_epoch);
        ASSERT_EQ(failed_over_route->members.size(),
                  initial_route->members.size());
        for (std::size_t i = 0; i < failed_over_route->members.size(); ++i)
        {
            const auto &actual = failed_over_route->members[i];
            const auto &expected = initial_route->members[i];
            EXPECT_EQ(actual.store_id, expected.store_id);
            EXPECT_EQ(actual.raft_id, expected.raft_id);
            EXPECT_EQ(actual.data_endpoint, expected.data_endpoint);
            EXPECT_EQ(actual.raft_address, expected.raft_address);
        }

        // B02：旧任期 Leader 上报 stale，不覆盖新 Leader hint。
        const auto stale = client.ReportGroupStatus(ReportGroupStatusRequest{
            .request_id = "stale-old-leader",
            .report = PgGroupStatusReport{
                .cluster_id = layout.cluster_id,
                .store_id = old_leader.store_id,
                .raft_id = old_leader.raft_id,
                .incarnation_id = "inc-a" +
                                  std::to_string(old_leader.host_index),
                .sequence = sequences[old_leader.host_index] + 100,
                .pg_id = 0,
                .role = PgGroupRole::kLeader,
                .term = old_leader.term - 1,
                .leader_store_id = old_leader.store_id,
                .leader_raft_id = old_leader.raft_id,
                .observed_at_unix_ms = 2000}});
        ASSERT_TRUE(stale.transport_ok());
        EXPECT_EQ(stale.result.summary.status,
                  ViewRegistryStatusCode::kStaleIgnored);

        const auto route_after_stale = FetchRoute(client, layout.cluster_id, 0);
        ASSERT_TRUE(route_after_stale.has_value());
        ASSERT_TRUE(route_after_stale->has_leader_hint());
        EXPECT_EQ(route_after_stale->leader_hint->store_id,
                  new_leader->store_id);
        EXPECT_EQ(route_after_stale->leader_hint->observed_term,
                  new_leader->term);
    }

    TEST(StoreGroupIntegrationTest, SinglePgFailureDoesNotBlockOtherPg)
    {
        const auto ports = ReserveLoopbackPorts(1);
        ASSERT_EQ(ports.size(), 1U);

        clusterdemo::PgLayout layout;
        layout.cluster_id = kClusterId;
        layout.map_epoch = kMapEpoch;
        layout.pg_count = 2;
        layout.hash_version = clusterdemo::kPgHashVersionV1;
        layout.groups = {
            clusterdemo::PgGroupConfig{
                .pg_id = 0,
                .members = {clusterdemo::PgMemberConfig{
                    .store_id = "store-0",
                    .raft_id = 1,
                    .data_endpoint = "127.0.0.1:11000",
                    .raft_address =
                        "127.0.0.1:" + std::to_string(ports[0])}}},
            clusterdemo::PgGroupConfig{
                .pg_id = 1,
                .members = {clusterdemo::PgMemberConfig{
                    .store_id = "store-0",
                    .raft_id = 1,
                    .data_endpoint = "127.0.0.1:11000",
                    .raft_address = "127.0.0.1:99999"}}}};

        const auto failure_root = std::filesystem::path(MakeTempDir("single_pg_failure"));
        const auto root = failure_root / "raft";
        auto chunk_store = std::make_shared<storedemo::LocalDiskChunkStore>(
            storedemo::LocalDiskChunkStoreConfig{
                .data_dir = failure_root / "chunks", .node_id = "store-0"});
        ASSERT_TRUE(chunk_store->Initialize().ok());
        storedemo::PgGroupHostOptions options;
        options.layout = layout;
        options.local_store_id = "store-0";
        options.data_root = root;
        options.chunk_store = chunk_store;
        options.heartbeat_interval = std::chrono::milliseconds(40);
        options.election_timeout_min = std::chrono::milliseconds(100);
        options.election_timeout_max = std::chrono::milliseconds(220);
        options.rpc_deadline = std::chrono::milliseconds(120);

        storedemo::PgGroupHost host(std::move(options));
        const auto started = host.Start();
        ASSERT_EQ(started.created_groups, 1U)
            << DiagnosticsMessage(started.diagnostics);
        ASSERT_EQ(started.diagnostics.size(), 1U);
        EXPECT_EQ(started.diagnostics.front().pg_id, 1U);
        EXPECT_EQ(started.diagnostics.front().phase, "create");
        EXPECT_FALSE(started.diagnostics.front().message.empty());
        EXPECT_EQ(host.Diagnostics().size(), 1U);

        ASSERT_TRUE(WaitUntil(
            [&]
            {
                const auto statuses = host.LocalStatuses();
                return statuses.size() == 1U && statuses.front().pg_id == 0U &&
                       statuses.front().role == "Leader" &&
                       statuses.front().term > 0;
            },
            std::chrono::seconds(5)));
        EXPECT_TRUE(std::filesystem::is_directory(root / "DATA_0" / "data"));

        host.Stop();
        host.Stop();
        EXPECT_TRUE(host.LocalStatuses().empty());
    }

    // ---------------- Client route resolver tests ----------------

    class FakeRouteService final : public view::ViewNodeService::Service
    {
    public:
        view::GetPGRouteResponse response;

        ::grpc::Status GetPGRoute(::grpc::ServerContext *,
                                  const ::view::GetPGRouteRequest *,
                                  ::view::GetPGRouteResponse *out) override
        {
            *out = response;
            return ::grpc::Status::OK;
        }
    };

    std::string ReadTextFile(const std::filesystem::path &path)
    {
        std::ifstream in(path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(in),
                           std::istreambuf_iterator<char>());
    }

    TEST(PgRouteResolverTest, ResolvesLeaderByChunkIdAndPgId)
    {
        const auto layout = MakeLayout();
        auto directory = std::make_shared<PgDirectory>(layout);
        RunningMonitor monitor(MakeRegistry(), directory);
        auto &client = monitor.client();

        const auto layout_call = client.GetLayout(GetLayoutRequest{
            .request_id = "resolver-layout",
            .cluster_id = kClusterId});
        ASSERT_TRUE(layout_call.transport_ok())
            << layout_call.rpc.grpc_error_message;
        ASSERT_TRUE(layout_call.result.ok())
            << layout_call.result.summary.message;
        const auto &layout_info = layout_call.result.layout;
        ASSERT_EQ(layout_info.pg_count, layout.pg_count);
        ASSERT_EQ(layout_info.hash_version, clusterdemo::kPgHashVersionV1);

        const std::string chunk_id = "objA~1~0";
        std::uint32_t expected_pg_id = 0;
        ASSERT_EQ(clusterdemo::ComputePgId(chunk_id, layout.pg_count,
                                           &expected_pg_id),
                  clusterdemo::PgLayoutStatus::kOk);

        const auto &leader = layout.groups[expected_pg_id].members[0];
        ASSERT_EQ(directory->Report(PgGroupStatusReport{
                      .cluster_id = kClusterId,
                      .store_id = leader.store_id,
                      .raft_id = leader.raft_id,
                      .incarnation_id = "inc-leader",
                      .sequence = 1,
                      .pg_id = expected_pg_id,
                      .role = PgGroupRole::kLeader,
                      .term = 5,
                      .observed_at_unix_ms = 1000}),
                  PgReportStatus::kAccepted);

        const auto by_chunk = viewdemo::ResolveRouteByChunkId(
            client, kClusterId, chunk_id, layout_info);
        ASSERT_TRUE(by_chunk.ok()) << by_chunk.message;
        EXPECT_EQ(by_chunk.target.pg_id, expected_pg_id);
        EXPECT_EQ(by_chunk.target.store_id, leader.store_id);
        EXPECT_EQ(by_chunk.target.raft_id, leader.raft_id);
        EXPECT_EQ(by_chunk.target.data_endpoint, leader.data_endpoint);
        EXPECT_EQ(by_chunk.target.term, 5U);
        EXPECT_EQ(by_chunk.target.map_epoch, kMapEpoch);
        ASSERT_EQ(by_chunk.target.members.size(), kReplicaCount);

        const auto by_pg = viewdemo::ResolveRouteByPgId(client, kClusterId,
                                                        expected_pg_id);
        ASSERT_TRUE(by_pg.ok()) << by_pg.message;
        EXPECT_EQ(by_pg.target.pg_id, expected_pg_id);
        EXPECT_EQ(by_pg.target.store_id, leader.store_id);
        EXPECT_EQ(by_pg.target.raft_id, leader.raft_id);
        EXPECT_EQ(by_pg.target.data_endpoint, leader.data_endpoint);
        EXPECT_EQ(by_pg.target.term, 5U);
        EXPECT_EQ(by_pg.target.map_epoch, kMapEpoch);
    }

    TEST(PgRouteResolverTest, ReturnsNoLeaderWithoutFakingMembers)
    {
        const auto layout = MakeLayout();
        auto directory = std::make_shared<PgDirectory>(layout);
        RunningMonitor monitor(MakeRegistry(), directory);
        auto &client = monitor.client();

        const auto no_report =
            viewdemo::ResolveRouteByPgId(client, kClusterId, 0);
        EXPECT_EQ(no_report.status, viewdemo::PgResolveStatus::kNoLeader);
        EXPECT_FALSE(no_report.ok());
        EXPECT_TRUE(no_report.target.store_id.empty());

        ASSERT_EQ(directory->Report(MakeReport(layout, 0, 0, "inc-a", 1,
                                               PgGroupRole::kFollower, 2)),
                  PgReportStatus::kAccepted);
        ASSERT_EQ(directory->Report(MakeReport(layout, 0, 1, "inc-a", 1,
                                               PgGroupRole::kCandidate, 3)),
                  PgReportStatus::kAccepted);

        const auto only_non_leaders =
            viewdemo::ResolveRouteByPgId(client, kClusterId, 0);
        EXPECT_EQ(only_non_leaders.status,
                  viewdemo::PgResolveStatus::kNoLeader);
        EXPECT_TRUE(only_non_leaders.target.store_id.empty());
        EXPECT_EQ(only_non_leaders.target.members.size(), kReplicaCount);
    }

    TEST(PgRouteResolverTest, UnknownPgReturnsNotFound)
    {
        const auto layout = MakeLayout();
        auto directory = std::make_shared<PgDirectory>(layout);
        RunningMonitor monitor(MakeRegistry(), directory);
        auto &client = monitor.client();

        const auto unknown =
            viewdemo::ResolveRouteByPgId(client, kClusterId, kPgCount);
        EXPECT_EQ(unknown.status, viewdemo::PgResolveStatus::kNotFound);
        EXPECT_TRUE(unknown.target.store_id.empty());
    }

    TEST(PgRouteResolverTest, StoppedMonitorReturnsTransportError)
    {
        const auto layout = MakeLayout();
        auto directory = std::make_shared<PgDirectory>(layout);
        RunningMonitor monitor(MakeRegistry(), directory);
        monitor.Stop();

        const auto result =
            viewdemo::ResolveRouteByPgId(monitor.client(), kClusterId, 0);
        EXPECT_EQ(result.status, viewdemo::PgResolveStatus::kTransportError);
    }

    TEST(PgRouteResolverTest, InvalidResponsesMapToInvalidResponse)
    {
        FakeRouteService fake;
        grpc::ServerBuilder builder;
        int selected_port = 0;
        builder.AddListeningPort("127.0.0.1:0",
                                 grpc::InsecureServerCredentials(),
                                 &selected_port);
        builder.RegisterService(&fake);
        auto server = builder.BuildAndStart();
        ASSERT_NE(server, nullptr);
        ASSERT_GT(selected_port, 0);

        const std::string endpoint =
            "127.0.0.1:" + std::to_string(selected_port);
        auto channel =
            grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
        ViewNodeClient client(
            std::move(channel), endpoint,
            viewdemo::ViewNodeClientConfig{
                .discovery_timeout = std::chrono::milliseconds(1000),
                .wait_for_ready = true});

        // 空成员表。
        fake.response = view::GetPGRouteResponse{};
        fake.response.mutable_summary()->set_code(
            view::VIEW_NODE_STATUS_CODE_OK);
        EXPECT_EQ(viewdemo::ResolveRouteByPgId(client, kClusterId, 0).status,
                  viewdemo::PgResolveStatus::kInvalidResponse);

        // Leader hint 不在成员表。
        auto &response = fake.response;
        response.set_map_epoch(kMapEpoch);
        auto *member = response.add_members();
        member->set_store_id("store-0");
        member->set_raft_id(1);
        member->set_data_endpoint("127.0.0.1:11000");
        member->set_raft_address("127.0.0.1:20000");
        auto *hint = response.mutable_leader_hint();
        hint->set_store_id("store-9");
        hint->set_raft_id(99);
        hint->set_observed_term(5);
        EXPECT_EQ(viewdemo::ResolveRouteByPgId(client, kClusterId, 0).status,
                  viewdemo::PgResolveStatus::kInvalidResponse);

        // 非法 layout 与非法 ChunkID 不发起 RPC。
        PgLayoutInfo invalid_layout;
        invalid_layout.pg_count = 0;
        invalid_layout.hash_version = clusterdemo::kPgHashVersionV1;
        EXPECT_EQ(viewdemo::ResolveRouteByChunkId(client, kClusterId, "objA~1~0",
                                                  invalid_layout).status,
                  viewdemo::PgResolveStatus::kInvalidResponse);

        PgLayoutInfo valid_layout;
        valid_layout.cluster_id = kClusterId;
        valid_layout.pg_count = kPgCount;
        valid_layout.hash_version = clusterdemo::kPgHashVersionV1;
        EXPECT_EQ(viewdemo::ResolveRouteByChunkId(client, kClusterId, "",
                                                  valid_layout).status,
                  viewdemo::PgResolveStatus::kInvalidResponse);

        server->Shutdown();
        server->Wait();
    }

    TEST(PgRouteResolverTest, UnsupportedMonitorMapsToInvalidResponse)
    {
        RunningMonitor monitor(MakeRegistry(), nullptr);
        EXPECT_EQ(
            viewdemo::ResolveRouteByPgId(monitor.client(), kClusterId, 0).status,
            viewdemo::PgResolveStatus::kInvalidResponse);
    }

    // ---------------- Boundary guard tests ----------------

    TEST(BoundaryGuardTest, RaftCoreStaysFreeOfMonitorAndPgSymbols)
    {
        const std::filesystem::path root(RAFT_SOURCE_ROOT);
        ASSERT_TRUE(std::filesystem::is_directory(root / "modules" / "raft"));

        const std::vector<std::string> forbidden = {
            "PgLayout", "PgDirectory", "PgGroupHost", "pg_count"};
        std::size_t scanned = 0;
        for (const auto &entry : std::filesystem::recursive_directory_iterator(
                 root / "modules" / "raft"))
        {
            if (!entry.is_regular_file())
            {
                continue;
            }
            const auto extension = entry.path().extension();
            if (extension != ".h" && extension != ".cpp")
            {
                continue;
            }
            ++scanned;
            const auto content = ReadTextFile(entry.path());
            for (const auto &symbol : forbidden)
            {
                EXPECT_EQ(content.find(symbol), std::string::npos)
                    << entry.path().string() << " contains " << symbol;
            }
        }
        EXPECT_GT(scanned, 10U);
    }

    TEST(BoundaryGuardTest, RaftCoreLinksOnlyConsensusProto)
    {
        const std::filesystem::path root(RAFT_SOURCE_ROOT);
        const std::string cmake = ReadTextFile(root / "CMakeLists.txt");
        const std::size_t begin =
            cmake.find("target_link_libraries(raft_core");
        ASSERT_NE(begin, std::string::npos);
        const std::size_t end = cmake.find(')', begin);
        ASSERT_NE(end, std::string::npos);
        const std::string block = cmake.substr(begin, end - begin);
        EXPECT_NE(block.find("raft_proto"), std::string::npos);
        for (const std::string &banned :
             {"view_proto", "metadata_proto", "storage_node_proto",
              "raft_metadata_app", "storage_modules"})
        {
            EXPECT_EQ(block.find(banned), std::string::npos)
                << "raft_core must not link " << banned;
        }
    }
} // namespace
