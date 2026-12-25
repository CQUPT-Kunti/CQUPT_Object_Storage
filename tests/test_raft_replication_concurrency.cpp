#include <gtest/gtest.h>

#include <grpcpp/grpcpp.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "raft.grpc.pb.h"
#include "raft/common/command.h"
#include "raft/common/config.h"
#include "raft/common/log_entry.h"
#include "raft/core/raft_node.h"
#include "raft/state_machine/state_machine_interface.h"
#include "raft/storage/raft_storage.h"

namespace raftdemo
{
  namespace
  {
    using namespace std::chrono_literals;

    int ReserveLoopbackPort()
    {
      const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
      if (fd < 0)
      {
        return 0;
      }
      sockaddr_in addr{};
      addr.sin_family = AF_INET;
      addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
      addr.sin_port = 0;
      if (::bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0)
      {
        ::close(fd);
        return 0;
      }
      socklen_t len = sizeof(addr);
      if (::getsockname(fd, reinterpret_cast<sockaddr *>(&addr), &len) != 0)
      {
        ::close(fd);
        return 0;
      }
      const int port = ntohs(addr.sin_port);
      ::close(fd);
      return port;
    }

    std::string LoopbackAddress(int port)
    {
      return "127.0.0.1:" + std::to_string(port);
    }

    std::string MakeTempDir(const std::string &name)
    {
      static std::atomic<std::uint64_t> seq{0};
      const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
      const auto dir = std::filesystem::temp_directory_path() /
                       ("cqupt_phase4_" + name + "_" + std::to_string(stamp) + "_" +
                        std::to_string(seq.fetch_add(1)));
      std::error_code ec;
      std::filesystem::remove_all(dir, ec);
      std::filesystem::create_directories(dir, ec);
      return dir.string();
    }

    template <typename Predicate>
    bool WaitUntil(Predicate predicate, std::chrono::milliseconds timeout)
    {
      const auto deadline = std::chrono::steady_clock::now() + timeout;
      while (std::chrono::steady_clock::now() < deadline)
      {
        if (predicate())
        {
          return true;
        }
        std::this_thread::sleep_for(10ms);
      }
      return predicate();
    }

    std::vector<std::uint8_t> Bytes(const std::string &text)
    {
      return std::vector<std::uint8_t>(text.begin(), text.end());
    }

    class RecordingStateMachine final : public IStateMachine
    {
    public:
      ApplyResult Apply(std::uint64_t index, std::uint64_t term,
                        std::span<const std::uint8_t> payload) override
      {
        std::lock_guard<std::mutex> lk(mu_);
        applied_indexes_.push_back(index);
        applied_terms_.push_back(term);
        payloads_.emplace_back(payload.begin(), payload.end());
        return {true, "ok"};
      }

      void OnInternalEntryApplied(std::uint64_t index, std::uint64_t /*term*/) override
      {
        std::lock_guard<std::mutex> lk(mu_);
        internal_indexes_.push_back(index);
      }

      SnapshotResult SaveSnapshot(const std::string & /*file_path*/) const override
      {
        return {SnapshotStatus::kOk, "ok"};
      }

      SnapshotResult LoadSnapshot(const std::string & /*file_path*/) override
      {
        return {SnapshotStatus::kOk, "ok"};
      }

      std::vector<std::uint64_t> AppliedIndexes() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return applied_indexes_;
      }

      std::vector<std::uint64_t> InternalIndexes() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return internal_indexes_;
      }

      std::vector<std::vector<std::uint8_t>> Payloads() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return payloads_;
      }

    private:
      mutable std::mutex mu_;
      std::vector<std::uint64_t> applied_indexes_;
      std::vector<std::uint64_t> applied_terms_;
      std::vector<std::vector<std::uint8_t>> payloads_;
      std::vector<std::uint64_t> internal_indexes_;
    };

    class FakePeerService final : public raft::RaftService::Service
    {
    public:
      enum class AppendMode
      {
        kSuccess,
        kStaleTermSuccess,
        kOversizedSuccess,
      };

      struct RecordedRequest
      {
        std::uint64_t term{0};
        std::uint64_t prev_log_index{0};
        std::uint64_t prev_log_term{0};
        std::uint64_t leader_commit{0};
        std::size_t entry_count{0};
        std::size_t payload_bytes{0};
        std::vector<std::uint64_t> entry_indexes;
      };

      grpc::Status RequestVote(grpc::ServerContext * /*context*/,
                               const raft::VoteRequest *request,
                               raft::VoteResponse *response) override
      {
        response->set_term(request->term());
        response->set_vote_granted(grant_votes_.load());
        return grpc::Status::OK;
      }

      grpc::Status AppendEntries(grpc::ServerContext * /*context*/,
                                 const raft::AppendEntriesRequest *request,
                                 raft::AppendEntriesResponse *response) override
      {
        RecordedRequest recorded;
        recorded.term = request->term();
        recorded.prev_log_index = request->prev_log_index();
        recorded.prev_log_term = request->prev_log_term();
        recorded.leader_commit = request->leader_commit();
        recorded.entry_count = static_cast<std::size_t>(request->entries_size());
        for (int i = 0; i < request->entries_size(); ++i)
        {
          recorded.payload_bytes += request->entries(i).payload().size();
          recorded.entry_indexes.push_back(request->entries(i).index());
        }
        {
          std::lock_guard<std::mutex> lk(mu_);
          requests_.push_back(recorded);
        }

        const int delay_ms = append_delay_ms_.load();
        if (delay_ms > 0)
        {
          const auto wake = std::chrono::steady_clock::now() +
                            std::chrono::milliseconds(delay_ms);
          while (!stopping_.load() && std::chrono::steady_clock::now() < wake)
          {
            std::this_thread::sleep_for(10ms);
          }
        }
        if (stopping_.load())
        {
          return grpc::Status(grpc::StatusCode::UNAVAILABLE, "stopping");
        }

        std::function<void(const raft::AppendEntriesRequest &,
                           raft::AppendEntriesResponse *)>
            handler;
        {
          std::lock_guard<std::mutex> lk(mu_);
          handler = custom_handler_;
        }
        if (handler)
        {
          handler(*request, response);
          return grpc::Status::OK;
        }

        const AppendMode mode = append_mode_.load();
        response->set_term(request->term());
        if (mode == AppendMode::kStaleTermSuccess)
        {
          response->set_term(request->term() > 0 ? request->term() - 1 : 0);
          response->set_success(true);
          response->set_match_index(999999);
          response->set_last_log_index(999999);
          return grpc::Status::OK;
        }
        if (mode == AppendMode::kOversizedSuccess)
        {
          response->set_success(true);
          response->set_match_index(999999);
          response->set_last_log_index(999999);
          return grpc::Status::OK;
        }

        const std::uint64_t match_index =
            request->entries_size() > 0
                ? request->entries(request->entries_size() - 1).index()
                : request->prev_log_index();
        response->set_success(true);
        response->set_match_index(match_index);
        response->set_last_log_index(match_index);
        return grpc::Status::OK;
      }

      grpc::Status InstallSnapshot(grpc::ServerContext * /*context*/,
                                   const raft::InstallSnapshotRequest *request,
                                   raft::InstallSnapshotResponse *response) override
      {
        response->set_term(request->term());
        response->set_success(false);
        response->set_message("not supported in fake peer");
        return grpc::Status::OK;
      }

      void SetAppendMode(AppendMode mode)
      {
        append_mode_.store(mode);
      }

      void SetAppendDelayMs(int delay_ms)
      {
        append_delay_ms_.store(delay_ms);
      }

      void SetCustomHandler(std::function<void(const raft::AppendEntriesRequest &,
                                               raft::AppendEntriesResponse *)>
                                handler)
      {
        std::lock_guard<std::mutex> lk(mu_);
        custom_handler_ = std::move(handler);
      }

      std::vector<RecordedRequest> Requests() const
      {
        std::lock_guard<std::mutex> lk(mu_);
        return requests_;
      }

      void MarkStopping()
      {
        stopping_.store(true);
      }

    private:
      std::atomic<bool> grant_votes_{true};
      std::atomic<AppendMode> append_mode_{AppendMode::kSuccess};
      std::atomic<int> append_delay_ms_{0};
      std::atomic<bool> stopping_{false};
      mutable std::mutex mu_;
      std::vector<RecordedRequest> requests_;
      std::function<void(const raft::AppendEntriesRequest &,
                         raft::AppendEntriesResponse *)>
          custom_handler_;
    };

    struct FakePeerServer
    {
      FakePeerService service;
      std::unique_ptr<grpc::Server> server;
      int port{0};

      bool Start()
      {
        grpc::ServerBuilder builder;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&service);
        server = builder.BuildAndStart();
        return server != nullptr && port != 0;
      }

      void Stop()
      {
        service.MarkStopping();
        if (server)
        {
          server->Shutdown();
          server.reset();
        }
      }
    };

    struct NodeHandle
    {
      std::shared_ptr<RaftNode> node;
      std::string data_dir;
      int port{0};
    };

    class Phase4ReplicationTest : public ::testing::Test
    {
    protected:
      void TearDown() override
      {
        for (auto it = nodes_.rbegin(); it != nodes_.rend(); ++it)
        {
          if (it->node)
          {
            it->node->Stop();
            it->node.reset();
          }
        }
        nodes_.clear();
        for (const auto &dir : dirs_)
        {
          std::error_code ec;
          std::filesystem::remove_all(dir, ec);
        }
        dirs_.clear();
        for (auto it = servers_.rbegin(); it != servers_.rend(); ++it)
        {
          (*it)->Stop();
        }
        servers_.clear();
      }

      FakePeerServer *StartFakePeer()
      {
        servers_.push_back(std::make_unique<FakePeerServer>());
        FakePeerServer *server = servers_.back().get();
        EXPECT_TRUE(server->Start());
        return server;
      }

      NodeHandle StartNode(const std::string &name,
                           int node_id,
                           std::vector<PeerConfig> peers,
                           RaftLimits limits,
                           std::unique_ptr<IStateMachine> state_machine,
                           std::chrono::milliseconds election_min = 300ms,
                           std::chrono::milliseconds election_max = 600ms,
                           std::chrono::milliseconds heartbeat_interval = 60ms,
                           std::chrono::milliseconds rpc_deadline = 250ms,
                           int explicit_port = 0)
      {
        const int port = explicit_port != 0 ? explicit_port : ReserveLoopbackPort();
        EXPECT_NE(port, 0);
        NodeHandle handle;
        handle.port = port;
        handle.data_dir = MakeTempDir(name);
        dirs_.push_back(handle.data_dir);

        NodeConfig config;
        config.node_id = node_id;
        config.address = LoopbackAddress(port);
        config.peers = std::move(peers);
        config.election_timeout_min = election_min;
        config.election_timeout_max = election_max;
        config.heartbeat_interval = heartbeat_interval;
        config.rpc_deadline = rpc_deadline;
        config.data_dir = handle.data_dir;
        config.limits = limits;

        snapshotConfig snapshot_config;
        snapshot_config.enabled = false;
        snapshot_config.load_on_startup = false;
        snapshot_config.snapshot_dir = handle.data_dir + "/snapshot";

        handle.node = std::make_shared<RaftNode>(
            std::move(config), std::move(snapshot_config), std::move(state_machine));
        handle.node->Start();
        nodes_.push_back(handle);
        return handle;
      }

      NodeHandle StartNodeWithExistingDir(const std::string &dir,
                                          int node_id,
                                          std::vector<PeerConfig> peers,
                                          RaftLimits limits,
                                          std::unique_ptr<IStateMachine> state_machine,
                                          std::chrono::milliseconds election_min = 200ms,
                                          std::chrono::milliseconds election_max = 350ms,
                                          std::chrono::milliseconds heartbeat_interval = 50ms,
                                          std::chrono::milliseconds rpc_deadline = 250ms)
      {
        const int port = ReserveLoopbackPort();
        EXPECT_NE(port, 0);
        NodeHandle handle;
        handle.data_dir = dir;

        NodeConfig config;
        config.node_id = node_id;
        config.address = LoopbackAddress(port);
        config.peers = std::move(peers);
        config.election_timeout_min = election_min;
        config.election_timeout_max = election_max;
        config.heartbeat_interval = heartbeat_interval;
        config.rpc_deadline = rpc_deadline;
        config.data_dir = handle.data_dir;
        config.limits = limits;

        snapshotConfig snapshot_config;
        snapshot_config.enabled = false;
        snapshot_config.load_on_startup = false;
        snapshot_config.snapshot_dir = handle.data_dir + "/snapshot";

        handle.node = std::make_shared<RaftNode>(
            std::move(config), std::move(snapshot_config), std::move(state_machine));
        handle.node->Start();
        nodes_.push_back(handle);
        return handle;
      }

      std::vector<NodeHandle> nodes_;
      std::vector<std::string> dirs_;
      std::vector<std::unique_ptr<FakePeerServer>> servers_;
    };

    Command MakeCommand(const std::string &payload)
    {
      Command command;
      command.payload = Bytes(payload);
      return command;
    }

    TEST_F(Phase4ReplicationTest, SlowFollowerDoesNotBlockFastFollower)
    {
      FakePeerServer *slow_peer = StartFakePeer();
      slow_peer->service.SetAppendDelayMs(1000);

      const int leader_port = ReserveLoopbackPort();
      const int fast_port = ReserveLoopbackPort();
      ASSERT_NE(leader_port, 0);
      ASSERT_NE(fast_port, 0);

      // 真实 Follower（快速响应）与一个故意慢 1s 的假 Peer 同时存在；
      // 配置里把慢 Peer 放在前面，验证并行复制不会让慢 Peer 阻塞 Propose。
      auto fast_sm = std::make_unique<RecordingStateMachine>();
      NodeHandle fast = StartNode("slow_fast_follower", 2,
                                  {PeerConfig{1, LoopbackAddress(leader_port)}},
                                  RaftLimits{}, std::move(fast_sm), 1500ms, 1800ms,
                                  100ms, 500ms, fast_port);
      (void)fast;

      auto leader_sm = std::make_unique<RecordingStateMachine>();
      NodeHandle leader = StartNode(
          "slow_leader", 1,
          {PeerConfig{3, LoopbackAddress(slow_peer->port)},
           PeerConfig{2, LoopbackAddress(fast_port)}},
          RaftLimits{}, std::move(leader_sm), 200ms, 350ms, 60ms, 500ms,
          leader_port);
      auto real_leader = leader.node;

      ASSERT_TRUE(WaitUntil(
          [&real_leader]()
          {
            const auto status = real_leader->GetStatusSnapshot();
            return status.role == "Leader" && status.commit_index >= 1;
          },
          5s));

      const auto start = std::chrono::steady_clock::now();
      const ProposeResult result = real_leader->Propose(MakeCommand("fast-path"));
      const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - start);
      EXPECT_EQ(result.status, ProposeStatus::kOk) << result.message;
      EXPECT_LT(elapsed.count(), 300)
          << "slow follower blocked fast follower/propose, elapsed_ms=" << elapsed.count();
    }

    TEST_F(Phase4ReplicationTest, InflightEntryWindowBoundsAppendEntriesBatch)
    {
      FakePeerServer *peer = StartFakePeer();
      RaftLimits limits;
      limits.max_inflight_entries = 2;
      limits.max_append_entries_count = 64;
      limits.max_append_entries_bytes = 1024 * 1024;
      limits.max_inflight_bytes = 1024 * 1024;
      auto sm = std::make_unique<RecordingStateMachine>();
      NodeHandle leader = StartNode("window_entries", 1,
                                    {PeerConfig{2, LoopbackAddress(peer->port)}},
                                    limits, std::move(sm), 200ms, 350ms, 60ms, 300ms);

      ASSERT_TRUE(WaitUntil(
          [&leader]()
          {
            const auto status = leader.node->GetStatusSnapshot();
            return status.role == "Leader" && status.commit_index >= 1;
          },
          4s));

      for (int i = 0; i < 5; ++i)
      {
        const ProposeResult result =
            leader.node->Propose(MakeCommand("entry-" + std::to_string(i)));
        ASSERT_EQ(result.status, ProposeStatus::kOk) << result.message;
      }

      const auto requests = peer->service.Requests();
      ASSERT_FALSE(requests.empty());
      std::vector<std::uint64_t> received_indexes;
      for (const auto &request : requests)
      {
        EXPECT_LE(request.entry_count, 2U);
        for (const auto index : request.entry_indexes)
        {
          received_indexes.push_back(index);
        }
      }
      // 1 条 leader no-op + 5 条业务日志，按索引连续送达。
      ASSERT_EQ(received_indexes.size(), 6U);
      for (std::size_t i = 0; i < received_indexes.size(); ++i)
      {
        EXPECT_EQ(received_indexes[i], i + 1);
      }
    }

    TEST_F(Phase4ReplicationTest, InflightByteWindowBoundsAppendEntriesBatch)
    {
      FakePeerServer *peer = StartFakePeer();
      RaftLimits limits;
      limits.max_inflight_entries = 256;
      limits.max_append_entries_count = 256;
      limits.max_append_entries_bytes = 1024 * 1024;
      limits.max_inflight_bytes = 250;
      auto sm = std::make_unique<RecordingStateMachine>();
      NodeHandle leader = StartNode("window_bytes", 1,
                                    {PeerConfig{2, LoopbackAddress(peer->port)}},
                                    limits, std::move(sm), 200ms, 350ms, 60ms, 300ms);

      ASSERT_TRUE(WaitUntil(
          [&leader]()
          {
            const auto status = leader.node->GetStatusSnapshot();
            return status.role == "Leader" && status.commit_index >= 1;
          },
          4s));

      const std::string payload(100, 'x');
      for (int i = 0; i < 4; ++i)
      {
        const ProposeResult result = leader.node->Propose(MakeCommand(payload));
        ASSERT_EQ(result.status, ProposeStatus::kOk) << result.message;
      }

      const auto requests = peer->service.Requests();
      ASSERT_FALSE(requests.empty());
      for (const auto &request : requests)
      {
        if (request.entry_count > 1)
        {
          EXPECT_LE(request.payload_bytes, 250U);
        }
        EXPECT_LT(request.entry_count, 4U);
      }
    }

    TEST_F(Phase4ReplicationTest, StaleTermAndOversizedResponsesDoNotAdvanceCommit)
    {
      FakePeerServer *peer = StartFakePeer();
      RaftLimits limits;
      limits.max_append_entries_count = 64;
      auto sm = std::make_unique<RecordingStateMachine>();
      RecordingStateMachine *sm_raw = sm.get();
      NodeHandle leader = StartNode("stale_resp", 1,
                                    {PeerConfig{2, LoopbackAddress(peer->port)}},
                                    limits, std::move(sm), 150ms, 250ms, 40ms, 40ms);

      ASSERT_TRUE(WaitUntil(
          [&leader]()
          {
            const auto status = leader.node->GetStatusSnapshot();
            return status.role == "Leader" && status.commit_index >= 1;
          },
          4s));
      const std::uint64_t committed_before = leader.node->GetStatusSnapshot().commit_index;
      const std::size_t applied_before = sm_raw->AppliedIndexes().size();

      // 旧 Term 响应即使 success/match 都很大，也必须被忽略。
      peer->service.SetAppendMode(FakePeerService::AppendMode::kStaleTermSuccess);
      const ProposeResult stale_result = leader.node->Propose(MakeCommand("stale-entry"));
      EXPECT_EQ(stale_result.status, ProposeStatus::kTimeout) << stale_result.message;
      const auto after_stale = leader.node->GetStatusSnapshot();
      EXPECT_EQ(after_stale.commit_index, committed_before);
      EXPECT_EQ(sm_raw->AppliedIndexes().size(), applied_before);

      // 响应声称的 match_index 越过实际发送范围时，只能按实际发送尾部推进。
      peer->service.SetAppendMode(FakePeerService::AppendMode::kOversizedSuccess);
      const ProposeResult ok_result = leader.node->Propose(MakeCommand("valid-entry"));
      EXPECT_EQ(ok_result.status, ProposeStatus::kOk) << ok_result.message;
      const auto after_ok = leader.node->GetStatusSnapshot();
      EXPECT_LE(after_ok.commit_index, after_ok.last_log_index);
      EXPECT_EQ(after_ok.commit_index, after_ok.last_log_index);
      ASSERT_FALSE(after_ok.peers.empty());
      EXPECT_LE(after_ok.peers.front().next_index, after_ok.last_log_index + 1);

      const auto applied = sm_raw->AppliedIndexes();
      ASSERT_EQ(applied.size(), 2U);
      EXPECT_EQ(applied[0], 2U);
      EXPECT_EQ(applied[1], 3U);
    }

    TEST_F(Phase4ReplicationTest, FollowerRejectsGapOldTermAndCommittedConflict)
    {
      auto sm = std::make_unique<RecordingStateMachine>();
      RecordingStateMachine *sm_raw = sm.get();
      NodeHandle follower = StartNode("follower_guard", 2, {}, RaftLimits{},
                                      std::move(sm), 5000ms, 6000ms, 200ms, 300ms);

      auto make_entry = [](std::uint64_t index, std::uint64_t term,
                           const std::string &payload)
      {
        raft::LogEntry entry;
        entry.set_index(index);
        entry.set_term(term);
        entry.set_encoding_version(kLogEntryEncodingVersion);
        entry.set_entry_type(static_cast<std::uint32_t>(LogEntryType::kBusiness));
        entry.set_payload(payload);
        return entry;
      };

      auto make_request = [](std::uint64_t term, int leader_id,
                             std::uint64_t prev_index, std::uint64_t prev_term,
                             std::vector<raft::LogEntry> entries,
                             std::uint64_t leader_commit)
      {
        raft::AppendEntriesRequest request;
        request.set_term(term);
        request.set_leader_id(leader_id);
        request.set_prev_log_index(prev_index);
        request.set_prev_log_term(prev_term);
        request.set_leader_commit(leader_commit);
        for (auto &entry : entries)
        {
          *request.add_entries() = std::move(entry);
        }
        return request;
      };

      raft::AppendEntriesResponse response;
      raft::AppendEntriesRequest initial = make_request(
          1, 1, 0, 0,
          {make_entry(1, 1, "a"), make_entry(2, 1, "b"), make_entry(3, 1, "c")}, 3);
      follower.node->OnAppendEntries(initial, &response);
      EXPECT_EQ(response.term(), 1U);
      EXPECT_TRUE(response.success());
      EXPECT_EQ(response.match_index(), 3U);
      EXPECT_EQ(follower.node->GetStatusSnapshot().commit_index, 3U);
      EXPECT_EQ(sm_raw->AppliedIndexes(), (std::vector<std::uint64_t>{1, 2, 3}));

      // 重复请求必须幂等：不重复 Apply。
      response = raft::AppendEntriesResponse();
      follower.node->OnAppendEntries(initial, &response);
      EXPECT_TRUE(response.success());
      EXPECT_EQ(sm_raw->AppliedIndexes(), (std::vector<std::uint64_t>{1, 2, 3}));

      // 乱序/带洞请求整批拒绝，不允许部分写入。
      raft::AppendEntriesResponse gap_response;
      raft::AppendEntriesRequest gap = make_request(
          1, 1, 3, 1, {make_entry(5, 1, "e")}, 5);
      follower.node->OnAppendEntries(gap, &gap_response);
      EXPECT_FALSE(gap_response.success());
      EXPECT_EQ(follower.node->GetStatusSnapshot().last_log_index, 3U);
      EXPECT_EQ(sm_raw->AppliedIndexes(), (std::vector<std::uint64_t>{1, 2, 3}));

      // 正常续写且推进 commit：Apply 严格递增无空洞。
      response = raft::AppendEntriesResponse();
      raft::AppendEntriesRequest extend = make_request(
          1, 1, 3, 1, {make_entry(4, 1, "d"), make_entry(5, 1, "e")}, 5);
      follower.node->OnAppendEntries(extend, &response);
      EXPECT_TRUE(response.success());
      EXPECT_EQ(sm_raw->AppliedIndexes(), (std::vector<std::uint64_t>{1, 2, 3, 4, 5}));

      // 旧 Term 请求被拒绝。
      raft::AppendEntriesResponse old_term_response;
      raft::AppendEntriesRequest old_term =
          make_request(0, 1, 5, 1, {}, 5);
      follower.node->OnAppendEntries(old_term, &old_term_response);
      EXPECT_FALSE(old_term_response.success());
      EXPECT_EQ(old_term_response.term(), 1U);

      // 不允许覆盖已提交日志（index <= commit_index_ 的冲突条目）。
      raft::AppendEntriesResponse conflict_response;
      raft::AppendEntriesRequest committed_conflict = make_request(
          1, 1, 2, 1, {make_entry(3, 9, "BAD")}, 5);
      follower.node->OnAppendEntries(committed_conflict, &conflict_response);
      EXPECT_FALSE(conflict_response.success());
      EXPECT_EQ(follower.node->GetStatusSnapshot().last_log_index, 5U);
      EXPECT_EQ(sm_raw->AppliedIndexes(), (std::vector<std::uint64_t>{1, 2, 3, 4, 5}));

      // leader_commit 回退不能降低本地 commit_index。
      raft::AppendEntriesResponse heartbeat_response;
      raft::AppendEntriesRequest heartbeat = make_request(1, 1, 5, 1, {}, 2);
      follower.node->OnAppendEntries(heartbeat, &heartbeat_response);
      EXPECT_TRUE(heartbeat_response.success());
      EXPECT_EQ(follower.node->GetStatusSnapshot().commit_index, 5U);
    }

    TEST_F(Phase4ReplicationTest, OnlyCurrentTermEntryAdvancesCommit)
    {
      FakePeerServer *peer = StartFakePeer();
      const std::string dir = MakeTempDir("only_current_term");
      dirs_.push_back(dir);

      RaftLimits limits;
      limits.max_append_entries_count = 64;
      {
        auto storage = CreateFileRaftStorage(dir, limits.wal_segment_bytes);
        RaftStorageError error;
        ASSERT_TRUE(storage->SaveHardState(RaftHardState{2, -1, 0}, &error))
            << FormatRaftStorageError(error);
        std::vector<LogEntry> old_entries;
        LogEntry e1;
        e1.index = 1;
        e1.term = 1;
        e1.entry_type = LogEntryType::kBusiness;
        e1.encoding_version = kLogEntryEncodingVersion;
        e1.payload = Bytes("old-1");
        LogEntry e2;
        e2.index = 2;
        e2.term = 1;
        e2.entry_type = LogEntryType::kBusiness;
        e2.encoding_version = kLogEntryEncodingVersion;
        e2.payload = Bytes("old-2");
        old_entries.push_back(e1);
        old_entries.push_back(e2);
        ASSERT_TRUE(storage->Append(old_entries, &error)) << FormatRaftStorageError(error);
        ASSERT_TRUE(storage->SyncThrough(2, &error)) << FormatRaftStorageError(error);
      }

      std::mutex script_mu;
      std::condition_variable script_cv;
      int append_calls = 0;
      bool second_arrived = false;
      bool release_second = false;
      peer->service.SetCustomHandler(
          [&](const raft::AppendEntriesRequest &request,
              raft::AppendEntriesResponse *response)
          {
            response->set_term(request.term());
            response->set_success(true);
            std::unique_lock<std::mutex> lk(script_mu);
            const int call = append_calls++;
            if (call == 0)
            {
              // 只确认 prev_log_index=2（旧 Term 条目），不确认当前 Term 的 index 3。
              response->set_match_index(request.prev_log_index());
              response->set_last_log_index(request.prev_log_index());
              return;
            }
            if (call == 1)
            {
              second_arrived = true;
              script_cv.notify_all();
              script_cv.wait_for(lk, 3s, [&]() { return release_second; });
            }
            response->set_match_index(request.prev_log_index() +
                                      static_cast<std::uint64_t>(request.entries_size()));
            response->set_last_log_index(request.prev_log_index() +
                                         static_cast<std::uint64_t>(request.entries_size()));
          });

      auto sm = std::make_unique<RecordingStateMachine>();
      RecordingStateMachine *sm_raw = sm.get();
      NodeHandle leader = StartNodeWithExistingDir(
          dir, 1, {PeerConfig{2, LoopbackAddress(peer->port)}}, limits,
          std::move(sm), 150ms, 250ms, 50ms, 300ms);

      ASSERT_TRUE(WaitUntil([&]()
                            {
                              std::lock_guard<std::mutex> lk(script_mu);
                              return second_arrived;
                            },
                            4s));

      // 此时 Leader 只把副本推进到旧 Term 的 index 2，不能直接提交旧 Term 条目。
      std::this_thread::sleep_for(80ms);
      const auto status_before = leader.node->GetStatusSnapshot();
      EXPECT_EQ(status_before.commit_index, 0U);
      EXPECT_EQ(status_before.last_applied, 0U);
      EXPECT_TRUE(sm_raw->AppliedIndexes().empty());

      {
        std::lock_guard<std::mutex> lk(script_mu);
        release_second = true;
      }
      script_cv.notify_all();

      ASSERT_TRUE(WaitUntil([&]()
                            {
                              const auto status = leader.node->GetStatusSnapshot();
                              return status.commit_index >= 3 &&
                                     status.last_applied >= 3;
                            },
                            4s));
      // 旧 Term 条目 1、2 被当前 Term 的 no-op(index 3) 间接提交，按顺序 Apply。
      EXPECT_EQ(sm_raw->AppliedIndexes(), (std::vector<std::uint64_t>{1, 2}));
      const auto internal = sm_raw->InternalIndexes();
      ASSERT_FALSE(internal.empty());
      EXPECT_EQ(internal.front(), 3U);
      leader.node->Stop();
    }

    TEST_F(Phase4ReplicationTest, ConcurrentProposeAppliesStrictlyInOrder)
    {
      FakePeerServer *peer = StartFakePeer();
      RaftLimits limits;
      limits.max_append_entries_count = 64;
      auto sm = std::make_unique<RecordingStateMachine>();
      RecordingStateMachine *sm_raw = sm.get();
      NodeHandle leader = StartNode("apply_order", 1,
                                    {PeerConfig{2, LoopbackAddress(peer->port)}},
                                    limits, std::move(sm), 200ms, 350ms, 60ms, 300ms);

      ASSERT_TRUE(WaitUntil(
          [&leader]()
          {
            const auto status = leader.node->GetStatusSnapshot();
            return status.role == "Leader" && status.commit_index >= 1;
          },
          4s));

      constexpr int kThreads = 4;
      constexpr int kPerThread = 5;
      std::atomic<int> failures{0};
      std::vector<std::thread> threads;
      threads.reserve(kThreads);
      for (int t = 0; t < kThreads; ++t)
      {
        threads.emplace_back([&, t]()
                             {
          for (int i = 0; i < kPerThread; ++i) {
            const ProposeResult result = leader.node->Propose(
                MakeCommand("t" + std::to_string(t) + "-" + std::to_string(i)));
            if (result.status != ProposeStatus::kOk) {
              failures.fetch_add(1);
            }
          } });
      }
      for (auto &thread : threads)
      {
        thread.join();
      }
      EXPECT_EQ(failures.load(), 0);

      ASSERT_TRUE(WaitUntil([&]()
                            {
                              return leader.node->GetStatusSnapshot().last_applied >=
                                     1 + kThreads * kPerThread;
                            },
                            4s));

      const auto applied = sm_raw->AppliedIndexes();
      ASSERT_EQ(applied.size(), static_cast<std::size_t>(kThreads * kPerThread));
      for (std::size_t i = 0; i < applied.size(); ++i)
      {
        EXPECT_EQ(applied[i], i + 2);
      }
      const auto internal = sm_raw->InternalIndexes();
      ASSERT_FALSE(internal.empty());
      EXPECT_EQ(internal.front(), 1U);
    }

  } // namespace
} // namespace raftdemo
