#include "rdma/rdma_transport.h"

#include "rdma/rdma_transport_backend.h"

#include <arpa/inet.h>
#include <ifaddrs.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <infiniband/verbs.h>
#include <rdma/rdma_cma.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace rdma
{
    namespace
    {
        constexpr int kMaxSendWr = 256;
        constexpr int kMaxRecvWr = 64;
        constexpr int kCqSize = 512;
        constexpr int kCmTimeoutMs = 5000;
        constexpr int kPollTimeoutMs = 100;
        constexpr std::uint8_t kRdAtomicDepth = 4;

        std::string ErrnoText(const std::string& prefix, int err)
        {
            return prefix + ": " + std::string(std::strerror(err));
        }

        std::string StripIpv6Brackets(const std::string& host)
        {
            if (host.size() >= 2 && host.front() == '[' && host.back() == ']')
            {
                return host.substr(1, host.size() - 2);
            }
            return host;
        }

        bool ResolveAddress(const std::string& host,
                            const std::string& port,
                            sockaddr_storage* out,
                            std::string* error)
        {
            const std::string node = StripIpv6Brackets(host);
            addrinfo hints{};
            hints.ai_family = AF_UNSPEC;
            hints.ai_socktype = SOCK_STREAM;
            if (node.empty())
            {
                hints.ai_flags = AI_PASSIVE;
            }

            addrinfo* result = nullptr;
            const int rc = getaddrinfo(node.empty() ? nullptr : node.c_str(),
                                       port.empty() ? nullptr : port.c_str(),
                                       &hints,
                                       &result);
            if (rc != 0)
            {
                if (error != nullptr)
                {
                    *error = "getaddrinfo failed for " + host + ":" + port + ": " + gai_strerror(rc);
                }
                return false;
            }

            const addrinfo* chosen = nullptr;
            for (const addrinfo* entry = result; entry != nullptr; entry = entry->ai_next)
            {
                if (entry->ai_family == AF_INET)
                {
                    chosen = entry;
                    break;
                }
                if (chosen == nullptr && entry->ai_family == AF_INET6)
                {
                    chosen = entry;
                }
            }

            if (chosen == nullptr || chosen->ai_addrlen > sizeof(sockaddr_storage))
            {
                freeaddrinfo(result);
                if (error != nullptr)
                {
                    *error = "no usable RDMA address for " + host + ":" + port;
                }
                return false;
            }

            std::memset(out, 0, sizeof(sockaddr_storage));
            std::memcpy(out, chosen->ai_addr, chosen->ai_addrlen);
            freeaddrinfo(result);
            return true;
        }

        // 主机为空时选择一个可用的本地 IPv4：优先 RDMA 设备对应网卡，其次首个非回环网卡。
        std::string PickListenHost()
        {
            struct LocalAddress
            {
                std::string interface_name;
                std::string address;
            };
            std::vector<LocalAddress> addresses;

            ifaddrs* interfaces = nullptr;
            if (getifaddrs(&interfaces) == 0)
            {
                for (ifaddrs* entry = interfaces; entry != nullptr; entry = entry->ifa_next)
                {
                    if (entry->ifa_addr == nullptr || entry->ifa_addr->sa_family != AF_INET)
                    {
                        continue;
                    }
                    char text[INET_ADDRSTRLEN] = {0};
                    const auto* address = reinterpret_cast<const sockaddr_in*>(entry->ifa_addr);
                    if (inet_ntop(AF_INET, &address->sin_addr, text, sizeof(text)) == nullptr)
                    {
                        continue;
                    }
                    addresses.push_back(LocalAddress{entry->ifa_name != nullptr ? entry->ifa_name : "", text});
                }
                freeifaddrs(interfaces);
            }

            const auto lookup = [&addresses](const std::string& name) -> std::string
            {
                for (const LocalAddress& address : addresses)
                {
                    if (address.interface_name == name)
                    {
                        return address.address;
                    }
                }
                return {};
            };

            namespace fs = std::filesystem;
            std::error_code error;
            if (fs::is_directory("/sys/class/infiniband", error))
            {
                std::error_code list_error;
                fs::directory_iterator devices("/sys/class/infiniband", list_error);
                if (!list_error)
                {
                    for (const auto& device : devices)
                    {
                        std::error_code net_error;
                        const fs::path net_dir = device.path() / "device" / "net";
                        if (!fs::is_directory(net_dir, net_error))
                        {
                            continue;
                        }
                        fs::directory_iterator nets(net_dir, net_error);
                        if (net_error)
                        {
                            continue;
                        }
                        for (const auto& net : nets)
                        {
                            const std::string ip = lookup(net.path().filename().string());
                            if (!ip.empty())
                            {
                                return ip;
                            }
                        }
                    }
                }
            }

            for (const LocalAddress& address : addresses)
            {
                if (address.interface_name == "lo" || address.interface_name.rfind("docker", 0) == 0 ||
                    address.interface_name.rfind("veth", 0) == 0 || address.interface_name.rfind("br-", 0) == 0 ||
                    address.interface_name.rfind("virbr", 0) == 0)
                {
                    continue;
                }
                return address.address;
            }
            return "127.0.0.1";
        }

        std::string FormatBoundAddress(rdma_cm_id* id)
        {
            if (id == nullptr)
            {
                return {};
            }
            const sockaddr* address = rdma_get_local_addr(id);
            const int port = static_cast<int>(rdma_get_src_port(id));
            if (address == nullptr || port <= 0)
            {
                return {};
            }

            char text[INET6_ADDRSTRLEN] = {0};
            if (address->sa_family == AF_INET)
            {
                const auto* ipv4 = reinterpret_cast<const sockaddr_in*>(address);
                if (inet_ntop(AF_INET, &ipv4->sin_addr, text, sizeof(text)) == nullptr)
                {
                    return {};
                }
                return std::string(text) + ":" + std::to_string(port);
            }
            if (address->sa_family == AF_INET6)
            {
                const auto* ipv6 = reinterpret_cast<const sockaddr_in6*>(address);
                if (inet_ntop(AF_INET6, &ipv6->sin6_addr, text, sizeof(text)) == nullptr)
                {
                    return {};
                }
                return "[" + std::string(text) + "]:" + std::to_string(port);
            }
            return {};
        }

        bool IsFatalCmEvent(rdma_cm_event_type event)
        {
            switch (event)
            {
            case RDMA_CM_EVENT_ADDR_ERROR:
            case RDMA_CM_EVENT_ROUTE_ERROR:
            case RDMA_CM_EVENT_CONNECT_ERROR:
            case RDMA_CM_EVENT_REJECTED:
            case RDMA_CM_EVENT_UNREACHABLE:
            case RDMA_CM_EVENT_DEVICE_REMOVAL:
            case RDMA_CM_EVENT_TIMEWAIT_EXIT:
                return true;
            default:
                return false;
            }
        }

        bool WaitForCmEvent(rdma_event_channel* channel,
                            rdma_cm_event_type expected,
                            int timeout_ms,
                            std::string* error)
        {
            if (channel == nullptr)
            {
                if (error != nullptr)
                {
                    *error = "RDMA CM event channel is not initialized";
                }
                return false;
            }

            const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
            while (true)
            {
                const auto now = std::chrono::steady_clock::now();
                if (now >= deadline)
                {
                    if (error != nullptr)
                    {
                        *error = std::string("timed out waiting for RDMA CM event: ") + rdma_event_str(expected);
                    }
                    return false;
                }

                const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
                pollfd fd{};
                fd.fd = channel->fd;
                fd.events = POLLIN;
                const int rc = poll(&fd, 1, remaining > 0 ? static_cast<int>(remaining) : 0);
                if (rc < 0)
                {
                    if (errno == EINTR)
                    {
                        continue;
                    }
                    if (error != nullptr)
                    {
                        *error = ErrnoText("poll RDMA CM event channel failed", errno);
                    }
                    return false;
                }
                if (rc == 0)
                {
                    continue;
                }
                if ((fd.revents & POLLIN) == 0)
                {
                    if ((fd.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0)
                    {
                        if (error != nullptr)
                        {
                            *error = "RDMA CM event channel closed";
                        }
                        return false;
                    }
                    continue;
                }

                rdma_cm_event* event = nullptr;
                if (rdma_get_cm_event(channel, &event) != 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_get_cm_event failed", errno);
                    }
                    return false;
                }

                const rdma_cm_event_type type = event->event;
                const int status = event->status;
                rdma_ack_cm_event(event);

                if (type == expected)
                {
                    if (status == 0)
                    {
                        return true;
                    }
                    if (error != nullptr)
                    {
                        *error = std::string("RDMA CM event failed: ") + rdma_event_str(type) +
                                 " status=" + std::to_string(status);
                    }
                    return false;
                }

                if (IsFatalCmEvent(type) || type == RDMA_CM_EVENT_DISCONNECTED)
                {
                    if (error != nullptr)
                    {
                        *error = std::string("RDMA CM error event: ") + rdma_event_str(type) +
                                 (status != 0 ? " status=" + std::to_string(status) : "");
                    }
                    return false;
                }
            }
        }

        bool IsConnectionLevelWcStatus(ibv_wc_status status)
        {
            switch (status)
            {
            case IBV_WC_RETRY_EXC_ERR:
            case IBV_WC_RNR_RETRY_EXC_ERR:
            case IBV_WC_WR_FLUSH_ERR:
                return true;
            default:
                return false;
            }
        }

        class LinuxTransportBackend final : public detail::TransportBackend
        {
        public:
            LinuxTransportBackend() = default;

            ~LinuxTransportBackend() override
            {
                Teardown();
            }

            bool Connect(const std::string& host, const std::string& port, std::string* error) override
            {
                if (cm_id_ != nullptr)
                {
                    if (error != nullptr)
                    {
                        *error = "RDMA connection is already initialized";
                    }
                    return false;
                }

                wake_fd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
                if (wake_fd_ < 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("eventfd failed", errno);
                    }
                    return false;
                }

                event_channel_ = rdma_create_event_channel();
                if (event_channel_ == nullptr)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_create_event_channel failed", errno);
                    }
                    Teardown();
                    return false;
                }

                if (rdma_create_id(event_channel_, &cm_id_, nullptr, RDMA_PS_TCP) != 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_create_id failed", errno);
                    }
                    Teardown();
                    return false;
                }

                sockaddr_storage remote{};
                if (!ResolveAddress(host, port, &remote, error))
                {
                    Teardown();
                    return false;
                }

                if (rdma_resolve_addr(cm_id_, nullptr, reinterpret_cast<sockaddr*>(&remote), kCmTimeoutMs) != 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_resolve_addr failed", errno);
                    }
                    Teardown();
                    return false;
                }
                if (!WaitForCmEvent(event_channel_, RDMA_CM_EVENT_ADDR_RESOLVED, kCmTimeoutMs, error))
                {
                    Teardown();
                    return false;
                }

                if (rdma_resolve_route(cm_id_, kCmTimeoutMs) != 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_resolve_route failed", errno);
                    }
                    Teardown();
                    return false;
                }
                if (!WaitForCmEvent(event_channel_, RDMA_CM_EVENT_ROUTE_RESOLVED, kCmTimeoutMs, error))
                {
                    Teardown();
                    return false;
                }

                if (!CreateVerbsResources(error))
                {
                    Teardown();
                    return false;
                }

                rdma_conn_param parameters{};
                parameters.responder_resources = kRdAtomicDepth;
                parameters.initiator_depth = kRdAtomicDepth;
                parameters.retry_count = 7;
                parameters.rnr_retry_count = 7;
                if (rdma_connect(cm_id_, &parameters) != 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_connect failed", errno);
                    }
                    Teardown();
                    return false;
                }
                if (!WaitForCmEvent(event_channel_, RDMA_CM_EVENT_ESTABLISHED, kCmTimeoutMs, error))
                {
                    Teardown();
                    return false;
                }

                connected_ = true;
                return true;
            }

            bool Listen(const std::string& host, const std::string& port, std::string* error) override
            {
                if (cm_id_ != nullptr)
                {
                    if (error != nullptr)
                    {
                        *error = "RDMA listener is already initialized";
                    }
                    return false;
                }

                wake_fd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
                if (wake_fd_ < 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("eventfd failed", errno);
                    }
                    return false;
                }

                event_channel_ = rdma_create_event_channel();
                if (event_channel_ == nullptr)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_create_event_channel failed", errno);
                    }
                    Teardown();
                    return false;
                }

                if (rdma_create_id(event_channel_, &cm_id_, nullptr, RDMA_PS_TCP) != 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_create_id failed", errno);
                    }
                    Teardown();
                    return false;
                }

                const std::string listen_host = host.empty() ? PickListenHost() : host;
                sockaddr_storage local{};
                if (!ResolveAddress(listen_host, port, &local, error))
                {
                    Teardown();
                    return false;
                }

                if (rdma_bind_addr(cm_id_, reinterpret_cast<sockaddr*>(&local)) != 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_bind_addr failed", errno);
                    }
                    Teardown();
                    return false;
                }

                if (rdma_listen(cm_id_, 16) != 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_listen failed", errno);
                    }
                    Teardown();
                    return false;
                }

                bound_address_ = FormatBoundAddress(cm_id_);
                if (bound_address_.empty())
                {
                    if (error != nullptr)
                    {
                        *error = "failed to format RDMA listener bound address";
                    }
                    Teardown();
                    return false;
                }
                listening_ = true;
                return true;
            }

            std::unique_ptr<detail::TransportBackend> Accept(std::string* error) override
            {
                if (!listening_ || cm_id_ == nullptr || event_channel_ == nullptr)
                {
                    if (error != nullptr)
                    {
                        *error = "RDMA listener is not started";
                    }
                    return nullptr;
                }

                while (!stop_.load(std::memory_order_acquire))
                {
                    pollfd fds[2]{};
                    fds[0].fd = event_channel_->fd;
                    fds[0].events = POLLIN;
                    fds[1].fd = wake_fd_;
                    fds[1].events = POLLIN;

                    const int rc = poll(fds, 2, kPollTimeoutMs);
                    if (rc < 0)
                    {
                        if (errno == EINTR)
                        {
                            continue;
                        }
                        if (error != nullptr)
                        {
                            *error = ErrnoText("poll RDMA listener failed", errno);
                        }
                        return nullptr;
                    }
                    if (rc == 0)
                    {
                        continue;
                    }

                    if ((fds[1].revents & POLLIN) != 0)
                    {
                        DrainWake();
                        if (stop_.load(std::memory_order_acquire))
                        {
                            break;
                        }
                    }

                    if ((fds[0].revents & POLLIN) == 0)
                    {
                        continue;
                    }

                    rdma_cm_event* event = nullptr;
                    if (rdma_get_cm_event(event_channel_, &event) != 0)
                    {
                        if (errno == EINTR)
                        {
                            continue;
                        }
                        if (error != nullptr)
                        {
                            *error = ErrnoText("rdma_get_cm_event failed", errno);
                        }
                        return nullptr;
                    }

                    const rdma_cm_event_type type = event->event;
                    rdma_cm_id* child_id = (type == RDMA_CM_EVENT_CONNECT_REQUEST) ? event->id : nullptr;
                    const int status = event->status;
                    rdma_ack_cm_event(event);

                    if (type != RDMA_CM_EVENT_CONNECT_REQUEST)
                    {
                        if (IsFatalCmEvent(type))
                        {
                            if (error != nullptr)
                            {
                                *error = std::string("RDMA listener CM error: ") + rdma_event_str(type) +
                                         (status != 0 ? " status=" + std::to_string(status) : "");
                            }
                            return nullptr;
                        }
                        continue;
                    }

                    std::string child_error;
                    std::unique_ptr<LinuxTransportBackend> child = AcceptConnection(child_id, &child_error);
                    if (child == nullptr)
                    {
                        continue;
                    }
                    return child;
                }

                if (error != nullptr)
                {
                    *error = "RDMA listener stopped";
                }
                return nullptr;
            }

            std::string BoundAddress() const override
            {
                return bound_address_;
            }

            detail::PostResult PostSend(const std::vector<detail::LocalWorkRequest>& requests) override
            {
                detail::PostResult result;
                if (requests.empty())
                {
                    return result;
                }
                if (cm_id_ == nullptr || cm_id_->qp == nullptr)
                {
                    result.status = detail::PostStatus::kFatal;
                    result.error = "RDMA QP is not initialized";
                    return result;
                }

                const std::size_t count = requests.size();
                std::vector<ibv_sge> sges(count);
                std::vector<ibv_send_wr> wrs(count);
                for (std::size_t index = 0; index < count; ++index)
                {
                    sges[index].addr = reinterpret_cast<std::uint64_t>(requests[index].addr);
                    sges[index].length = static_cast<std::uint32_t>(requests[index].length);
                    sges[index].lkey = requests[index].lkey;

                    std::memset(&wrs[index], 0, sizeof(ibv_send_wr));
                    wrs[index].wr_id = requests[index].wr_id;
                    wrs[index].opcode = IBV_WR_SEND;
                    wrs[index].send_flags = IBV_SEND_SIGNALED;
                    wrs[index].num_sge = 1;
                    wrs[index].sg_list = &sges[index];
                    wrs[index].next = (index + 1 < count) ? &wrs[index + 1] : nullptr;
                }

                ibv_send_wr* bad = nullptr;
                const int rc = ibv_post_send(cm_id_->qp, &wrs[0], &bad);
                return MakeSendPostResult(rc, bad, wrs.data(), count);
            }

            detail::PostResult PostRecv(const std::vector<detail::LocalWorkRequest>& requests) override
            {
                detail::PostResult result;
                if (requests.empty())
                {
                    return result;
                }
                if (cm_id_ == nullptr || cm_id_->qp == nullptr)
                {
                    result.status = detail::PostStatus::kFatal;
                    result.error = "RDMA QP is not initialized";
                    return result;
                }

                const std::size_t count = requests.size();
                std::vector<ibv_sge> sges(count);
                std::vector<ibv_recv_wr> wrs(count);
                for (std::size_t index = 0; index < count; ++index)
                {
                    sges[index].addr = reinterpret_cast<std::uint64_t>(requests[index].addr);
                    sges[index].length = static_cast<std::uint32_t>(requests[index].length);
                    sges[index].lkey = requests[index].lkey;

                    std::memset(&wrs[index], 0, sizeof(ibv_recv_wr));
                    wrs[index].wr_id = requests[index].wr_id;
                    wrs[index].num_sge = 1;
                    wrs[index].sg_list = &sges[index];
                    wrs[index].next = (index + 1 < count) ? &wrs[index + 1] : nullptr;
                }

                ibv_recv_wr* bad = nullptr;
                const int rc = ibv_post_recv(cm_id_->qp, &wrs[0], &bad);
                return MakeRecvPostResult(rc, bad, wrs.data(), count);
            }

            detail::PostResult PostRead(const std::vector<detail::RdmaWorkRequest>& requests) override
            {
                return PostRdmaWorkRequests(requests, IBV_WR_RDMA_READ);
            }

            detail::PostResult PostWrite(const std::vector<detail::RdmaWorkRequest>& requests) override
            {
                return PostRdmaWorkRequests(requests, IBV_WR_RDMA_WRITE);
            }

            std::size_t PollCq(std::size_t max, std::vector<detail::Completion>* out) override
            {
                if (cq_ == nullptr || out == nullptr || max == 0)
                {
                    return 0;
                }

                std::vector<ibv_wc> completions(max);
                const int polled = ibv_poll_cq(cq_, static_cast<int>(max), completions.data());
                if (polled <= 0)
                {
                    return 0;
                }

                out->reserve(out->size() + static_cast<std::size_t>(polled));
                for (int index = 0; index < polled; ++index)
                {
                    const ibv_wc& wc = completions[static_cast<std::size_t>(index)];
                    detail::Completion completion;
                    completion.wr_id = wc.wr_id;
                    if (wc.status == IBV_WC_SUCCESS)
                    {
                        completion.status = detail::CompletionStatus::kSuccess;
                        completion.byte_len = wc.byte_len;
                        switch (wc.opcode)
                        {
                        case IBV_WC_SEND:
                            completion.opcode = detail::WrOp::kSend;
                            break;
                        case IBV_WC_RECV:
                            completion.opcode = detail::WrOp::kRecv;
                            break;
                        case IBV_WC_RDMA_READ:
                            completion.opcode = detail::WrOp::kRead;
                            break;
                        case IBV_WC_RDMA_WRITE:
                            completion.opcode = detail::WrOp::kWrite;
                            break;
                        default:
                            completion.opcode = detail::WrOp::kSend;
                            break;
                        }
                    }
                    else
                    {
                        completion.byte_len = 0;
                        if (IsConnectionLevelWcStatus(wc.status))
                        {
                            completion.status = detail::CompletionStatus::kConnectionError;
                            SetFailure(std::string("RDMA completion error: ") + ibv_wc_status_str(wc.status));
                        }
                        else
                        {
                            completion.status = detail::CompletionStatus::kRequestError;
                        }
                    }
                    out->push_back(completion);
                }
                return static_cast<std::size_t>(polled);
            }

            bool NotifyCq(std::string* error) override
            {
                if (cq_ == nullptr)
                {
                    if (error != nullptr)
                    {
                        *error = "RDMA CQ is not initialized";
                    }
                    return false;
                }
                if (ibv_req_notify_cq(cq_, 0) != 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("ibv_req_notify_cq failed", errno);
                    }
                    return false;
                }
                return true;
            }

            bool WaitForWork(std::int32_t timeout_ms) override
            {
                if (wake_fd_ < 0)
                {
                    return false;
                }

                pollfd fds[3]{};
                int count = 0;
                const int wake_index = count;
                fds[count].fd = wake_fd_;
                fds[count].events = POLLIN;
                ++count;

                int comp_index = -1;
                if (comp_channel_ != nullptr)
                {
                    comp_index = count;
                    fds[count].fd = comp_channel_->fd;
                    fds[count].events = POLLIN;
                    ++count;
                }

                int event_index = -1;
                if (event_channel_ != nullptr)
                {
                    event_index = count;
                    fds[count].fd = event_channel_->fd;
                    fds[count].events = POLLIN;
                    ++count;
                }

                int rc = 0;
                do
                {
                    rc = poll(fds, static_cast<nfds_t>(count), timeout_ms < 0 ? 0 : timeout_ms);
                } while (rc < 0 && errno == EINTR);

                if (rc <= 0)
                {
                    return false;
                }

                bool worked = false;
                if ((fds[wake_index].revents & POLLIN) != 0)
                {
                    DrainWake();
                    worked = true;
                }
                if (comp_index >= 0 && (fds[comp_index].revents & POLLIN) != 0)
                {
                    ConsumeCompEvent();
                    worked = true;
                }
                if (event_index >= 0 && (fds[event_index].revents & POLLIN) != 0)
                {
                    PollConnectionCmEvent();
                    worked = true;
                }
                return worked;
            }

            void Notify() override
            {
                if (wake_fd_ < 0)
                {
                    return;
                }
                const std::uint64_t value = 1;
                const ssize_t written = write(wake_fd_, &value, sizeof(value));
                (void)written;
            }

            void RequestStop() override
            {
                stop_.store(true, std::memory_order_release);
                Notify();
            }

            bool Failed() const override
            {
                std::lock_guard<std::mutex> lock(state_mutex_);
                return !failure_reason_.empty();
            }

            std::string FailureReason() const override
            {
                std::lock_guard<std::mutex> lock(state_mutex_);
                return failure_reason_;
            }

            bool RegisterRegion(void* addr,
                                std::size_t length,
                                detail::RegionAccess access,
                                detail::MemoryRegionHandle* out,
                                std::string* error) override
            {
                if (out == nullptr || addr == nullptr || length == 0)
                {
                    if (error != nullptr)
                    {
                        *error = "RDMA region requires non-null address, non-zero length, and output handle";
                    }
                    return false;
                }
                if (pd_ == nullptr)
                {
                    if (error != nullptr)
                    {
                        *error = "RDMA protection domain is not initialized";
                    }
                    return false;
                }

                int flags = IBV_ACCESS_LOCAL_WRITE;
                switch (access)
                {
                case detail::RegionAccess::kLocal:
                case detail::RegionAccess::kLocalWrite:
                    flags = IBV_ACCESS_LOCAL_WRITE;
                    break;
                case detail::RegionAccess::kRemoteRead:
                    flags = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ;
                    break;
                case detail::RegionAccess::kRemoteWrite:
                    flags = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE;
                    break;
                }

                ibv_mr* mr = ibv_reg_mr(pd_, addr, length, flags);
                if (mr == nullptr)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("ibv_reg_mr failed", errno);
                    }
                    return false;
                }

                {
                    std::lock_guard<std::mutex> lock(mr_mutex_);
                    mrs_.push_back(mr);
                }
                out->native = mr;
                out->lkey = mr->lkey;
                out->rkey = mr->rkey;
                return true;
            }

            bool DeregisterRegion(detail::MemoryRegionHandle* region, std::string* error) override
            {
                if (region == nullptr)
                {
                    return true;
                }
                if (region->native == nullptr)
                {
                    *region = detail::MemoryRegionHandle{};
                    return true;
                }

                auto* mr = static_cast<ibv_mr*>(region->native);
                {
                    std::lock_guard<std::mutex> lock(mr_mutex_);
                    mrs_.erase(std::remove(mrs_.begin(), mrs_.end(), mr), mrs_.end());
                }
                const int rc = ibv_dereg_mr(mr);
                *region = detail::MemoryRegionHandle{};
                if (rc != 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("ibv_dereg_mr failed", errno);
                    }
                    return false;
                }
                return true;
            }

            void Teardown() override
            {
                stop_.store(true, std::memory_order_release);

                if (connected_ && cm_id_ != nullptr)
                {
                    rdma_disconnect(cm_id_);
                    connected_ = false;
                }

                if (cm_id_ != nullptr && cm_id_->qp != nullptr)
                {
                    rdma_destroy_qp(cm_id_);
                }
                if (cq_ != nullptr)
                {
                    ibv_destroy_cq(cq_);
                    cq_ = nullptr;
                }
                if (comp_channel_ != nullptr)
                {
                    ibv_destroy_comp_channel(comp_channel_);
                    comp_channel_ = nullptr;
                }
                {
                    std::lock_guard<std::mutex> lock(mr_mutex_);
                    for (ibv_mr* mr : mrs_)
                    {
                        if (mr != nullptr)
                        {
                            ibv_dereg_mr(mr);
                        }
                    }
                    mrs_.clear();
                }
                if (pd_ != nullptr)
                {
                    ibv_dealloc_pd(pd_);
                    pd_ = nullptr;
                }
                if (cm_id_ != nullptr)
                {
                    DrainCmEvents();
                    rdma_destroy_id(cm_id_);
                    cm_id_ = nullptr;
                }
                if (event_channel_ != nullptr)
                {
                    rdma_destroy_event_channel(event_channel_);
                    event_channel_ = nullptr;
                }
                if (wake_fd_ >= 0)
                {
                    close(wake_fd_);
                    wake_fd_ = -1;
                }
                listening_ = false;
                bound_address_.clear();
            }

        private:
            bool CreateVerbsResources(std::string* error)
            {
                if (cm_id_ == nullptr || cm_id_->verbs == nullptr)
                {
                    if (error != nullptr)
                    {
                        *error = "RDMA CM id has no verbs context";
                    }
                    return false;
                }

                pd_ = ibv_alloc_pd(cm_id_->verbs);
                if (pd_ == nullptr)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("ibv_alloc_pd failed", errno);
                    }
                    return false;
                }

                comp_channel_ = ibv_create_comp_channel(cm_id_->verbs);
                if (comp_channel_ == nullptr)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("ibv_create_comp_channel failed", errno);
                    }
                    return false;
                }

                cq_ = ibv_create_cq(cm_id_->verbs, kCqSize, nullptr, comp_channel_, 0);
                if (cq_ == nullptr)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("ibv_create_cq failed", errno);
                    }
                    return false;
                }

                ibv_qp_init_attr attributes{};
                attributes.qp_type = IBV_QPT_RC;
                attributes.send_cq = cq_;
                attributes.recv_cq = cq_;
                attributes.cap.max_send_wr = kMaxSendWr;
                attributes.cap.max_recv_wr = kMaxRecvWr;
                attributes.cap.max_send_sge = 1;
                attributes.cap.max_recv_sge = 1;
                attributes.cap.max_inline_data = 0;
                if (rdma_create_qp(cm_id_, pd_, &attributes) != 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_create_qp failed", errno);
                    }
                    return false;
                }
                return true;
            }

            std::unique_ptr<LinuxTransportBackend> AcceptConnection(rdma_cm_id* child_id, std::string* error)
            {
                auto child = std::make_unique<LinuxTransportBackend>();
                child->wake_fd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
                if (child->wake_fd_ < 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("eventfd failed", errno);
                    }
                    rdma_reject(child_id, nullptr, 0);
                    rdma_destroy_id(child_id);
                    return nullptr;
                }

                child->event_channel_ = rdma_create_event_channel();
                if (child->event_channel_ == nullptr)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_create_event_channel failed", errno);
                    }
                    rdma_reject(child_id, nullptr, 0);
                    rdma_destroy_id(child_id);
                    return nullptr;
                }

                if (rdma_migrate_id(child_id, child->event_channel_) != 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_migrate_id failed", errno);
                    }
                    rdma_reject(child_id, nullptr, 0);
                    rdma_destroy_id(child_id);
                    child->Teardown();
                    return nullptr;
                }
                child->cm_id_ = child_id;

                std::string local_error;
                if (!child->CreateVerbsResources(&local_error))
                {
                    if (error != nullptr)
                    {
                        *error = local_error;
                    }
                    rdma_reject(child_id, nullptr, 0);
                    child->Teardown();
                    return nullptr;
                }

                rdma_conn_param parameters{};
                parameters.responder_resources = kRdAtomicDepth;
                parameters.initiator_depth = kRdAtomicDepth;
                parameters.retry_count = 7;
                parameters.rnr_retry_count = 7;
                if (rdma_accept(child_id, &parameters) != 0)
                {
                    if (error != nullptr)
                    {
                        *error = ErrnoText("rdma_accept failed", errno);
                    }
                    child->Teardown();
                    return nullptr;
                }
                if (!WaitForCmEvent(child->event_channel_, RDMA_CM_EVENT_ESTABLISHED, kCmTimeoutMs, error))
                {
                    child->Teardown();
                    return nullptr;
                }
                child->connected_ = true;
                return child;
            }

            detail::PostResult PostRdmaWorkRequests(const std::vector<detail::RdmaWorkRequest>& requests,
                                                    ibv_wr_opcode opcode)
            {
                detail::PostResult result;
                if (requests.empty())
                {
                    return result;
                }
                if (cm_id_ == nullptr || cm_id_->qp == nullptr)
                {
                    result.status = detail::PostStatus::kFatal;
                    result.error = "RDMA QP is not initialized";
                    return result;
                }

                const std::size_t count = requests.size();
                std::vector<ibv_sge> sges(count);
                std::vector<ibv_send_wr> wrs(count);
                for (std::size_t index = 0; index < count; ++index)
                {
                    sges[index].addr = reinterpret_cast<std::uint64_t>(requests[index].local_addr);
                    sges[index].length = static_cast<std::uint32_t>(requests[index].length);
                    sges[index].lkey = requests[index].lkey;

                    std::memset(&wrs[index], 0, sizeof(ibv_send_wr));
                    wrs[index].wr_id = requests[index].wr_id;
                    wrs[index].opcode = opcode;
                    wrs[index].send_flags = IBV_SEND_SIGNALED;
                    wrs[index].num_sge = 1;
                    wrs[index].sg_list = &sges[index];
                    wrs[index].wr.rdma.remote_addr = requests[index].remote_addr;
                    wrs[index].wr.rdma.rkey = requests[index].remote_rkey;
                    wrs[index].next = (index + 1 < count) ? &wrs[index + 1] : nullptr;
                }

                ibv_send_wr* bad = nullptr;
                const int rc = ibv_post_send(cm_id_->qp, &wrs[0], &bad);
                return MakeSendPostResult(rc, bad, wrs.data(), count);
            }

            static detail::PostResult MakeSendPostResult(int rc,
                                                         ibv_send_wr* bad,
                                                         const ibv_send_wr* wrs,
                                                         std::size_t count)
            {
                detail::PostResult result;
                if (rc == 0)
                {
                    result.status = detail::PostStatus::kOk;
                    result.posted = static_cast<std::uint32_t>(count);
                    return result;
                }

                const int err = errno;
                result.error = ErrnoText("ibv_post_send failed", err);

                std::size_t accepted = 0;
                bool found = false;
                if (bad != nullptr)
                {
                    for (std::size_t index = 0; index < count; ++index)
                    {
                        if (&wrs[index] == bad)
                        {
                            accepted = index;
                            found = true;
                            break;
                        }
                    }
                }
                if (!found)
                {
                    result.status = detail::PostStatus::kFatal;
                    result.posted = 0;
                    result.error += " (bad_wr not found in submitted list)";
                    return result;
                }

                result.posted = static_cast<std::uint32_t>(accepted);
                if (err == ENOMEM || err == EAGAIN)
                {
                    result.status = detail::PostStatus::kNoResources;
                }
                else if (err == EINVAL)
                {
                    result.status = detail::PostStatus::kTooLarge;
                }
                else
                {
                    result.status = detail::PostStatus::kFatal;
                }
                return result;
            }

            static detail::PostResult MakeRecvPostResult(int rc,
                                                         ibv_recv_wr* bad,
                                                         const ibv_recv_wr* wrs,
                                                         std::size_t count)
            {
                detail::PostResult result;
                if (rc == 0)
                {
                    result.status = detail::PostStatus::kOk;
                    result.posted = static_cast<std::uint32_t>(count);
                    return result;
                }

                const int err = errno;
                result.error = ErrnoText("ibv_post_recv failed", err);

                std::size_t accepted = 0;
                bool found = false;
                if (bad != nullptr)
                {
                    for (std::size_t index = 0; index < count; ++index)
                    {
                        if (&wrs[index] == bad)
                        {
                            accepted = index;
                            found = true;
                            break;
                        }
                    }
                }
                if (!found)
                {
                    result.status = detail::PostStatus::kFatal;
                    result.posted = 0;
                    result.error += " (bad_wr not found in submitted list)";
                    return result;
                }

                result.posted = static_cast<std::uint32_t>(accepted);
                if (err == ENOMEM || err == EAGAIN)
                {
                    result.status = detail::PostStatus::kNoResources;
                }
                else if (err == EINVAL)
                {
                    result.status = detail::PostStatus::kTooLarge;
                }
                else
                {
                    result.status = detail::PostStatus::kFatal;
                }
                return result;
            }

            void ConsumeCompEvent()
            {
                if (comp_channel_ == nullptr)
                {
                    return;
                }
                ibv_cq* event_cq = nullptr;
                void* event_context = nullptr;
                if (ibv_get_cq_event(comp_channel_, &event_cq, &event_context) != 0)
                {
                    return;
                }
                ibv_ack_cq_events(event_cq != nullptr ? event_cq : cq_, 1);
                if (cq_ != nullptr)
                {
                    ibv_req_notify_cq(cq_, 0);
                }
            }

            void PollConnectionCmEvent()
            {
                if (event_channel_ == nullptr)
                {
                    return;
                }
                rdma_cm_event* event = nullptr;
                if (rdma_get_cm_event(event_channel_, &event) != 0)
                {
                    return;
                }
                const rdma_cm_event_type type = event->event;
                const int status = event->status;
                rdma_ack_cm_event(event);

                if (type == RDMA_CM_EVENT_DISCONNECTED || IsFatalCmEvent(type))
                {
                    std::string reason = std::string("RDMA connection event: ") + rdma_event_str(type);
                    if (status != 0)
                    {
                        reason += " status=" + std::to_string(status);
                    }
                    SetFailure(reason);
                }
            }

            void DrainCmEvents()
            {
                if (event_channel_ == nullptr)
                {
                    return;
                }
                while (true)
                {
                    pollfd fd{};
                    fd.fd = event_channel_->fd;
                    fd.events = POLLIN;
                    const int rc = poll(&fd, 1, 0);
                    if (rc <= 0 || (fd.revents & POLLIN) == 0)
                    {
                        break;
                    }
                    rdma_cm_event* event = nullptr;
                    if (rdma_get_cm_event(event_channel_, &event) != 0)
                    {
                        break;
                    }
                    rdma_ack_cm_event(event);
                }
            }

            void DrainWake()
            {
                if (wake_fd_ < 0)
                {
                    return;
                }
                std::uint64_t value = 0;
                while (read(wake_fd_, &value, sizeof(value)) > 0)
                {
                }
            }

            void SetFailure(const std::string& reason)
            {
                std::lock_guard<std::mutex> lock(state_mutex_);
                if (failure_reason_.empty())
                {
                    failure_reason_ = reason;
                }
            }

            std::atomic<bool> stop_{false};
            bool connected_ = false;
            bool listening_ = false;

            rdma_event_channel* event_channel_ = nullptr;
            rdma_cm_id* cm_id_ = nullptr;
            ibv_pd* pd_ = nullptr;
            ibv_comp_channel* comp_channel_ = nullptr;
            ibv_cq* cq_ = nullptr;
            int wake_fd_ = -1;
            std::string bound_address_;

            mutable std::mutex state_mutex_;
            std::string failure_reason_;
            std::mutex mr_mutex_;
            std::vector<ibv_mr*> mrs_;
        };
    }

    RdmaBackendInfo QueryRdmaBackendInfo()
    {
        RdmaBackendInfo info;
        info.kind = RdmaBackendKind::kLinuxVerbs;
        info.available = true;
        info.backend_name = "librdmacm+libibverbs";
        info.detail = "Linux RDMA backend using librdmacm and libibverbs";
        return info;
    }

    namespace detail
    {
        std::unique_ptr<TransportBackend> CreateTransportBackend(std::string* error)
        {
            if (error != nullptr)
            {
                error->clear();
            }
            return std::make_unique<LinuxTransportBackend>();
        }
    }
}
