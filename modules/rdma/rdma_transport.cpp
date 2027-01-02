#include "rdma/rdma_transport.h"

#include "rdma/rdma_transport_backend.h"

namespace rdma
{
    RdmaBackendInfo QueryRdmaBackendInfo()
    {
        RdmaBackendInfo info;
        info.kind = RdmaBackendKind::kUnavailable;
        info.available = false;
        info.backend_name = "unavailable";
        info.detail = "RDMA support is disabled (CQUPT_RDMA=OFF)";
        return info;
    }

    namespace detail
    {
        std::unique_ptr<TransportBackend> CreateTransportBackend(std::string* error)
        {
            if (error != nullptr)
            {
                *error = "RDMA support is disabled (CQUPT_RDMA=OFF)";
            }
            return nullptr;
        }
    }
}
