#include <cstdio>
#include <string>

#include <XrdCl/XrdClMonitor.hh>
#include <XrdCl/XrdClURL.hh>
#include <XrdVersion.hh>

namespace {

std::string endpoint(std::string server) {
    // Authentication info can appear before @ or in URL query parameters.
    const auto cut = server.find('?');
    if (cut != std::string::npos)
        server.resize(cut);
    const auto at = server.rfind('@');
    if (at != std::string::npos)
        server.erase(0, at + 1);
    return server;
}

const char *path(const XrdCl::URL *url) {
    return url ? url->GetPath().c_str() : "-";
}

class Monitor final : public XrdCl::Monitor {
public:
    void Event(EventCode code, void *data) override {
        switch (code) {
        case EvOpen: {
            const auto &info = *static_cast<OpenInfo *>(data);
            std::fprintf(stderr, "xrd_open %s %s %llu\n", path(info.file), endpoint(info.dataServer).c_str(),
                         static_cast<unsigned long long>(info.fSize));
            break;
        }
        case EvClose: {
            const auto &info = *static_cast<CloseInfo *>(data);
            std::fprintf(stderr, "xrd_close %s %llu %llu %u %u %llu\n", path(info.file),
                         static_cast<unsigned long long>(info.rBytes),
                         static_cast<unsigned long long>(info.vrBytes),
                         info.rCount, info.vCount, static_cast<unsigned long long>(info.vSegs));
            break;
        }
        case EvErrIO: {
            const auto &info = *static_cast<ErrorInfo *>(data);
            std::fprintf(stderr, "xrd_error %s %u\n", path(info.file), static_cast<unsigned>(info.opCode));
            break;
        }
        case EvConnect: {
            const auto &info = *static_cast<ConnectInfo *>(data);
            const double sec = info.eTOD.tv_sec - info.sTOD.tv_sec + (info.eTOD.tv_usec - info.sTOD.tv_usec) * 1e-6;
            std::fprintf(stderr, "xrd_connect %s %.6f\n", endpoint(info.server).c_str(), sec);
            break;
        }
        default:
            break;
        }
    }
};

} // namespace

extern "C" XrdCl::Monitor *XrdClGetMonitor(const char *, const char *) {
    return new Monitor;
}

XrdVERSIONINFO(XrdClGetMonitor, BoundaryDMonitor)
