#include "XrdTFile.h"

#include <TPluginManager.h>
#include <TROOT.h>
#include <TSystem.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <vector>

ClassImp(RDFXrdFile);

namespace {

constexpr const char *ReadWithoutGlobalRegistration = "READ_WITHOUT_GLOBALREGISTRATION";

const char *netOpenMode(const char *mode) {
  return mode && TString(mode).EqualTo(ReadWithoutGlobalRegistration, TString::kIgnoreCase)
             ? "NET_WITHOUT_GLOBALREGISTRATION"
             : "NET";
}

} // namespace

struct RDFXrdFile::ReadTelemetry {
  using Clock = std::chrono::steady_clock;
  struct Reads {
    unsigned long long calls = 0, ranges = 0, bytes = 0;
    unsigned long long successfulBytes = 0, failures = 0, elapsedNs = 0;
  };
  Reads demand, prefetch;
  Clock::time_point started = Clock::now();
  unsigned long long acquireNs = 0, initNs = 0;
  bool transportAcquired = false;

  static unsigned long long elapsedNs(Clock::time_point since) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - since).count();
  }
};

RDFXrdFile::RDFXrdFile(const char *path, Option_t *option, const char *title,
                       Int_t compress, Int_t /*netopt*/)
    : TFile(path, netOpenMode(option), title, compress),
      openingThread_(std::this_thread::get_id()),
      background_(rdf::xrd::isBackgroundRead()) {
  if (!path || !*path) {
    MakeZombie();
    gDirectory = gROOT;
    throw std::runtime_error("RDFXrdFile received an empty URL");
  }
  TString mode(option ? option : "READ");
  mode.ToUpper();
  if (mode != "READ" && mode != "READWRAP" && mode != ReadWithoutGlobalRegistration) {
    MakeZombie();
    gDirectory = gROOT;
    throw std::runtime_error("RDFXrdFile is read-only; requested mode '" +
                             std::string(mode.Data()) + "'");
  }

  try {
    static const bool trace = [] {
      const char *value = std::getenv("RDF_XRD_FILE_TELEMETRY");
      return value && std::strcmp(value, "1") == 0;
    }();
    if (trace) readTelemetry_ = std::make_unique<ReadTelemetry>();
    sourceManager_ = rdf::xrd::acquireXrdSourceManager(path);
    if (readTelemetry_) {
      readTelemetry_->acquireNs = ReadTelemetry::elapsedNs(readTelemetry_->started);
      readTelemetry_->transportAcquired = true;
      readTelemetry_->started = ReadTelemetry::Clock::now();
    }
    fRealName = path;
    fOption = "READ";
    fWritable = kFALSE;
    fD = 0; // XrdCl owns the transport; ROOT only needs an open-file marker.
    Init(kFALSE);
    if (readTelemetry_) readTelemetry_->initNs = ReadTelemetry::elapsedNs(readTelemetry_->started);
  } catch (...) {
    if (readTelemetry_) {
      auto &phase = readTelemetry_->transportAcquired ? readTelemetry_->initNs : readTelemetry_->acquireNs;
      phase = ReadTelemetry::elapsedNs(readTelemetry_->started);
      emitReadTelemetry("open_failed");
    }
    // ROOT can register the file before fetching its streamer information.
    // Finish the close while the adaptor still owns the transport and this
    // file is eligible for removal from ROOT's list of open files.
    if (fD != -1) TFile::Close();
    fD = -1;
    MakeZombie();
    gDirectory = gROOT;
    throw;
  }
}

RDFXrdFile::~RDFXrdFile() { Close(); }

bool RDFXrdFile::readRanges(const std::vector<rdf::xrd::ReadRange> &ranges, bool prefetch) {
  auto *reads = readTelemetry_ ? &(prefetch ? readTelemetry_->prefetch : readTelemetry_->demand)
                               : nullptr;
  const auto started = reads ? ReadTelemetry::Clock::now() : ReadTelemetry::Clock::time_point{};
  const bool ok = sourceManager_->readv(ranges, prefetch);
  if (reads) {
    unsigned long long bytes = 0;
    for (const auto &range : ranges) bytes += range.length;
    ++reads->calls;
    reads->ranges += ranges.size();
    reads->bytes += bytes;
    reads->elapsedNs += ReadTelemetry::elapsedNs(started);
    if (ok) reads->successfulBytes += bytes;
    else ++reads->failures;
  }
  if (!ok && !prefetch && !background_ && openingThread_ == std::this_thread::get_id()) {
    // ROOT's reread/error path can still try to decode an unread basket.
    // Identify this synchronous reader stack to the Analyzer's error guard.
    // Prefetch helpers and XrdCl callbacks must not unwind this way.
    Error("ReadForeground", "XrdCl demand failed on transport %llu for %zu ranges",
          static_cast<unsigned long long>(sourceManager_->instanceId()), ranges.size());
  }
  return ok;
}

void RDFXrdFile::emitReadTelemetry(const char *status) const noexcept {
  if (!readTelemetry_) return;
  const auto &t = *readTelemetry_;
  const auto transport = sourceManager_ ?
      static_cast<unsigned long long>(sourceManager_->instanceId()) : 0;
  std::fprintf(stderr,
      "[RDFTelemetry] {\"schema\":\"rdf.xrd_file.v1\",\"transport_id\":%llu,"
      "\"lifetime\":\"root_file_handle\",\"status\":\"%s\",\"background\":%s,"
      "\"transport_acquire_ns\":%llu,\"root_init_ns\":%llu,"
      "\"demand\":{\"calls\":%llu,\"ranges\":%llu,\"requested_bytes\":%llu,"
      "\"delivered_bytes\":%llu,\"failed_calls\":%llu,\"elapsed_ns\":%llu},"
      "\"prefetch\":{\"calls\":%llu,\"ranges\":%llu,\"requested_bytes\":%llu,"
      "\"successful_request_bytes\":%llu,\"failed_calls\":%llu,\"elapsed_ns\":%llu}}\n",
      transport, status, background_ ? "true" : "false", t.acquireNs, t.initNs,
      t.demand.calls, t.demand.ranges, t.demand.bytes, t.demand.successfulBytes,
      t.demand.failures, t.demand.elapsedNs, t.prefetch.calls, t.prefetch.ranges,
      t.prefetch.bytes, t.prefetch.successfulBytes, t.prefetch.failures, t.prefetch.elapsedNs);
}

Bool_t RDFXrdFile::ReadBuffer(char *buffer, Int_t length) {
  return ReadBuffer(buffer, position_, length);
}

Bool_t RDFXrdFile::ReadBuffer(char *buffer, Long64_t position, Int_t length) {
  rdf::xrd::BackgroundReadScope priority(background_);
  if (!sourceManager_ || closed_ || IsZombie() || length < 0 || position < 0 ||
      (!buffer && length)) {
    Error("ReadBuffer", "invalid read (position=%lld, length=%d)", position,
          length);
    return kTRUE;
  }
  if (length == 0) return kFALSE;
  const rdf::xrd::ReadRange range{static_cast<std::uint64_t>(position),
                                  static_cast<std::uint32_t>(length), buffer};
  if (!readRanges({range}, false)) {
    Error("ReadBuffer", "XrdCl read failed at offset %lld for %d bytes",
          position, length);
    return kTRUE;
  }
  position_ = position + length;
  fOffset = position_;
  fBytesRead += length;
  ++fReadCalls;
  return kFALSE;
}

Bool_t RDFXrdFile::ReadBufferAsync(Long64_t position, Int_t length) {
  rdf::xrd::BackgroundReadScope priority(background_);
  if (!sourceManager_ || closed_ || IsZombie() || position < 0 || length < 0)
    return kTRUE;
  // ROOT probes (0, 0) before choosing where to keep prefetched baskets.
  // Each IMT tree view has its own cache. Let ROOT keep the vector-read
  // destination there so other slots cannot evict baskets before use.
  if (length == 0) return position == 0 && ROOT::IsImplicitMTEnabled();
  const rdf::xrd::ReadRange range{static_cast<std::uint64_t>(position),
                                  static_cast<std::uint32_t>(length), nullptr};
  if (!readRanges({range}, true)) {
    Error("ReadBufferAsync", "XrdCl prefetch failed at offset %lld for %d bytes",
          position, length);
    return kTRUE;
  }
  fBytesReadExtra += length;
  return kFALSE;
}

Bool_t RDFXrdFile::ReadBuffers(char *buffer, Long64_t *positions,
                               Int_t *lengths, Int_t count) {
  rdf::xrd::BackgroundReadScope priority(background_);
  if (!sourceManager_ || closed_ || IsZombie() || count < 0 ||
      (count && (!positions || !lengths))) {
    Error("ReadBuffers", "invalid vector read request");
    return kTRUE;
  }
  std::vector<rdf::xrd::ReadRange> ranges;
  ranges.reserve(static_cast<std::size_t>(count));
  Long64_t total = 0;
  for (Int_t i = 0; i < count; ++i) {
    if (positions[i] < 0 || lengths[i] < 0 ||
        total > std::numeric_limits<Long64_t>::max() - lengths[i]) {
      Error("ReadBuffers", "invalid range at index %d", i);
      return kTRUE;
    }
    auto *target = buffer ? buffer + total : nullptr;
    ranges.push_back({static_cast<std::uint64_t>(positions[i]),
                      static_cast<std::uint32_t>(lengths[i]), target});
    total += lengths[i];
  }
  const bool prefetch = buffer == nullptr;
  if (!readRanges(ranges, prefetch)) {
    Error("ReadBuffers", "XrdCl %s failed for %d ranges",
          prefetch ? "prefetch" : "vector read", count);
    return kTRUE;
  }
  if (prefetch) fBytesReadExtra += total;
  else {
    fBytesRead += total;
    ++fReadCalls;
  }
  return kFALSE;
}

Long64_t RDFXrdFile::GetSize() const {
  return sourceManager_ ? static_cast<Long64_t>(sourceManager_->size()) : 0;
}

Bool_t RDFXrdFile::IsOpen() const {
  return sourceManager_ && !closed_ && !IsZombie();
}

void RDFXrdFile::Close(Option_t *option) {
  if (closed_) return;
  TFile::Close(option);
  fD = -1;
  emitReadTelemetry(IsZombie() ? "zombie_closed" : "closed");
  closed_ = true;
  // A warmed file and the active TChain reader can share this transport.
  // Closing one file must not stop its peer; the last owner stops the manager.
  sourceManager_.reset();
}

Int_t RDFXrdFile::SysOpen(const char *, Int_t, UInt_t) { return 0; }

Int_t RDFXrdFile::SysClose(Int_t) { return 0; }

Int_t RDFXrdFile::SysRead(Int_t, void *buffer, Int_t length) {
  if (!sourceManager_ || closed_ || length < 0 || (!buffer && length)) return -1;
  if (length == 0) return 0;
  const rdf::xrd::ReadRange range{static_cast<std::uint64_t>(position_),
                                  static_cast<std::uint32_t>(length),
                                  static_cast<char *>(buffer)};
  if (!readRanges({range}, false)) return -1;
  position_ += length;
  fOffset = position_;
  fBytesRead += length;
  ++fReadCalls;
  return length;
}

Long64_t RDFXrdFile::SysSeek(Int_t, Long64_t offset, Int_t whence) {
  if (!sourceManager_ || closed_) return -1;
  Long64_t target = offset;
  if (whence == SEEK_CUR) target += position_;
  else if (whence == SEEK_END) target += GetSize();
  else if (whence != SEEK_SET) return -1;
  if (target < 0) return -1;
  position_ = target;
  return position_;
}

Int_t RDFXrdFile::SysStat(Int_t, Long_t *id, Long64_t *size, Long_t *flags,
                          Long_t *modtime) {
  if (!sourceManager_) return 1;
  if (id) *id = static_cast<Long_t>(std::hash<std::string>{}(sourceManager_->url()));
  if (size) *size = GetSize();
  if (flags) *flags = 0;
  if (modtime) *modtime = 0;
  return 0;
}

namespace rdf::xrd {
void registerXrdAdaptor() {
  static std::once_flag registered;
  std::call_once(registered, [] {
    if (!gROOT || !gROOT->GetPluginManager())
      throw std::runtime_error("ROOT's plugin manager is unavailable");
    gROOT->GetPluginManager()->AddHandler(
        "TFile", "^root:", "RDFXrdFile", "RDFXrdAdaptor",
        "RDFXrdFile(char const*,Option_t*,char const*,Int_t,Int_t)");
  });
}
} // namespace rdf::xrd
