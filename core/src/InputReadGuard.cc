#include "InputReadGuard.h"

#include <TError.h>
#include <array>
#include <cstdio>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>

#ifdef RDF_HAS_XRD_ADAPTOR
#include <XrdSourceManager.h>
#endif

namespace rdf::detail {
namespace {

// ROOT's error handler is process-wide and sees errors from IMT workers.
// Overlapping Analyzer runs conservatively reject their outputs on a read error.
std::mutex guardMutex;
unsigned activeGuards = 0;
thread_local unsigned localGuards = 0;
ErrorHandlerFunc_t previousHandler = nullptr;
std::array<char, 1024> firstFailure{};

bool isInputFailure(std::string_view location, std::string_view message) {
#ifdef RDF_HAS_XRD_ADAPTOR
  if (rdf::xrd::isBackgroundRead()) return false;
#endif
  return location == "RDFXrdFile::ReadForeground" ||
         ((location == "TBranch::GetBasket" ||
           location == "TBranchElement::GetBasket") &&
          message.find("badread=") != std::string_view::npos) ||
         (location == "TTreeProcessorMT::Process" &&
          message.find("error occurred while opening file") != std::string_view::npos);
}

void recordRootError(int level, Bool_t abort, const char *location, const char *message) {
  ErrorHandlerFunc_t forward;
  bool rejectOnThisThread = false;
  {
    const std::lock_guard<std::mutex> lock(guardMutex);
    forward = previousHandler;
    if (activeGuards && level >= kError && location && message &&
        isInputFailure(location, message)) {
      if (!firstFailure[0])
        std::snprintf(firstFailure.data(), firstFailure.size(), "%s: %s", location, message);
      // The adaptor emits this location only for demand reads on the
      // file-opening thread. An RDF slot can own that stack under IMT.
      rejectOnThisThread = !abort &&
          (localGuards != 0 || std::string_view(location) == "RDFXrdFile::ReadForeground");
    }
  }
  (forward ? forward : DefaultErrorHandler)(level, abort, location, message);
  // Unwind a synchronous reader before ROOT can decode the failed basket.
  // Other ROOT workers record the error for the run's coverage check.
  if (rejectOnThisThread)
    throw std::runtime_error(std::string("Input coverage is incomplete: ") + location + ": " + message);
}

} // namespace

InputReadGuard::InputReadGuard() {
  const std::lock_guard<std::mutex> lock(guardMutex);
  ++localGuards;
  if (activeGuards++ == 0) {
    firstFailure[0] = 0;
    previousHandler = SetErrorHandler(&recordRootError);
  }
}

InputReadGuard::~InputReadGuard() {
  const std::lock_guard<std::mutex> lock(guardMutex);
  --localGuards;
  if (--activeGuards == 0 && GetErrorHandler() == &recordRootError)
    SetErrorHandler(previousHandler);
}

void InputReadGuard::verify() const {
  const std::lock_guard<std::mutex> lock(guardMutex);
  if (firstFailure[0])
    throw std::runtime_error(std::string("Input coverage is incomplete: ") + firstFailure.data());
}

} // namespace rdf::detail
