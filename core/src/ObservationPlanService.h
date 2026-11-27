#pragma once
#include <api/IAnalysisService.h>
#include <memory>

namespace rdf::detail {
std::unique_ptr<IAnalysisService> createObservationPlan(ManagerContext &context);
void finishObservationPlan(const IDataFrameProvider &, unsigned loops, unsigned slots);
}
