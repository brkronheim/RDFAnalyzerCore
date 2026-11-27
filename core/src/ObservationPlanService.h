#pragma once
#include <api/IAnalysisService.h>
#include <memory>

namespace rdf::detail {
std::unique_ptr<IAnalysisService> createObservationPlan(ManagerContext &context);
void observeVariationMapping(const ISystematicManager &, const std::string &variable,
                             const std::string &label, const std::string &physical);
void finishObservationPlan(const IDataFrameProvider &, unsigned loops, unsigned slots);
}
