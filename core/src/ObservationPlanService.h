#pragma once
#include <api/IAnalysisService.h>
#include <memory>

namespace rdf::detail {
std::unique_ptr<IAnalysisService> createObservationPlan(ManagerContext &context);
void observeVariationMapping(const ISystematicManager &, const std::string &variable,
                             const std::string &label, const std::string &physical);
// Publication follows every validation performed by run(), including checks
// added after individual sinks or provenance have completed.
class ObservationRunOutcome {
public:
    explicit ObservationRunOutcome(IDataFrameProvider &provider) noexcept;
    ~ObservationRunOutcome() noexcept(false);
    ObservationRunOutcome(const ObservationRunOutcome &) = delete;
    ObservationRunOutcome &operator=(const ObservationRunOutcome &) = delete;
private:
    IDataFrameProvider *provider_;
    int exceptions_;
};
}
