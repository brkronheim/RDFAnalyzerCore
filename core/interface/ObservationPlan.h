#pragma once

#include <map>
#include <string>
#include <string_view>
#include <vector>

class IDataFrameProvider;

namespace rdf {

// Observations describe bookings, never event-by-event evaluation.
bool observationPlanEnabled(const IDataFrameProvider &provider) noexcept;

void observeProduct(const IDataFrameProvider &provider, const std::string &column,
                    const std::string &role, const std::string &kind,
                    const std::string &detail,
                    const std::map<std::string, std::string> &attributes = {});

namespace detail {
bool fullObservationPlan(const IDataFrameProvider &provider) noexcept;
void observeBooking(const IDataFrameProvider &provider, std::string_view kind,
                    std::string_view name, const std::vector<std::string> &inputs,
                    std::string_view logical = {}, std::string_view label = {},
                    std::string_view role = {}, std::string_view detail = {},
                    const std::vector<std::string> &labels = {},
                    const std::map<std::string,std::string> &attributes = {});
}

// Call after a successful custom RDF booking, using its actual inputs and the
// same output keys as its writer. The callable body and any packed lanes stay opaque.
inline void observeAction(const IDataFrameProvider &provider, const std::string &name,
                          const std::vector<std::string> &inputs,
                          const std::map<std::string, std::string> &outputKeys) {
    detail::observeBooking(provider, "action", name, inputs, {}, {}, "custom",
                           "custom action; internal lane routing opaque", {}, outputKeys);
}
}
