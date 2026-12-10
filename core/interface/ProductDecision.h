#pragma once

#include <ObservationPlan.h>
#include <stdexcept>

namespace rdf {

// A recipe selects this decision where it selects the callable or handles an
// unavailable input. The producer booking supplies the actual physical output.
enum class ProductState {
    Applied, Inapplicable, Disabled, IntentionalIdentity, AllowedFallback,
    MissingOptional, MissingRequired
};

inline const char *productStateName(ProductState state) {
    switch (state) {
    case ProductState::Applied: return "applied";
    case ProductState::Inapplicable: return "inapplicable";
    case ProductState::Disabled: return "disabled";
    case ProductState::IntentionalIdentity: return "intentional_identity";
    case ProductState::AllowedFallback: return "allowed_fallback";
    case ProductState::MissingOptional: return "missing_optional";
    case ProductState::MissingRequired: return "missing_required";
    }
    throw std::logic_error("Unknown RDF product decision");
}

struct ProductDecision {
    ProductState state;
    std::string role;
    std::string reason;
    std::map<std::string, std::string> attributes;

    void record(const IDataFrameProvider &provider, const std::string &physical) const {
        observeProduct(provider, physical, role, productStateName(state), reason, attributes);
    }
};

} // namespace rdf
