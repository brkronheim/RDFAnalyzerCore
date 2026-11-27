#pragma once

#include <ROOT/RDataFrame.hxx>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

class IDataFrameProvider;

namespace rdf {
class BranchHandle;
namespace detail {
struct BranchState;
std::shared_ptr<const BranchState> observedChildFilter(const BranchHandle &,
    const std::vector<std::string> &, const std::string &);
}

// A snapshot pairs the actual RDF value with its lexical column namespace.
// There is no conversion from arbitrary RNode to a proven branch.
class BranchHandle {
    friend class ::IDataFrameProvider;
    const IDataFrameProvider *provider_;
    ROOT::RDF::RNode node_;
    std::shared_ptr<const detail::BranchState> state_;
    BranchHandle(const IDataFrameProvider &provider, ROOT::RDF::RNode node,
                 std::shared_ptr<const detail::BranchState> state)
        : provider_(&provider), node_(std::move(node)), state_(std::move(state)) {}
public:
    // A physical row filter on this branch alone. Analyzer::Filter supplies the
    // separate variation-union selection policy when that is the desired cut.
    template<class F>
    BranchHandle Filter(F predicate, const std::vector<std::string> &inputs, const std::string &label = {}) const {
        using Args = typename ROOT::TypeTraits::CallableTraits<F>::arg_types_nodecay;
        if (inputs.size() != Args::list_size)
            throw std::invalid_argument("Branch filter requires exactly one named operand per predicate parameter");
        auto parent = node_;
        auto child = parent.Filter(std::move(predicate), inputs, label);
        return {*provider_, std::move(child), detail::observedChildFilter(*this, inputs, label)};
    }
    ROOT::RDF::RNode node() const { return node_; }
    const IDataFrameProvider &provider() const { return *provider_; }
    const std::shared_ptr<const detail::BranchState> &state() const { return state_; }
};

bool observationPlanEnabled(const IDataFrameProvider &provider) noexcept;
void observeProduct(const IDataFrameProvider &provider, const std::string &column,
                    const std::string &role, const std::string &kind, const std::string &detail,
                    const std::map<std::string, std::string> &attributes = {});

namespace detail {
bool fullObservationPlan(const IDataFrameProvider &provider) noexcept;
std::shared_ptr<const BranchState> captureBranchState(const IDataFrameProvider &);
void restoreBranchState(const BranchHandle &);
void observeRawAssignment(const IDataFrameProvider &);
void observeInputSchema(IDataFrameProvider &);
void commitObservedFrame(IDataFrameProvider &, const ROOT::RDF::RNode &);
void observeBooking(const IDataFrameProvider &provider, std::string_view kind,
                    std::string_view name, const std::vector<std::string> &inputs,
                    std::string_view logical = {}, std::string_view label = {},
                    std::string_view role = {}, std::string_view detail = {},
                    const std::vector<std::string> &labels = {},
                    const std::map<std::string,std::string> &attributes = {});
}

// Compatibility overload. A provider alone does not identify the RDF node
// actually passed to Book: retain the declared inputs as weak evidence only.
inline void observeAction(const IDataFrameProvider &provider, const std::string &name,
                          const std::vector<std::string> &inputs,
                          const std::map<std::string, std::string> &outputKeys) {
    detail::observeBooking(provider, "action", name, inputs, {}, {}, "custom",
                           "custom action on raw node; branch unknown", {}, outputKeys);
}

// For actions booked on branch.node(), return their plan-local identity.
std::string observeAction(const BranchHandle &branch, const std::string &name,
                          const std::vector<std::string> &inputs,
                          const std::map<std::string,std::string> &outputKeys);
using LanePaths = std::map<std::string, std::vector<std::size_t>>;
void observeLane(const BranchHandle &branch, const std::string &action,
                 const std::string &label, const LanePaths &paths,
                 const std::map<std::string,std::string> &attributes = {});
}
