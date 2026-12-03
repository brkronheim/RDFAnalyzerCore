#pragma once

#include <MeasuredDefine.h>
#include <ProductDecision.h>
#include <detail/ProducerBooking.h>

namespace rdf {
namespace detail {
template<class F, class... Args>
ProducerAttributes callableContract(IDataFrameProvider &provider, std::string_view module,
                                    const ProducerAttributes &resources, const std::vector<std::string> &inputs,
                                    ROOT::TypeTraits::TypeList<Args...>) {
    if (inputs.size() != sizeof...(Args))
        throw std::invalid_argument("DefineProducer requires exactly one named operand per callable parameter");
    if (!fullObservationPlan(provider)) return {};
    auto attrs = producerAttributes("cpp.callable", module, resources);
    attrs.emplace("producer.type_basis", "callable signature");
    attrs.emplace("producer.output_type", producerTypeName(typeid(std::invoke_result_t<F &, Args...>)));
    std::size_t index = 0;
    (attrs.emplace("producer.input_type." + std::to_string(index++), producerTypeName(typeid(Args))), ...);
    return attrs;
}

template<bool Measure, class F>
void bookProducer(IDataFrameProvider &provider, ISystematicManager &systematics,
                  const std::string &name, F function, const std::vector<std::string> &inputs,
                  std::string_view module, const ProducerAttributes &resources, const ProductDecision *decision) {
    using Args = typename ROOT::TypeTraits::CallableTraits<F>::arg_types_nodecay;
    const auto attrs = callableContract<F>(provider, module, resources, inputs, Args{});
    provider.DefineWithVariationsFromInputs(name, inputs, systematics,
        [&](ROOT::RDF::RNode node, const std::string &output, const std::vector<std::string> &physical) {
            if constexpr (Measure) {
                if (auto counter = selectEvaluation(provider, output, node.GetNSlots())) {
                    auto next = counter->timed ? defineCounted<true>(node, output, physical, function, counter, Args{})
                                               : defineCounted<false>(node, output, physical, function, counter, Args{});
                    return ProducerBooking{std::move(next), attrs, decision, std::move(counter)};
                }
            }
            return ProducerBooking{node.Define(output, function, physical), attrs, decision, {}};
        });
}
}

namespace detail {
// Resource-owning adapters derive these fields from the runtime object or loader.
template<class F>
void defineResourceProducer(IDataFrameProvider &provider, ISystematicManager &systematics,
                            const std::string &name, F function, const std::vector<std::string> &inputs,
                            std::string_view module, const ProducerAttributes &resources) {
    bookProducer<false>(provider, systematics, name, std::move(function), inputs, module, resources, nullptr);
}
}

/// Book typed C++ physics using the current provider branch and systematic mappings.
template<class F>
void DefineProducer(IDataFrameProvider &provider, ISystematicManager &systematics,
                    const std::string &name, F function, const std::vector<std::string> &inputs = {},
                    std::string_view module = {}) {
    detail::bookProducer<false>(provider, systematics, name, std::move(function), inputs, module, {}, nullptr);
}

template<class F>
Analyzer *DefineProducer(Analyzer &analyzer, const std::string &name, F function,
                         const std::vector<std::string> &inputs = {}, std::string_view module = {}) {
    DefineProducer(analyzer.getDataFrameProvider(), analyzer.getSystematicManager(),
                   name, std::move(function), inputs, module);
    return &analyzer;
}

/// Same typed contract for a deliberately selected evaluation-counter candidate.
template<class F>
Analyzer *DefineMeasuredProducer(Analyzer &analyzer, const std::string &name, F function,
                                 const std::vector<std::string> &inputs = {}, std::string_view module = {}) {
    detail::bookProducer<true>(analyzer.getDataFrameProvider(), analyzer.getSystematicManager(),
                               name, std::move(function), inputs, module, {}, nullptr);
    return &analyzer;
}

/// Book exactly one physical column. Useful when a provider already selected its state.
template<class F>
void DefineColumnProducer(IDataFrameProvider &provider, const std::string &name, F function,
                          const std::vector<std::string> &inputs = {}, std::string_view module = {}) {
    using Args = typename ROOT::TypeTraits::CallableTraits<F>::arg_types_nodecay;
    const auto attrs = detail::callableContract<F>(provider, module, {}, inputs, Args{});
    auto node = provider.getDataFrame().Define(name, std::move(function), inputs);
    detail::commitObservedFrame(provider, node);
    detail::finishDefinition({std::move(node), attrs, nullptr, {}}, &provider, name, inputs, name, {});
}

template<class F>
Analyzer *DefineProduct(Analyzer &analyzer, const std::string &name, F function,
                        const std::vector<std::string> &inputs, const ProductDecision &decision) {
    detail::bookProducer<false>(analyzer.getDataFrameProvider(), analyzer.getSystematicManager(),
                                name, std::move(function), inputs, decision.role, {}, &decision);
    return &analyzer;
}

class ActionHandle {
    BranchHandle branch_;
    std::string id_;

    ActionHandle(const BranchHandle &branch, std::string id) : branch_(branch), id_(std::move(id)) {}
    template<class... InputTypes, class Helper>
    friend auto BookAction(const BranchHandle &, const std::string &, Helper,
                           const std::vector<std::string> &, const std::map<std::string, std::string> &);
public:
    const BranchHandle &branch() const { return branch_; }
    bool observed() const { return !id_.empty(); }
    void observeLane(const std::string &label, const LanePaths &paths,
                     const std::map<std::string,std::string> &attributes = {}) const {
        rdf::observeLane(branch_, id_, label, paths, attributes);
    }
};

template<class Result>
struct BookedAction {
    Result result;
    ActionHandle action;
};

/// Output keys identify the products the surrounding persistence sink declares.
template<class... InputTypes, class Helper>
auto BookAction(const BranchHandle &branch, const std::string &name, Helper helper,
                const std::vector<std::string> &inputs, const std::map<std::string, std::string> &outputKeys) {
    if (inputs.size() != sizeof...(InputTypes))
        throw std::invalid_argument("BookAction requires exactly one named operand per input type");
    auto result = branch.node().template Book<InputTypes...>(std::move(helper), inputs);
    if (!detail::fullObservationPlan(branch.provider()))
        return BookedAction<decltype(result)>{std::move(result),
            ActionHandle(branch, rdf::observeAction(branch, name, inputs, outputKeys))};
    auto attrs = outputKeys;
    attrs["producer.operation"] = "book";
    attrs["producer.implementation"] = "cpp.action_helper";
    std::size_t index = 0;
    ((attrs["producer.input_type." + std::to_string(index++)] = detail::producerTypeName(typeid(InputTypes))), ...);
    return BookedAction<decltype(result)>{std::move(result),
        ActionHandle(branch, rdf::observeAction(branch, name, inputs, attrs))};
}
}
