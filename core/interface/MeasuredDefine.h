#pragma once

#include <analyzer.h>
#include <detail/EvaluationCounter.h>
#include <ROOT/TypeTraits.hxx>
#include <chrono>
#include <utility>

namespace rdf::detail {

template <bool Timed, typename F, typename... Args>
ROOT::RDF::RNode defineCounted(ROOT::RDF::RNode node, const std::string &output,
                               const std::vector<std::string> &inputs, F function,
                               const std::shared_ptr<EvaluationCounter> &counter,
                               ROOT::TypeTraits::TypeList<Args...>) {
    // Use the exact argument types of the original callable. ROOT supplies its
    // normal slot number outside the user-visible column list.
    return node.DefineSlot(output,
        [function = std::move(function), counter](unsigned slot, Args... args) mutable
            -> std::invoke_result_t<F &, Args...> {
            auto &state = counter->slots[slot];
            ++state.calls;
            if constexpr (Timed) {
                const auto start = std::chrono::steady_clock::now();
                decltype(auto) value = function(std::forward<Args>(args)...);
                state.elapsedNs += std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - start).count();
                return value;
            } else {
                return function(std::forward<Args>(args)...);
            }
        }, inputs);
}
}

namespace rdf {
/// An ordinary typed Define with opt-in, physical-booking-specific instrumentation.
template <typename F>
Analyzer *DefineMeasured(Analyzer &analyzer, const std::string &name, F function,
                         const std::vector<std::string> &inputs = {}) {
    auto &provider = analyzer.getDataFrameProvider();
    provider.DefineWithVariationsFromInputs(name, inputs, analyzer.getSystematicManager(),
        [&](ROOT::RDF::RNode node, const std::string &physical, const std::vector<std::string> &columns) {
            auto counter = detail::selectEvaluation(provider, physical, node.GetNSlots());
            if (!counter)
                return detail::MeasuredBooking{node.Define(physical, function, columns), {}};
            using Args = typename ROOT::TypeTraits::CallableTraits<F>::arg_types_nodecay;
            auto result = counter->timed
                ? detail::defineCounted<true>(node, physical, columns, function, counter, Args{})
                : detail::defineCounted<false>(node, physical, columns, function, counter, Args{});
            return detail::MeasuredBooking{std::move(result), std::move(counter)};
        });
    return &analyzer;
}
}
