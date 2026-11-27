#include <MeasuredDefine.h>
#include <iostream>

// One fresh RDF graph per repetition with the same scalar callable in all modes.
int main() {
    constexpr unsigned long long entries = 2000000;
    ROOT::DisableImplicitMT();
    auto identity = [](ULong64_t entry) { return entry + 1; };
    for (unsigned round = 0; round != 6; ++round) {
        for (unsigned run = 0; run != 3; ++run) {
            unsigned mode = (round % 2 ? (2 - run) : run);
            ROOT::RDataFrame df(entries);
            auto counter = std::make_shared<rdf::detail::EvaluationCounter>(1, mode == 2);
            using Args = ROOT::TypeTraits::TypeList<ULong64_t>;
            ROOT::RDF::RNode node = mode == 2
                ? rdf::detail::defineCounted<true>(df, "x", {"rdfentry_"}, identity, counter, Args{})
                : mode == 1 ? rdf::detail::defineCounted<false>(df, "x", {"rdfentry_"}, identity, counter, Args{})
                            : ROOT::RDF::RNode(df.Define("x", identity, {"rdfentry_"}));
            auto sum = node.Sum<ULong64_t>("x");
            const auto begin = std::chrono::steady_clock::now();
            if (*sum != entries * (entries + 1) / 2) return 1;
            const auto duration = std::chrono::steady_clock::now() - begin;
            const auto slot = counter->slots[0];
            if (slot.calls != (mode ? entries : 0)) return 2;
            std::cout << round << " " << mode << " " << slot.calls << " " << slot.elapsedNs << " "
                      << std::chrono::duration_cast<std::chrono::nanoseconds>(duration).count() << "\n";
        }
    }
}
