#pragma once

#include <ROOT/RDataFrame.hxx>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

class IDataFrameProvider;

namespace rdf::detail {

struct alignas(64) EvaluationSlot {
    std::uint64_t calls = 0;
    std::uint64_t elapsedNs = 0;
};

// One writer per ROOT slot while the loop runs. The plan reads these only
// after the event loop has returned; a worker interrupted mid-loop publishes no totals.
struct EvaluationCounter {
    explicit EvaluationCounter(unsigned nSlots, bool timing)
        : slots(nSlots), timed(timing) {}
    std::vector<EvaluationSlot> slots;
    const bool timed;
};

struct MeasuredBooking {
    ROOT::RDF::RNode node;
    std::shared_ptr<EvaluationCounter> counter;
};

std::shared_ptr<EvaluationCounter> selectEvaluation(const IDataFrameProvider &provider,
                                                     const std::string &output, unsigned slots);
ROOT::RDF::RNode finishDefinition(MeasuredBooking booking, const IDataFrameProvider *provider,
                                  const std::string &output, const std::vector<std::string> &inputs,
                                  const std::string &logical, const std::string &label);
}
