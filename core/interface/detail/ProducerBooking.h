#pragma once

#include <ObservationPlan.h>
#include <detail/EvaluationCounter.h>
#include <typeinfo>

namespace rdf {
struct ProductDecision;

namespace detail {
using ProducerAttributes = std::map<std::string, std::string>;

// This object exists only while attaching physical nodes. The execution callable
// captures neither the metadata nor its owner.
struct ProducerBooking {
    ROOT::RDF::RNode node;
    const ProducerAttributes &attributes;
    const ProductDecision *decision = nullptr;
    std::shared_ptr<EvaluationCounter> counter;
};

ROOT::RDF::RNode finishDefinition(ProducerBooking booked, const IDataFrameProvider *provider,
                                  const std::string &output, const std::vector<std::string> &inputs,
                                  const std::string &logical, const std::string &label);

ProducerAttributes producerAttributes(std::string_view implementation, std::string_view module,
                                      const ProducerAttributes &resources);
std::string producerTypeName(const std::type_info &type);
}
}
