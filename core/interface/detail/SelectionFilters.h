#ifndef RDF_DETAIL_SELECTION_FILTERS_H
#define RDF_DETAIL_SELECTION_FILTERS_H
#include <ROOT/RDataFrame.hxx>
#include <map>
#include <string>
#include <utility>
#include <vector>

class IDataFrameProvider;

namespace rdf::detail {
// Internal row-union filter. Common small masks use compiled callables;
// arbitrary systematic inventories retain the expression fallback.
ROOT::RDF::RNode filterAnyMask(ROOT::RDF::RNode df,
                             const std::vector<std::string> &masks,
                             const std::string &label);

// Booked on one exact frame. The owner must clear this on every frame
// assignment, including assignments that only change the column bindings.
using SelectionNodes = std::map<std::pair<std::string, std::string>, ROOT::RDF::RNode>;

ROOT::RDF::RNode selectHistogramRows(IDataFrameProvider &provider,
                                   const ROOT::RDF::RNode &frame,
                                   const std::string &mask,
                                   const std::string &selection,
                                   SelectionNodes &booking);
}
#endif
