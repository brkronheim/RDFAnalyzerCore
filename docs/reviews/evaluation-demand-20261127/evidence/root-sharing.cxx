// Standalone ordinary ROOT check. Compile with root-config --cflags --libs.
#include <ROOT/RDataFrame.hxx>
#include <algorithm>
#include <iostream>
#include <string>
#include <vector>

struct alignas(64) Calls { unsigned nominal{}, shape{}, independent{}; };

int main(int argc, char **argv) {
  if (argc != 2) return 64;
  const auto slots = std::stoul(argv[1]);
  if (!slots) return 64;
  if (slots > 1) ROOT::EnableImplicitMT(slots);
  constexpr unsigned n = 60000;
  ROOT::RDataFrame rdf(n);
  std::vector<Calls> calls(rdf.GetNSlots());
  auto node = rdf.DefineSlot("nom", [&](unsigned s, ULong64_t e) {
    ++calls.at(s).nominal;
    return static_cast<double>(e);
  }, {"rdfentry_"}).DefineSlot("copy", [&](unsigned s, ULong64_t e) {
    ++calls.at(s).independent;
    return static_cast<double>(e);
  }, {"rdfentry_"}).DefineSlot("shape", [&](unsigned s, ULong64_t e) {
    ++calls.at(s).shape;
    return static_cast<double>(e) + 1.;
  }, {"rdfentry_"});
  auto even = node.Filter([](ULong64_t e){ return e % 2 == 0; }, {"rdfentry_"});
  auto thirds = node.Filter([](ULong64_t e){ return e % 3 == 0; }, {"rdfentry_"});
  auto a = even.Sum<double>("nom");
  auto b = thirds.Histo1D({"b","b",1,0.,n}, "nom");
  auto c = even.Sum<double>("copy");
  auto d = thirds.Sum<double>("shape");
  if (*a != *c || b->GetEntries() != n/3 || *d != 599990000. || rdf.GetNRuns()!=1) return 1;
  auto sum = [&](unsigned Calls::*field) {
    unsigned total = 0;
    for (const auto &row : calls) total += row.*field;
    return total;
  };
  const auto first = sum(&Calls::nominal);
  if (first != n/2+n/3-n/6 || sum(&Calls::independent)!=n/2 || sum(&Calls::shape)!=n/3) return 2;
  auto late = even.Sum<double>("nom");
  if (*late != *a || rdf.GetNRuns()!=2 || sum(&Calls::nominal)-first!=n/2) return 3;
  std::cout << "{\"slots\":" << slots << ",\"shared_first_loop\":" << first
            << ",\"copy_first_loop\":" << sum(&Calls::independent)
            << ",\"shape_first_loop\":" << sum(&Calls::shape)
            << ",\"shared_extra_second_loop\":" << sum(&Calls::nominal)-first
            << ",\"slots_with_work\":" << std::count_if(calls.begin(),calls.end(),
                 [](const Calls &row) {return row.nominal>0;}) << "}\n";
}
