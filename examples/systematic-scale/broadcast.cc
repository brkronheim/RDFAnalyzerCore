#include <RDFColumnPacker.h>
#include <ROOT/RDataFrame.hxx>
#include <chrono>
#include <ctime>
#include <iostream>
#include <sys/resource.h>

int main(int argc, char **argv) {
  if (argc != 5) return 2;
  const auto lanes = std::stoul(argv[1]), distinct = std::stoul(argv[2]);
  const auto entries = std::stoul(argv[3]), actions = std::stoul(argv[4]);
  if (!distinct || distinct > lanes) return 2;

  const auto wall = [] { return std::chrono::duration<double>(
    std::chrono::steady_clock::now().time_since_epoch()).count(); };
  const auto cpu = [] { return std::clock() / double(CLOCKS_PER_SEC); };
  const auto rss = [] { rusage r{}; getrusage(RUSAGE_SELF, &r); return r.ru_maxrss; };
  ROOT::RDF::RNode df = ROOT::RDataFrame(entries);
  std::vector<std::string> inputs;
  for (size_t i = 0; i < distinct; ++i)
    df = df.Define("x" + std::to_string(i), [i](ULong64_t e) -> float {
      return 1.f + i + float(e % 3);
    }, {"rdfentry_"});
  for (size_t i = 0; i < lanes; ++i)
    inputs.push_back("x" + std::to_string(i % distinct));

  auto start = wall(), startCpu = cpu();
  for (size_t i = 0; i < actions; ++i) {
    auto ordered = inputs;
    std::rotate(ordered.begin(), ordered.begin() + i % distinct, ordered.end());
    df = rdfcolumnpacker::definePackedVector(df, "packet" + std::to_string(i), ordered,
                                            "Float_t", rdfcolumnpacker::PackingLayout::Scalars);
  }
  auto booked = wall(), bookedCpu = cpu();
  const auto bookingRss = rss();
  std::vector<ROOT::RDF::RResultPtr<double>> totals;
  for (size_t i = 0; i < actions; ++i) {
    const auto name = "checked" + std::to_string(i);
    totals.push_back(df.Define(name, [](const ROOT::RVecF &values) {
      double sum = 0;
      for (size_t j = 0; j < values.size(); ++j) sum += ((j % 7) + 1) * values[j];
      return sum;
    }, {"packet" + std::to_string(i)}).Sum<double>(name));
  }
  auto loop = wall(), loopCpu = cpu();
  for (auto &t : totals) {
    const auto sum = t.GetValue();
    std::cerr << "sum=" << sum << '\n';
  }
  std::cout << lanes << ',' << distinct << ',' << entries << ',' << actions << ','
            << booked-start << ',' << bookedCpu-startCpu << ',' << bookingRss << ','
            << wall()-loop << ',' << cpu()-loopCpu << ',' << rss() << '\n';
}
