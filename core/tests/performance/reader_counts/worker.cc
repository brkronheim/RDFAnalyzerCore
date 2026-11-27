// Exact reader-count fixture for the release-pinned diagnostic adapters.
#include <ROOT/RDataFrame.hxx>
#include <TFile.h>
#include <TTree.h>

#include <stdexcept>
#include <string>
#include <vector>

int main(int argc, char **argv) {
   if (argc != 3) return 2;
   const auto slots = std::stoul(argv[1]);
   if (slots > 1) ROOT::EnableImplicitMT(slots);
   std::vector<std::string> files;
   for (unsigned f = 0; f < 8; ++f) {
      files.push_back(std::string(argv[2]) + "/events" + std::to_string(f) + ".root");
      TFile output(files.back().c_str(), "CREATE");
      if (output.IsZombie()) throw std::runtime_error("Fixture requires a fresh directory");
      TTree tree("Events", "Events");
      int weight = 0;
      tree.Branch("weight", &weight);
      tree.SetAutoFlush(16);
      for (unsigned i = 0; i < 128; ++i) {
         weight = i % 2 ? -1 : 2;
         tree.Fill();
      }
      tree.Write();
   }
   ROOT::RDataFrame df("Events", files);
   auto base = df.Define("base", [](int x) { return x; }, {"weight"});
   auto twice = base.Define("twice", [](int a, int b) { return a + b; }, {"base", "base"});
   auto a = twice.Sum<int>("twice");
   auto b = base.Sum<int>("base");
   auto c = base.Define("square", [](int x) { return x * x; }, {"base"}).Sum<int>("square");
   if (*a != 1024 || *b != 512 || *c != 2560 || df.GetNRuns() != 1)
      throw std::runtime_error("Unexpected signed sum, sumw2 or loop count");
}
