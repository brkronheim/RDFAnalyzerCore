#include <ConfigurationManager.h>
#include <DataManager.h>
#include <DefaultLogger.h>
#include <NullOutputSink.h>
#include <Producer.h>
#include <RDFColumnPacker.h>
#include <SystematicManager.h>

#include <ROOT/RDataFrame.hxx>
#include <ROOT/RVec.hxx>
#include <TFile.h>
#include <TH1D.h>

#include <sys/resource.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <fstream>
#include <iostream>
#include <map>
#include <numeric>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
using Vector = ROOT::VecOps::RVec<double>;
constexpr unsigned bins = 16;
constexpr unsigned stride = bins + 2;

struct Sample {
    std::array<double, stride> sum{};
    std::array<double, stride> sum2{};
    unsigned entries = 0;
    void fill(double value, double weight) {
        const auto bin = value < 0 ? 0U : value >= bins ? bins + 1 : unsigned(value) + 1;
        sum[bin] += weight;
        sum2[bin] += weight * weight;
        ++entries;
    }
    void merge(const Sample &other) {
        for (unsigned bin = 0; bin < stride; ++bin) {
            sum[bin] += other.sum[bin];
            sum2[bin] += other.sum2[bin];
        }
        entries += other.entries;
    }
};

struct Lane {
    unsigned state;
    unsigned weight;
    unsigned label;
};

class PackedHist : public ROOT::Detail::RDF::RActionImpl<PackedHist> {
public:
    using Result_t = std::vector<Sample>;
    PackedHist(std::vector<Lane> lanes, unsigned states, unsigned slots)
        : lanes_(std::move(lanes)), states_(states),
          partial_(slots, Result_t(lanes_.size())), result_(std::make_shared<Result_t>(lanes_.size())) {}
    std::shared_ptr<Result_t> GetResultPtr() const { return result_; }
    std::string GetActionName() { return "synthetic shape bank"; }
    void Initialize() {}
    void InitTask(TTreeReader *, unsigned) {}
    void Exec(unsigned slot, const Vector &states, const Vector &weights) {
        auto &bank = partial_[slot];
        for (std::size_t index = 0; index < lanes_.size(); ++index) {
            const auto &lane = lanes_[index];
            if (states[lane.state + states_] != 0)
                bank[index].fill(states[lane.state], weights[lane.weight]);
        }
    }
    void Finalize() {
        for (const auto &bank : partial_)
            for (std::size_t index = 0; index < lanes_.size(); ++index)
                (*result_)[index].merge(bank[index]);
    }
private:
    std::vector<Lane> lanes_;
    unsigned states_;
    std::vector<Result_t> partial_;
    std::shared_ptr<Result_t> result_;
};

struct ClockSample {
    std::chrono::steady_clock::time_point wall = std::chrono::steady_clock::now();
    rusage resources{};
    ClockSample() { getrusage(RUSAGE_SELF, &resources); }
    static double seconds(timeval value) { return value.tv_sec + 1e-6 * value.tv_usec; }
    double cpu() const { return seconds(resources.ru_utime) + seconds(resources.ru_stime); }
};

void printPhase(const std::string &name, const ClockSample &before, const ClockSample &after) {
    std::cout << " " << name << "_wall=" << std::chrono::duration<double>(after.wall - before.wall).count()
              << " " << name << "_cpu=" << after.cpu() - before.cpu()
              << " " << name << "_hwm_kib=" << after.resources.ru_maxrss;
}

std::string labelName(unsigned label, unsigned states) {
    if (!label) return "Nominal";
    if (label < states) return "Shift" + std::to_string(label);
    return (label < states + 24 ? "Scale" : "PDF") + std::to_string(label - states);
}

double shifted(ULong64_t entry, unsigned state) {
    // A state permutes the angular component and also gets a distinct offset.
    // The cut on this physical input migrates in both directions.
    return double((entry + state) % 31) - 9 + std::ldexp(double(state), -8);
}

double signedWeight(ULong64_t entry, unsigned member) {
    const double generator = entry % 5 < 2 ? -1.0 : 1.0;
    return generator * (1.0 + std::ldexp(double((entry + 3 * member) % 127), -7));
}

std::string outputName(unsigned output) { return "shape_" + std::to_string(output); }

Sample expected(const Lane &lane, ULong64_t entries, unsigned depth) {
    Sample result;
    for (ULong64_t entry = 0; entry < entries; ++entry) {
        const double object = shifted(entry, lane.state);
        const double value = object + depth * 0.25;
        if (value < 0 || value > 7)
            result.fill(value, signedWeight(entry, lane.weight));
    }
    return result;
}

void verify(const Sample &got, const Sample &want, unsigned output) {
    if (got.entries != want.entries || got.sum != want.sum || got.sum2 != want.sum2)
        throw std::runtime_error("Signed histogram/flows differ for " + outputName(output));
}

void run(int argc, char **argv) {
    if (argc != 11)
        throw std::invalid_argument("usage: native entries L P O depth slots group config root route");
    const auto entries = std::stoull(argv[1]);
    const unsigned labels = std::stoul(argv[2]);
    const unsigned states = std::stoul(argv[3]);
    const unsigned outputs = std::stoul(argv[4]);
    const unsigned depth = std::stoul(argv[5]);
    const unsigned slots = std::stoul(argv[6]);
    const unsigned group = std::stoul(argv[7]);
    if (!labels || !states || states > labels || outputs < states || !depth || !slots || !group)
        throw std::invalid_argument("invalid scale or graph cardinality");
    const std::string route = argv[10];
    if (route != "packed" && route != "ordinary")
        throw std::invalid_argument("route must be packed or ordinary");
    TH1::AddDirectory(false);
    TH1::SetDefaultSumw2(true);
    if (slots > 1) ROOT::EnableImplicitMT(slots);
    const ClockSample start;
    Analyzer analyzer(std::make_unique<ConfigurationManager>(argv[8]),
                      std::make_unique<DataManager>(entries), {},
                      std::make_unique<SystematicManager>(), std::make_unique<DefaultLogger>(),
                      std::make_unique<NullOutputSink>(), std::make_unique<NullOutputSink>());
    auto &provider = analyzer.getDataFrameProvider();
    auto &systematics = analyzer.getSystematicManager();
    const auto source = provider.getDataFrame().GetColumnNames().size();
    const ClockSample setup;

    rdf::DefineColumnProducer(provider, "Object", [](ULong64_t entry) { return shifted(entry, 0); },
                              {"rdfentry_"}, "synthetic.shift");
    for (unsigned state = 1; state < states; ++state) {
        const auto label = labelName(state, states);
        const auto column = "Object_" + label;
        rdf::DefineColumnProducer(provider, column, [state](ULong64_t entry) { return shifted(entry, state); },
                                  {"rdfentry_"}, "synthetic.shift");
        systematics.registerVariationColumn("Object", label, column);
    }

    // Explicit logical inventory: replicas own members of one generator vector.
    // An identity mapping on the vector declares exact labels without inventing
    // one physical scalar weight column per member. The lane carries its index.
    const unsigned members = labels - states + 1;
    rdf::DefineMeasuredProducer(analyzer, "GeneratorWeights", [members](ULong64_t entry) {
        Vector weights(members);
        for (unsigned member = 0; member < members; ++member)
            weights[member] = signedWeight(entry, member);
        return weights;
    }, {"rdfentry_"}, "synthetic.generator");
    for (unsigned label = states; label < labels; ++label)
        systematics.registerVariationColumn("GeneratorWeights", labelName(label, states), "GeneratorWeights");
    const ClockSample seeded;

    std::string feature = "Object";
    for (unsigned step = 0; step < depth; ++step) {
        const auto name = step + 1 == depth ? "Reconstruction" : "Feature_" + std::to_string(step);
        rdf::DefineMeasuredProducer(analyzer, name, [](double value) { return value + 0.25; },
                                    {feature}, "synthetic.reconstruction");
        feature = name;
    }
    // Mask intentionally both migrates into and out of the nominal selection.
    rdf::DefineMeasuredProducer(analyzer, "Pass", [](double value) { return value < 0 || value > 7; },
                                {"Reconstruction"}, "synthetic.mask");
    analyzer.Filter("physical_selection", [](bool pass) { return pass; }, {"Pass"});
    const ClockSample propagated;

    std::vector<std::string> physicalColumns;
    for (unsigned state = 0; state < states; ++state)
        physicalColumns.push_back(systematics.getVariationColumnName("Reconstruction", labelName(state, states)));
    for (unsigned state = 0; state < states; ++state)
        physicalColumns.push_back(systematics.getSelectionMaskColumn(labelName(state, states)));

    std::vector<Lane> lanes;
    for (unsigned output = 0; output < outputs; ++output) {
        const unsigned label = output % labels;
        lanes.push_back({label < states ? label : 0, label < states ? 0 : label - states + 1, label});
    }
    auto unionCount = provider.getDataFrame().Count();
    std::vector<ROOT::RDF::RResultPtr<PackedHist::Result_t>> packed;
    std::vector<ROOT::RDF::RResultPtr<TH1D>> ordinary;
    std::vector<rdf::BranchHandle> selected;
    if (route == "packed") {
        provider.DefineFromInputs("PhysicsPacket", physicalColumns,
            [&](ROOT::RDF::RNode df, const std::string &name, const std::vector<std::string> &inputs) {
                return rdfcolumnpacker::definePackedVector(df, name, inputs, "double",
                                                           rdfcolumnpacker::PackingLayout::Scalars);
            });
        // This benchmark drives exactly two RVec readers per action. The
        // synthetic state packet itself is per event and shared across actions.
        const auto branch = provider.captureBranch();
        for (unsigned begin = 0; begin < outputs; begin += group) {
            const auto end = std::min(begin + group, outputs);
            std::vector<Lane> batch(lanes.begin() + begin, lanes.begin() + end);
            auto booked = rdf::BookAction<Vector, Vector>(
                branch, "group_" + std::to_string(begin), PackedHist(batch, states, slots),
                {"PhysicsPacket", "GeneratorWeights"}, {});
            if (booked.action.observed()) {
                for (unsigned offset = 0; offset < batch.size(); ++offset) {
                    const auto &lane = batch[offset];
                    booked.action.observeLane(labelName(lane.label, states),
                        {{"observable", {0, lane.state}}, {"selection", {0, lane.state + states}},
                         {"weight", {1}}}, {{"output_key", outputName(begin + offset)},
                                             {"weight_member", std::to_string(lane.weight)}});
                }
            }
            packed.push_back(std::move(booked.result));
        }
    } else {
        for (unsigned member = 0; member < members; ++member)
            rdf::DefineColumnProducer(provider, "Weight_" + std::to_string(member),
                                      [member](const Vector &weights) { return weights[member]; },
                                      {"GeneratorWeights"}, "synthetic.scalar_projection");
        const auto branch = provider.captureBranch();
        for (unsigned state = 0; state < states; ++state)
            selected.push_back(branch.Filter([](bool pass) { return pass; },
                                              {physicalColumns[state + states]}, "state_mask"));
        for (unsigned output = 0; output < outputs; ++output) {
            const auto &lane = lanes[output];
            const auto name = outputName(output);
            const std::vector<std::string> inputs =
                {physicalColumns[lane.state], "Weight_" + std::to_string(lane.weight)};
            const auto &scope = selected[lane.state];
            ordinary.push_back(scope.node().Histo1D<double, double>({name.c_str(), name.c_str(), bins, 0., bins},
                                                                    inputs[0], inputs[1]));
            rdf::observeAction(scope, name, inputs, {{"output_key", name}});
        }
    }
    const auto defineCount = provider.getDataFrame().GetColumnNames().size() - source;
    const ClockSample booked;
    const auto unionEntries = unionCount.GetValue();
    const ClockSample loop;
    analyzer.run();
    const ClockSample observed;

    // The event-loop timing excludes validation and ROOT object serialization.
    TFile file(argv[9], "RECREATE");
    if (file.IsZombie()) throw std::runtime_error("Cannot create ROOT output");
    std::vector<Sample> produced;
    produced.reserve(outputs);
    for (auto &bank : packed) {
        for (const auto &sample : bank.GetValue()) {
            const auto key = outputName(produced.size());
            TH1D hist(key.c_str(), key.c_str(), bins, 0., bins);
            for (unsigned bin = 0; bin < stride; ++bin) {
                hist.SetBinContent(bin, sample.sum[bin]);
                (*hist.GetSumw2())[bin] = sample.sum2[bin];
            }
            hist.SetEntries(sample.entries);
            hist.Write();
            produced.push_back(sample);
        }
    }
    for (auto &result : ordinary) {
        auto &hist = result.GetValue();
        hist.Write();
        Sample sample;
        sample.entries = hist.GetEntries();
        for (unsigned bin = 0; bin < stride; ++bin) {
            sample.sum[bin] = hist.GetBinContent(bin);
            sample.sum2[bin] = hist.GetSumw2()->At(bin);
        }
        produced.push_back(sample);
    }
    file.Close();
    const ClockSample persisted;

    ULong64_t fills = 0;
    for (unsigned output = 0; output < outputs; ++output) {
        verify(produced[output], expected(lanes[output], entries, depth), output);
        fills += produced[output].entries;
    }
    unsigned migratedIn = 0;
    unsigned migratedOut = 0;
    if (states > 1)
        for (ULong64_t entry = 0; entry < entries; ++entry) {
            const auto nominal = shifted(entry, 0) + depth * 0.25;
            const auto varied = shifted(entry, 1) + depth * 0.25;
            const bool nominalPass = nominal < 0 || nominal > 7;
            const bool variedPass = varied < 0 || varied > 7;
            migratedIn += !nominalPass && variedPass;
            migratedOut += nominalPass && !variedPass;
        }
    std::cout << "SCALE entries=" << entries << " L=" << labels << " P=" << states << " O=" << outputs
              << " slots=" << slots << " depth=" << depth << " route=" << route
              << " defines=" << defineCount << " filters=" << 1 + selected.size()
              << " actions=" << packed.size() + ordinary.size() + 2
              << " union_entries=" << unionEntries << " fills=" << fills
              << " weight_members=" << members << " unique_packet_inputs=" << 2 * states + 1
              << " sink_gets=" << (route == "packed" ? 2 * unionEntries * packed.size() : 2 * fills)
              << " packet_gets=" << (route == "packed" ? 2 * states * unionEntries : 0)
              << " migrated_in=" << migratedIn << " migrated_out=" << migratedOut
              << " rdf_loops=" << provider.getDataFrame().GetNRuns()
              << " producer_mappings=" << (states - 1) * (depth + 3) + members - 1
              << " mask_mappings=" << labels;
    printPhase("setup", start, setup);
    printPhase("seed", setup, seeded);
    printPhase("propagate", seeded, propagated);
    printPhase("sink_book", propagated, booked);
    printPhase("loop", booked, loop);
    printPhase("observation", loop, observed);
    printPhase("persist", observed, persisted);
    std::cout << '\n';
}
}

int main(int argc, char **argv) {
    try {
        run(argc, argv);
    } catch (const std::exception &error) {
        std::cerr << "systematic fixture failed: " << error.what() << '\n';
        return 1;
    }
}
