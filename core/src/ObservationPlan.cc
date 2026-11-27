#include <ObservationPlan.h>
#include "ObservationPlanService.h"
#include <ValidationReport.h>
#include <ProvenanceService.h>
#include <api/IConfigurationProvider.h>
#include <api/IOutputSink.h>
#include <api/IDataFrameProvider.h>
#include <exception>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <mutex>
#include <sstream>
#include <unordered_map>
#include <unistd.h>

namespace {
using Strings = std::map<std::string, std::string>;
using rdf::validation::detail::jsonString;

void array(std::ostream &out, const std::vector<std::string> &values) {
    out << '[';
    bool first = true;
    for (const auto &value : values) {
        if (!first) out << ',';
        out << jsonString(value);
        first = false;
    }
    out << ']';
}

void fields(std::ostream &out, const Strings &values) {
    out << '{';
    bool first = true;
    for (const auto &[key, value] : values) {
        if (!first) out << ',';
        out << jsonString(key) << ':' << jsonString(value);
        first = false;
    }
    out << '}';
}

class Plan;
std::mutex registryMutex;
std::unordered_map<const IDataFrameProvider *, Plan *> plans;
std::atomic<unsigned> active{0};

Plan *findPlan(const IDataFrameProvider &provider) noexcept {
    if (!active.load(std::memory_order_relaxed)) return nullptr;
    std::lock_guard<std::mutex> guard(registryMutex);
    auto it = plans.find(&provider);
    return it == plans.end() ? nullptr : it->second;
}

// Graph construction has one author per provider. Distinct analyzers can
// construct their independent graphs concurrently.
class Plan final : public IAnalysisService {
    const IDataFrameProvider &provider_;
    const ISystematicManager &systematics_;
    const std::string mode_, path_;
    Strings context_, provenance_;
    std::map<std::string, std::size_t> counts_;
    std::ostringstream records_;
    std::vector<std::string> products_;
    std::size_t size_ = 0, stage_ = 0;
    bool written_ = false;
public:
    Plan(ManagerContext &ctx, std::string mode, std::string path)
        : provider_(ctx.data), systematics_(ctx.systematics), mode_(std::move(mode)), path_(std::move(path)) {
        const auto &settings = ctx.config.getConfigMap();
        for (auto key : {"sample", "name", "sampleName", "year", "era", "dataset", "isData", "type", "dtype", "campaign", "cmsEra"}) {
            auto it = settings.find(key);
            if (it != settings.end()) context_.emplace(*it);
        }
        std::lock_guard<std::mutex> guard(registryMutex);
        if (!plans.emplace(&provider_, this).second)
            throw std::logic_error("Duplicate observation plan for dataframe provider");
        active.fetch_add(1, std::memory_order_relaxed);
    }
    ~Plan() override {
        if (!written_) {
            // Preserve the original exception even if the diagnostic sink fails.
            try { write(std::uncaught_exceptions() ? "interrupted" : "incomplete", 0, 0, false); }
            catch (const std::exception &e) { std::cerr << e.what() << '\n'; }
        }
        std::lock_guard<std::mutex> guard(registryMutex);
        plans.erase(&provider_);
        active.fetch_sub(1, std::memory_order_relaxed);
    }
    void initialize(ManagerContext &) override {}
    void finalize(ROOT::RDF::RNode &) override {}

    bool uses(const ISystematicManager &manager) const { return &systematics_ == &manager; }
    bool full() const { return mode_ == "full"; }
    std::unordered_map<std::string, std::string> collectProvenanceEntries() const override {
        if (!full()) return {};
        std::string productArray = "[";
        for (const auto &product : products_) {
            if (productArray.size() > 1) productArray += ',';
            productArray += product;
        }
        // Digest the exact compact JSON between the array brackets. This is a
        // booking fingerprint for matching completed native outputs, not a file checksum.
        return {{"observation.products.v1", productArray + "]"},
                {"observation.records_md5", ProvenanceService::hashString(records_.str())}};
    }
    void recordWrittenProvenance(const std::unordered_map<std::string, std::string> &entries) {
        for (auto key : {"job.logical_id", "job.attempt_id", "config.hash", "filelist.hash",
                         "run.bundle_id", "run.execution_id", "service.counter.sample",
                         "observation.records_md5"}) {
            auto it = entries.find(key);
            if (it != entries.end() && !it->second.empty()) provenance_.emplace(*it);
        }
    }
    void product(const std::string &column, const std::string &role, const std::string &kind,
                 const std::string &detail, const Strings &attributes) {
        add(kind, column, {}, column, {}, role, detail, {}, attributes);
        if (!full()) return;
        std::ostringstream row;
        row << "{\"kind\":" << jsonString(kind) << ",\"name\":" << jsonString(column)
            << ",\"role\":" << jsonString(role) << ",\"detail\":" << jsonString(detail)
            << ",\"attributes\":";
        fields(row, attributes);
        row << '}';
        products_.push_back(row.str());
    }

    void add(std::string_view kind, std::string_view name, const std::vector<std::string> &inputs,
             std::string_view logical, std::string_view label, std::string_view role,
             std::string_view detail, const std::vector<std::string> &labels, const Strings &attributes) {
        ++counts_[std::string(kind)];
        if (mode_ == "full") {
            if (size_) records_ << ',';
            auto quote = [](std::string_view s) { return jsonString(std::string(s)); };
            records_ << "{\"kind\":" << quote(kind) << ",\"name\":" << quote(name)
                     << ",\"inputs\":";
            array(records_, inputs);
            records_ << ",\"logical\":" << quote(logical) << ",\"label\":" << quote(label)
                     << ",\"role\":" << quote(role) << ",\"detail\":" << quote(detail)
                     << ",\"stage\":" << stage_ << ",\"labels\":";
            array(records_, labels);
            records_ << ",\"attributes\":";
            fields(records_, attributes);
            records_ << '}';
        }
        ++size_;
        if (kind == "filter") ++stage_;
    }

    void write(const char *status, unsigned loops, unsigned slots, bool observed) {
        // A reader sees a complete JSON document or the previous document.
        static std::atomic<unsigned long> serial{0};
        const auto temp = path_ + ".tmp." + std::to_string(getpid()) + "." + std::to_string(serial++);
        try {
            std::ofstream out;
            out.exceptions(std::ios::failbit | std::ios::badbit);
            out.open(temp);
            out << "{\"schema\":\"rdf-observational-plan-v1\",\"mode\":" << jsonString(mode_)
                << ",\"coverage\":\"partial\",\"stage_semantics\":\"observed filter booking order; branch identity unknown\""
                << ",\"status\":" << jsonString(status) << ",\"event_loops\":"
                << (observed ? std::to_string(loops) : "null") << ",\"slots\":"
                << (observed ? std::to_string(slots) : "null") << ",\"context\":";
            fields(out, context_);
            out << ",\"provenance\":";
            fields(out, provenance_);
            out << ",\"counts\":{";
            bool first = true;
            for (const auto &[kind, count] : counts_) {
                if (!first) out << ',';
                out << jsonString(kind) << ':' << count;
                first = false;
            }
            out << "},\"records\":[" << records_.str() << "]}\n";
            out.close();
            std::filesystem::rename(temp, path_);
            written_ = true;
        } catch (const std::exception &e) {
            std::error_code error;
            std::filesystem::remove(temp, error);
            throw std::runtime_error("Cannot write observational plan '" + path_ + "': " + e.what());
        }
    }
};
}

namespace rdf {
bool observationPlanEnabled(const IDataFrameProvider &provider) noexcept {
    return findPlan(provider) != nullptr;
}
void observeProduct(const IDataFrameProvider &provider, const std::string &column,
                    const std::string &role, const std::string &kind, const std::string &detail,
                    const Strings &attributes) {
    if (auto *plan = findPlan(provider))
        plan->product(column, role, kind, detail, attributes);
}
namespace detail {
bool fullObservationPlan(const IDataFrameProvider &provider) noexcept {
    auto *plan = findPlan(provider);
    return plan && plan->full();
}
void observeBooking(const IDataFrameProvider &provider, std::string_view kind, std::string_view name,
                    const std::vector<std::string> &inputs, std::string_view logical,
                    std::string_view label, std::string_view role, std::string_view detail,
                    const std::vector<std::string> &labels, const Strings &attributes) {
    if (auto *plan = findPlan(provider))
        plan->add(kind, name, inputs, logical, label, role, detail, labels, attributes);
}
void observeWrittenProvenance(const IDataFrameProvider &provider,
                             const std::unordered_map<std::string, std::string> &entries) {
    if (auto *plan = findPlan(provider)) plan->recordWrittenProvenance(entries);
}
void observeVariationMapping(const ISystematicManager &manager, const std::string &variable,
                             const std::string &label, const std::string &physical) {
    if (!active.load(std::memory_order_relaxed)) return;
    Plan *found = nullptr;
    {
        std::lock_guard<std::mutex> guard(registryMutex);
        for (const auto &entry : plans) {
            if (entry.second->uses(manager)) {
                found = entry.second;
                break;
            }
        }
    }
    if (found) found->add("mapping", physical, {}, variable, label, "systematics",
                          "registered physical name; producer ownership unknown", {}, {});
}
std::unique_ptr<IAnalysisService> createObservationPlan(ManagerContext &context) {
    const auto &settings = context.config.getConfigMap();
    const auto mode = settings.find("observationalPlan");
    if (mode == settings.end() || mode->second == "disabled") return {};
    if (mode->second != "full" && mode->second != "summary")
        throw std::invalid_argument("observationalPlan must be disabled, summary or full");
    const auto path = settings.find("observationalPlanFile");
    if (path == settings.end() || path->second.empty())
        throw std::invalid_argument("observationalPlanFile is required for enabled observationalPlan");
    for (const auto &output : {context.skimSink.resolveOutputFile(context.config, OutputChannel::Skim),
                               context.metaSink.resolveOutputFile(context.config, OutputChannel::Meta)}) {
        if (!output.empty() &&
            std::filesystem::weakly_canonical(std::filesystem::absolute(output)) ==
            std::filesystem::weakly_canonical(std::filesystem::absolute(path->second)))
            throw std::invalid_argument("observationalPlanFile collides with output " + output);
    }
    if (std::filesystem::exists(path->second)) {
        // Never replace physics inputs, ROOT products, or unrelated JSON.
        // Existing plans from this schema may be replaced by an atomic retry.
        constexpr std::string_view prefix = "{\"schema\":\"rdf-observational-plan-v1\",";
        std::ifstream input(path->second);
        std::string header(prefix.size(), ' ');
        if (!input.read(header.data(), header.size()) || header != prefix)
            throw std::invalid_argument("observationalPlanFile would replace an unrelated file: " + path->second);
    }
    return std::make_unique<Plan>(context, mode->second, path->second);
}
ObservationRunOutcome::ObservationRunOutcome(IDataFrameProvider &provider) noexcept
    : provider_(observationPlanEnabled(provider) ? &provider : nullptr),
      exceptions_(provider_ ? std::uncaught_exceptions() : 0) {}

ObservationRunOutcome::~ObservationRunOutcome() noexcept(false) {
    if (!provider_) return;
    auto *plan = findPlan(*provider_);
    if (!plan) return;
    if (std::uncaught_exceptions() > exceptions_) {
        try { plan->write("interrupted", 0, 0, false); }
        catch (const std::exception &e) { std::cerr << e.what() << '\n'; }
        return;
    }
    auto df = provider_->getDataFrame();
    plan->write("completed", df.GetNRuns(), df.GetNSlots(), true);
}
}
}
