#include <ObservationPlan.h>
#include <detail/ProducerBooking.h>
#include <ProductDecision.h>
#include <TClassEdit.h>
#include <cstdlib>
#include <set>
#include <DataManager.h>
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
#include <unordered_set>
#include <unistd.h>

namespace rdf::detail {
// Snapshots are retained only by live branch handles. Forks copy the lexical
// bindings on the first divergent booking, never during event processing.
struct BranchState {
    std::string id, origin;
    std::shared_ptr<const char> graph;
    std::unordered_map<std::string, std::string> bindings, aliases;
    const std::string &canonical(const std::string &column) const {
        const auto it = aliases.find(column);
        return it == aliases.end() ? column : it->second;
    }
};
}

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
    IDataFrameProvider &provider_;
    static constexpr const char *schema = "rdf-observational-plan-v3";
    const ISystematicManager &systematics_;
    const std::string mode_, path_;
    Strings context_, provenance_;
    std::map<std::string, std::size_t> counts_;
    std::ostringstream records_;
    std::vector<std::string> products_;
    std::size_t size_ = 0, stage_ = 0;
    using Scope = rdf::detail::BranchState;
    using Inputs = std::vector<std::string>;
    std::shared_ptr<Scope> current_;
    std::unordered_set<std::string> sourceNames_;
    std::map<std::pair<std::string,std::string>,std::string> leaves_;
    std::unordered_map<std::string, Inputs> parents_;
    std::unordered_map<std::string, std::string> actionBranches_;
    unsigned branchSerial_ = 0, producerSerial_ = 0, actionSerial_ = 0, laneSerial_ = 0;
    struct Measurement {
        std::string producer, branch, physical, logical, label;
        std::shared_ptr<rdf::detail::EvaluationCounter> counter;
    };
    std::set<std::string> evaluationNames_;
    std::vector<Measurement> measurements_;
    bool evaluationTiming_ = false;

    // These two adjacent JSON fields form the separate runtime digest. They
    // never enter the deterministic records digest of an equivalent graph.
    std::string evaluationFields() const {
        auto unmatched = evaluationNames_;
        for (const auto &m : measurements_) unmatched.erase(m.physical);
        std::ostringstream out;
        out << "\"evaluation_unmatched\":";
        array(out, Inputs(unmatched.begin(), unmatched.end()));
        out << ",\"evaluations\":[";
        bool first = true;
        for (const auto &m : measurements_) {
            if (!first) out << ',';
            first = false;
            out << "{\"producer_id\":" << jsonString(m.producer)
                << ",\"branch_id\":" << jsonString(m.branch)
                << ",\"physical\":" << jsonString(m.physical)
                << ",\"logical\":" << jsonString(m.logical)
                << ",\"label\":" << jsonString(m.label) << ",\"slots\":[";
            std::uint64_t calls = 0, elapsed = 0;
            for (std::size_t i = 0; i < m.counter->slots.size(); ++i) {
                if (i) out << ',';
                const auto &slot = m.counter->slots[i];
                calls += slot.calls;
                elapsed += slot.elapsedNs;
                out << "{\"slot\":" << i << ",\"calls\":" << slot.calls;
                if (evaluationTiming_) out << ",\"elapsed_ns\":" << slot.elapsedNs;
                out << '}';
            }
            out << "],\"calls\":" << calls;
            if (evaluationTiming_) out << ",\"elapsed_ns\":" << elapsed;
            out << '}';
        }
        out << ']';
        return out.str();
    }

    bool written_ = false;
    struct Links {
        std::string id, branch, parent, filter, producer, action;
        Inputs inputs;
        const rdf::LanePaths *paths = nullptr;
        const Strings *roles = nullptr;
    };
    std::string nextProducer() { return "p" + std::to_string(++producerSerial_); }

    void emit(std::string_view kind, std::string_view name, const Inputs &inputs,
              std::string_view logical, std::string_view label, std::string_view role,
              std::string_view detail, const Inputs &labels, const Strings &attributes,
              const Links &links) {
        if (size_++) records_ << ',';
        auto quote = [](std::string_view s) { return jsonString(std::string(s)); };
        records_ << "{\"kind\":" << quote(kind) << ",\"name\":" << quote(name) << ",\"inputs\":";
        array(records_, inputs);
        records_ << ",\"logical\":" << quote(logical) << ",\"label\":" << quote(label)
                 << ",\"role\":" << quote(role) << ",\"detail\":" << quote(detail)
                 << ",\"stage\":" << stage_ << ",\"labels\":";
        array(records_, labels);
        records_ << ",\"attributes\":";
        fields(records_, attributes);
        const auto key = [&](const char *k,const std::string &v) {
            if (!v.empty()) records_ << ",\"" << k << "\":" << quote(v);
        };
        key("id",links.id); key("branch_id",links.branch); key("parent_branch_id",links.parent);
        key("filter_id",links.filter); key("producer_id",links.producer); key("action_id",links.action);
        if (!links.branch.empty()) {
            records_ << ",\"input_ids\":";
            array(records_,links.inputs);
        }
        if (links.paths) {
            records_ << ",\"paths\":{";
            bool first = true;
            for (const auto &[roleName,path] : *links.paths) {
                if (!first) records_ << ',';
                first = false;
                records_ << quote(roleName) << ":[";
                for (std::size_t i=0; i<path.size(); ++i) {
                    if (i) records_ << ',';
                    records_ << path[i];
                }
                records_ << ']';
            }
            records_ << "},\"roles\":";
            fields(records_, *links.roles);
        }
        records_ << '}';
    }

    void branch(const char *kind, bool inherit, const std::string &filter = {}) {
        auto next = std::make_shared<Scope>();
        Links links;
        links.branch = links.id = next->id = "b" + std::to_string(++branchSerial_);
        links.filter = filter;
        next->graph = current_ ? current_->graph : std::make_shared<char>();
        if (inherit) {
            links.parent = current_->id;
            next->origin = current_->origin;
            if (current_.unique()) {
                next->bindings = std::move(current_->bindings);
                next->aliases = std::move(current_->aliases);
            } else {
                next->bindings = current_->bindings;
                next->aliases = current_->aliases;
            }
        } else {
            next->origin = next->id;
        }
        current_ = std::move(next);
        emit("branch", {}, {}, {}, {}, {}, kind, {}, {}, links);
    }
    void writable() {
        if (!current_.unique()) branch("fork", true);
    }
    std::string resolve(const Scope &scope, const std::string &spelling) {
        const auto &column = scope.canonical(spelling);
        auto bound = scope.bindings.find(column);
        if (bound != scope.bindings.end()) return bound->second;
        auto [leaf,fresh] = leaves_.try_emplace({scope.origin,column});
        if (fresh) {
            Links links;
            links.id = leaf->second = nextProducer();
            links.branch = scope.origin;
            const bool source = scope.origin == "b1" && sourceNames_.count(column);
            emit(source ? "source" : "opaque_input", column, {}, column, {}, {},
                 source ? "input schema" : "unobserved column binding", {}, {}, links);
        }
        return leaf->second;
    }
    Inputs resolve(const Scope &scope, const Inputs &columns) {
        Inputs refs;
        refs.reserve(columns.size());
        for (const auto &c : columns) refs.push_back(c.empty() ? "" : resolve(scope,c));
        return refs;
    }

public:
    Plan(ManagerContext &ctx, std::string mode, std::string path)
        : provider_(ctx.data), systematics_(ctx.systematics), mode_(std::move(mode)), path_(std::move(path)) {
        const auto &settings = ctx.config.getConfigMap();
        if (const auto it = settings.find("observationalPlanEvaluate"); it != settings.end()) {
            const auto &list = it->second;
            std::size_t begin = 0;
            do {
                const auto end = list.find(',', begin);
                const auto field = list.substr(begin, end - begin);
                const auto left = field.find_first_not_of(" \t\n\r");
                if (left == std::string::npos)
                    throw std::invalid_argument("observationalPlanEvaluate requires nonempty physical column names");
                evaluationNames_.insert(field.substr(left, field.find_last_not_of(" \t\n\r") - left + 1));
                if (end == std::string::npos) break;
                begin = end + 1;
            } while (begin <= list.size());
        }
        if (const auto it = settings.find("observationalPlanEvaluationTiming"); it != settings.end()) {
            if (it->second == "true" || it->second == "1") evaluationTiming_ = true;
            else if (it->second != "false" && it->second != "0")
                throw std::invalid_argument("observationalPlanEvaluationTiming must be true or false");
        }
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

    std::shared_ptr<rdf::detail::EvaluationCounter> selectEvaluation(const std::string &name, unsigned slots) const {
        if (!evaluationNames_.count(name)) return {};
        return std::make_shared<rdf::detail::EvaluationCounter>(slots, evaluationTiming_);
    }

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
        std::unordered_map<std::string, std::string> entries{
            {"observation.products.v1", productArray + "]"},
            {"observation.records_md5", ProvenanceService::hashString(records_.str())}};
        auto node = provider_.getDataFrame();
        entries.emplace("observation.run_summary", std::string(schema) + "/" + mode_ + "/" +
                        std::to_string(node.GetNRuns()) + "/" + std::to_string(node.GetNSlots()));
        if (!evaluationNames_.empty())
            entries.emplace("observation.evaluations_md5", ProvenanceService::hashString(evaluationFields()));
        return entries;
    }
    void recordWrittenProvenance(const std::unordered_map<std::string, std::string> &entries) {
        for (auto key : {"job.logical_id", "job.attempt_id", "config.hash", "filelist.hash",
                         "run.bundle_id", "run.execution_id", "service.counter.sample",
                         "observation.records_md5", "observation.evaluations_md5", "observation.run_summary"}) {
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

    std::shared_ptr<const Scope> capture() const { return current_; }
    void restore(const rdf::BranchHandle &saved) {
        if (current_ && (!saved.state() || saved.state()->graph != current_->graph)) {
            raw(); // Valid RDF handle acquired before observation started.
            return;
        }
        // The next write always forks when there are other handles.
        current_ = std::const_pointer_cast<Scope>(saved.state());
    }
    std::shared_ptr<const Scope> childFilter(const rdf::BranchHandle &saved,
                                             const Inputs &columns, const std::string &label) {
        // The lexical cursor is only borrowed while emitting this filter. Sibling
        // consumers of the provider must keep their original branch, even on error.
        struct Restore {
            std::shared_ptr<Scope> &cursor;
            std::shared_ptr<Scope> saved;
            ~Restore() { cursor = std::move(saved); }
        } guard{current_, current_};
        restore(saved);
        add("filter", label, columns, {}, {}, {}, "row filter", {}, {});
        return capture();
    }
    void raw() { if (current_) branch("opaque", false); }
    void seed(IDataFrameProvider &provider) {
        if (!full() || !provider.tracksBranchAssignments()) return;
        const auto *native = dynamic_cast<const DataManager *>(&provider);
        if (!native || !native->hasPristineInputScope()) {
            branch("opaque", false); // Raw pre-observation aliases/filters are invisible to ROOT column lists.
            return;
        }
        branch("root", false);
        auto node = provider.getDataFrame();
        for (const auto &name : node.GetColumnNames()) sourceNames_.insert(name);
        for (const auto &name : node.GetDefinedColumnNames()) sourceNames_.erase(name);
        sourceNames_.insert("rdfentry_");
        sourceNames_.insert("rdfslot_");
    }
    std::string action(const Scope *scope, std::string_view name, const Inputs &inputs,
                       const Strings &attributes) {
        ++counts_["action"];
        if (!full()) return {};
        Links links;
        if (scope) {
            if (!current_ || scope->graph != current_->graph)
                throw std::logic_error("Action branch belongs to another observation plan");
            links.id = "a" + std::to_string(++actionSerial_);
            links.branch = scope->id;
            links.inputs = resolve(*scope,inputs);
            parents_[links.id] = links.inputs;
            actionBranches_[links.id] = links.branch;
        }
        emit("action", name, inputs, {}, {}, "custom", "custom RDF action", {}, attributes, links);
        return links.id;
    }
    void lane(const Scope *scope, const std::string &action, const std::string &label,
              const rdf::LanePaths &paths, const Strings &attributes) {
        if (!scope || action.empty()) return;
        if (!current_ || scope->graph != current_->graph || actionBranches_.at(action) != scope->id)
            throw std::logic_error("Packed lane must use its action's branch");
        Links links;
        links.id = "l" + std::to_string(++laneSerial_);
        links.action = action;
        links.branch = scope->id;
        Strings roles;
        for (const auto &[role,path] : paths) {
            auto id = action;
            for (const auto i : path) {
                const auto op = parents_.find(id);
                if (op == parents_.end() || i >= op->second.size()) { id.clear(); break; }
                id = op->second[i];
            }
            roles.emplace(role,id);
        }
        links.paths = &paths;
        links.roles = &roles;
        emit("lane", {}, {}, {}, label, {}, {}, {}, attributes, links);
    }
    void add(std::string_view kind, std::string_view name, const Inputs &inputs,
             std::string_view logical, std::string_view label, std::string_view role,
             std::string_view detail, const Inputs &labels, const Strings &attributes,
             std::shared_ptr<rdf::detail::EvaluationCounter> measurement = {}) {
        ++counts_[std::string(kind)];
        if (!full()) return;
        Links links;
        const bool producer = kind == "define" || kind == "redefine" || kind == "per_sample" ||
                              kind == "mask" || kind == "alias" || kind == "define_expression";
        const bool owned = current_ && !(kind == "action" && (role == "custom" || role == "skimSink"));
        if (owned) {
            if (producer) writable();
            links.branch = current_->id;
            if (producer || kind == "filter" || kind == "action" || kind == "action_input")
                links.inputs = resolve(*current_, inputs);
            if (producer) {
                links.id = nextProducer();
                parents_[links.id] = links.inputs;
                current_->bindings[std::string(name)] = links.id;
                // ROOT aliases (including aliases of aliases) read the canonical
                // target as bound on the consuming branch, including Redefine.
                if (kind == "alias") current_->aliases[std::string(name)] = current_->canonical(inputs.at(0));
            } else if (kind == "filter") {
                links.id = nextProducer();
                parents_[links.id] = links.inputs;
                branch("filter", true, links.id);
                links.branch = current_->id;
            } else if (kind == "action" || kind == "action_input") {
                links.action = "a" + std::to_string(actionSerial_ + 1);
                if (kind == "action") {
                    ++actionSerial_;
                    links.id = links.action;
                    parents_[links.id] = links.inputs;
                    actionBranches_[links.id] = links.branch;
                }
            } else if (kind != "opaque" && kind != "missing_required" && !name.empty()) {
                const auto physical = std::string(name);
                const auto it = current_->bindings.find(current_->canonical(physical));
                if (it != current_->bindings.end()) links.producer = it->second;
            }
        }
        if (measurement) {
            if (links.id.empty() || links.branch.empty())
                throw std::logic_error("Measured Define requires a structural producer and owner branch");
            measurements_.push_back({links.id, links.branch, std::string(name), std::string(logical),
                                     std::string(label), std::move(measurement)});
        }
        emit(kind,name,inputs,logical,label,role,detail,labels,attributes,links);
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
            out << "{\"schema\":" << jsonString(schema) << ",\"mode\":" << jsonString(mode_)
                << ",\"coverage\":\"partial\",\"stage_semantics\":\"booking order; use structural IDs when present\""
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
            out << '}';
            if (observed && !evaluationNames_.empty()) out << ',' << evaluationFields();
            out << ",\"records\":[" << records_.str() << "]}\n";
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
std::string observeAction(const BranchHandle &branch, const std::string &name,
                          const std::vector<std::string> &inputs, const Strings &outputs) {
    if (auto *plan = findPlan(branch.provider())) return plan->action(branch.state().get(), name, inputs, outputs);
    return {};
}
void observeLane(const BranchHandle &branch, const std::string &action, const std::string &label,
                 const LanePaths &paths, const Strings &attributes) {
    if (auto *plan = findPlan(branch.provider())) plan->lane(branch.state().get(),action,label,paths,attributes);
}
namespace detail {
std::shared_ptr<EvaluationCounter> selectEvaluation(const IDataFrameProvider &provider,
                                                    const std::string &output, unsigned slots) {
    if (auto *plan = findPlan(provider)) return plan->selectEvaluation(output, slots);
    return {};
}
ROOT::RDF::RNode finishDefinition(MeasuredBooking booking, const IDataFrameProvider *provider,
                                  const std::string &output, const std::vector<std::string> &inputs,
                                  const std::string &logical, const std::string &label) {
    if (provider) {
        if (auto *plan = findPlan(*provider))
            plan->add("define", output, inputs, logical, label, {}, {}, {}, {}, std::move(booking.counter));
    }
    return std::move(booking.node);
}
ProducerAttributes producerAttributes(std::string_view implementation, std::string_view module,
                                      const ProducerAttributes &resources) {
    ProducerAttributes attrs = resources;
    for (const auto &[key, value] : resources)
        if (key.compare(0, 9, "producer.") == 0)
            throw std::invalid_argument("Reserved producer contract attribute: " + key);
    attrs.emplace("producer.operation", "define");
    attrs.emplace("producer.implementation", implementation);
    if (!module.empty()) attrs.emplace("producer.module", module);
    return attrs;
}
std::string producerTypeName(const std::type_info &type) {
    int code = 0;
    std::unique_ptr<char, decltype(&std::free)> spelling(TClassEdit::DemangleTypeIdName(type, code), &std::free);
    return code == 0 && spelling ? spelling.get() : type.name();
}
ROOT::RDF::RNode finishDefinition(ProducerBooking booking, const IDataFrameProvider *provider,
                                  const std::string &output, const std::vector<std::string> &inputs,
                                  const std::string &logical, const std::string &label) {
    if (provider) {
        if (auto *plan = findPlan(*provider)) {
            plan->add("define", output, inputs, logical, label, {}, {}, {}, booking.attributes, std::move(booking.counter));
            if (booking.decision) booking.decision->record(*provider, output);
        }
    }
    return std::move(booking.node);
}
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
std::shared_ptr<const BranchState> captureBranchState(const IDataFrameProvider &provider) {
    if (auto *plan = findPlan(provider)) return plan->capture();
    return {};
}
std::shared_ptr<const BranchState> observedChildFilter(const BranchHandle &parent,
                                                       const std::vector<std::string> &columns,
                                                       const std::string &label) {
    if (auto *plan = findPlan(parent.provider())) return plan->childFilter(parent, columns, label);
    return {};
}
void restoreBranchState(const BranchHandle &saved) {
    if (auto *plan = findPlan(saved.provider())) plan->restore(saved);
}
void observeRawAssignment(const IDataFrameProvider &provider) {
    if (auto *plan = findPlan(provider)) plan->raw();
}
void observeInputSchema(IDataFrameProvider &provider) {
    if (auto *plan = findPlan(provider)) plan->seed(provider);
}
void commitObservedFrame(IDataFrameProvider &provider, const ROOT::RDF::RNode &node) {
    provider.installDataFrame(node);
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
    const auto evaluate = settings.find("observationalPlanEvaluate");
    if (evaluate != settings.end() && (mode == settings.end() || mode->second != "full"))
        throw std::invalid_argument("observationalPlanEvaluate requires observationalPlan: full");
    if (settings.count("observationalPlanEvaluationTiming") && evaluate == settings.end())
        throw std::invalid_argument("observationalPlanEvaluationTiming requires observationalPlanEvaluate");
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
        if (!input.read(header.data(), header.size()) || (header != prefix && header != "{\"schema\":\"rdf-observational-plan-v2\"," && header != "{\"schema\":\"rdf-observational-plan-v3\","))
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
