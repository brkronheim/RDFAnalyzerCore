// Diagnostic only. Included in Root640Registry.cc in a separate instrumented executable.
#include "ReaderCounts.hxx"
#include <atomic>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace rdf::reader_counts {
thread_local Id updating = 0;

namespace {
struct Node { Id id; std::string name, type, variation; };
struct Edge {
   const void *reader; // Identity only. The recorder never reads the pointee.
   Id producer, parent;
   unsigned slot;
   Kind kind;
   bool operator==(const Edge &r) const {
      return reader == r.reader && producer == r.producer && parent == r.parent &&
             slot == r.slot && kind == r.kind;
   }
};
struct Hash {
   std::size_t operator()(const Edge &edge) const {
      return (reinterpret_cast<std::uintptr_t>(edge.reader) >> 4) ^
             (edge.producer * 100003) ^ (edge.parent * 999983) ^
             (static_cast<std::size_t>(edge.slot) << 19) ^ static_cast<unsigned>(edge.kind);
   }
};
struct Counts {
   std::uint64_t calls = 0, hits = 0, consecutive = 0;
   long long last = std::numeric_limits<long long>::min();
};
struct Shard {
   std::unordered_map<const void *, Id> identities;
   Id generation = 0;
   std::unordered_map<Edge, Counts, Hash> edges;
};
struct Registry {
   std::mutex mutex;
   std::atomic<Id> generation{0};
   std::unordered_map<const void *, Id> identities;
   std::vector<Node> nodes;
   std::vector<std::unique_ptr<Shard>> shards;
};
Registry &registry() {
   // The exit callback outlives all ROOT handles and writes owned scalar data.
   static auto *registry = new Registry;
   return *registry;
}
Shard &shard() {
   static thread_local Shard *local = [] {
      auto &r = registry();
      std::lock_guard<std::mutex> lock(r.mutex);
      r.shards.emplace_back(std::make_unique<Shard>());
      return r.shards.back().get();
   }();
   return *local;
}
std::string field(const std::string &s) {
   std::string out;
   for (char c : s) {
      if (c == '\\') out += "\\\\";
      else if (c == '\n') out += "\\n";
      else if (c == '\r') out += "\\r";
      else if (c == '\t') out += "\\t";
      else out += c;
   }
   return out;
}
void writeCounts() {
   const char *prefix = std::getenv("RDF_READER_COUNTS");
   if (!prefix || !*prefix) return;
   auto &r = registry();
   std::ofstream nodes(std::string(prefix) + ".nodes.tsv");
   std::ofstream edges(std::string(prefix) + ".edges.tsv");
   nodes << "native_id\tcolumn\tvalue_type\tvariation\n";
   for (const auto &n : r.nodes)
      nodes << n.id << '\t' << field(n.name) << '\t' << field(n.type) << '\t' << field(n.variation) << '\n';
   edges << "shard\treader\tnative_id\tparent_id\tslot\tkind\tcalls\tstamp_hits\tsame_edge_entry\n";
   std::unordered_map<const void *, Id> readers;
   for (std::size_t i = 0; i < r.shards.size(); ++i) {
      for (const auto &[key, v] : r.shards[i]->edges) {
         auto reader = readers.try_emplace(key.reader, readers.size() + 1).first->second;
         edges << i << '\t' << reader << '\t' << key.producer << '\t' << key.parent << '\t'
               << key.slot << '\t' << (key.kind == Kind::zero ? "ZeroReader" : "RDefineReader") << '\t'
               << v.calls << '\t' << v.hits << '\t' << v.consecutive << '\n';
      }
   }
   nodes.close(); edges.close();
   if (!nodes || !edges)
      std::cerr << "RDF reader diagnostic could not finish writing " << prefix << '\n';
}
}

void registerDefine(const void *p, std::string_view name, std::string_view type,
                    std::string_view variation) {
   static const auto onExit = std::atexit(writeCounts);
   (void)onExit;
   auto &r = registry();
   std::lock_guard<std::mutex> lock(r.mutex);
   auto id = static_cast<Id>(r.nodes.size() + 1);
   r.nodes.push_back({id, std::string(name), std::string(type), std::string(variation)});
   r.identities[p] = id;
   r.generation.fetch_add(1, std::memory_order_release);
}

Id count(const void *reader, const void *p, unsigned slot, Kind kind, long long entry, bool current) {
   auto &s = shard();
   auto &r = registry();
   const auto generation = r.generation.load(std::memory_order_acquire);
   if (generation != s.generation) {
      s.identities.clear(); // Native producer addresses can be reused by later graphs.
      s.generation = generation;
   }
   auto it = s.identities.find(p);
   if (it == s.identities.end()) {
      std::lock_guard<std::mutex> lock(r.mutex);
      const auto bound = r.identities.find(p);
      it = s.identities.emplace(p, bound == r.identities.end() ? 0 : bound->second).first;
   }
   const auto id = it->second;
   auto &v = s.edges[{reader, id, updating, slot, kind}];
   v.consecutive += v.calls != 0 && v.last == entry;
   ++v.calls;
   v.hits += current;
   v.last = entry;
   return id;
}
} // namespace rdf::reader_counts
