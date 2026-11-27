// Only included in an explicitly instrumented, release-pinned diagnostic build.
#pragma once
#include <cstdint>
#include <string_view>

namespace rdf::reader_counts {
using Id = std::uint64_t;
enum class Kind { zero, define };
void registerDefine(const void *producer, std::string_view name, std::string_view type,
                    std::string_view variation);
Id count(const void *reader, const void *producer, unsigned slot, Kind kind,
         long long entry, bool current);
extern thread_local Id updating;
class UpdateScope {
   Id previous;
public:
   explicit UpdateScope(Id id) : previous(updating) { updating = id; }
   ~UpdateScope() { updating = previous; }
};
}
