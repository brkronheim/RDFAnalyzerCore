#ifndef RDFANALYZER_INPUTREADGUARD_H
#define RDFANALYZER_INPUTREADGUARD_H

namespace rdf::detail {

// Reject synchronous input failures immediately. Errors from foreign ROOT
// threads are retained for the run's coverage check.
class InputReadGuard {
public:
  InputReadGuard();
  ~InputReadGuard();
  InputReadGuard(const InputReadGuard &) = delete;
  InputReadGuard &operator=(const InputReadGuard &) = delete;

  void verify() const;
};

} // namespace rdf::detail

#endif
