#ifndef RDFANALYZER_INPUTREADGUARD_H
#define RDFANALYZER_INPUTREADGUARD_H

namespace rdf::detail {

// Record deserialization errors ROOT can report while the event loop continues.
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
