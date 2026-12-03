#pragma once

#include <api/IDataFrameProvider.h>

namespace rdf::detail {

// Preserve the previous provider node if a sequence formerly built on a
// temporary RNode cannot be published. Successful definitions keep their
// individual structural identities and the same ROOT booking order.
template <typename Book>
void bookColumnsTogether(IDataFrameProvider &provider, Book book) {
    const auto parent = provider.captureBranch();
    try {
        book();
    } catch (...) {
        provider.restoreBranch(parent);
        throw;
    }
}

} // namespace rdf::detail
