// Adapted from ROOT RDefineReader.hxx, Copyright CERN, LGPL-2.1.
#include <ROOT/RDF/RDefineReader.hxx>
#include "RootRuntimeVersion.hxx"
#ifdef RDF_READER_COUNTS
#include "ReaderCounts.hxx"
#endif
#include <stdexcept>

#if defined(_GLIBCXX_DEBUG) || !defined(__GLIBCXX__) || !_GLIBCXX_USE_CXX11_ABI
#error "The audited ROOT reader patch requires the ordinary libstdc++ ABI"
#endif

void *ROOT::Internal::RDF::RDefineReader::GetImpl(Long64_t entry)
{
   if (!rdf::root_compat::runtimeVersionMatches())
      throw std::runtime_error("ROOT reader optimization requires the exact ROOT runtime used to compile it");
   const bool current = fDefine.HasCurrentEntry(fSlot, entry);
#ifdef RDF_READER_COUNTS
   const auto id = rdf::reader_counts::count(this, &fDefine, fSlot, rdf::reader_counts::Kind::define, entry, current);
#endif
   if (!current) {
#ifdef RDF_READER_COUNTS
      rdf::reader_counts::UpdateScope context(id);
#endif
      fDefine.Update(fSlot, entry);
   }
   return fValuePtr;
}
