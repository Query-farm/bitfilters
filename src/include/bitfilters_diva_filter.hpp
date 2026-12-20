#pragma once

#include "bitfilters_format.hpp"

namespace duckdb {

class ExtensionLoader;

void LoadDivaFilter(ExtensionLoader &loader);
bool DivaIsValidKeyFormat(const BitfilterKeyFormat &format);
BitfilterKeyFormat DivaKeyFormat(const LogicalType &type);
void DivaCheckProbeType(const BitfilterKeyFormat &format, const LogicalType &type, const char *function);
void DivaComputeKeys(Vector &values, Vector &keys, idx_t count);
unique_ptr<BitfilterProbe> DivaFilterOpen(const_data_ptr_t payload, idx_t size, const char *function,
                                          Allocator &allocator = Allocator::DefaultAllocator());

enum class DivaMode : uint8_t { RAW, AUTO, PLUS };

// Portable static adaptation of Diva's sampled boundaries and truncated infix
// stores. Sorted, distinct keys are consumed in groups of at most 1024. The
// infixes use Elias-Fano encoding; sampled boundaries use a flat directory.
// This is an experimental bitfilters format, not upstream Diva serialization.
class DivaBuilder {
public:
	explicit DivaBuilder(Allocator &allocator, uint8_t precision, DivaMode mode = DivaMode::RAW);
	~DivaBuilder();
	void Add(string_t key);
	idx_t Count() const;
	void Finish();
	idx_t SerializationSize() const;
	void Serialize(data_ptr_t out) const;

private:
	struct Impl;
	unique_ptr<Impl> impl;
};

} // namespace duckdb
