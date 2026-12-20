// Optional core-only comparison against an external Grafite checkout. No
// Grafite source or dependency is shipped in the extension. See test/README.md.
#include "bitfilters_diva_filter.hpp"
#include "grafite/grafite.hpp"

#include <chrono>
#include <iostream>
#include <vector>

using namespace duckdb;
using Clock = std::chrono::steady_clock;

static string_t Key(uint64_t value, data_t (&bytes)[17]) {
	std::fill(bytes, bytes + 17, 0);
	bytes[0] = 1;
	for (idx_t i = 0; i < 8; i++) {
		bytes[16 - i] = data_t(value >> (i * 8));
	}
	return string_t(const_char_ptr_cast(bytes), 17);
}

static double Seconds(Clock::time_point start) {
	return std::chrono::duration<double>(Clock::now() - start).count();
}

int main() {
	constexpr idx_t N = 1000000, QUERIES = 200000;
	std::vector<uint64_t> keys;
	for (idx_t i = 0; i < N; i++) {
		keys.push_back(i * 1000);
	}
	auto start = Clock::now();
	DivaBuilder builder(Allocator::DefaultAllocator(), 8);
	for (auto key : keys) {
		data_t bytes[17];
		builder.Add(Key(key, bytes));
	}
	builder.Finish();
	std::vector<data_t> blob(builder.SerializationSize());
	builder.Serialize(blob.data());
	auto diva = DivaFilterOpen(blob.data(), blob.size(), "benchmark");
	const auto diva_build = Seconds(start);
	const auto diva_bytes = blob.size() + BITFILTERS_HEADER_SIZE;
	start = Clock::now();
	idx_t diva_rejected = 0;
	for (idx_t i = 0; i < QUERIES; i++) {
		data_t lo[17], hi[17];
		diva_rejected += !diva->MayContainRange(Key(i * 1000 + 10, lo), Key(i * 1000 + 20, hi));
	}
	const auto diva_probe = Seconds(start);
	start = Clock::now();
	grafite::filter<grafite::ef_sux_vector> grafite(keys.begin(), keys.end(), double(diva_bytes) * 8 / N);
	const auto grafite_build = Seconds(start);
	start = Clock::now();
	idx_t grafite_rejected = 0;
	for (idx_t i = 0; i < QUERIES; i++) {
		grafite_rejected += !grafite.query(i * 1000 + 10, i * 1000 + 20);
	}
	const auto grafite_probe = Seconds(start);
	std::cout << "filter,bytes,empty_ranges_rejected,build_seconds,probe_seconds\n"
	          << "diva," << diva_bytes << ',' << diva_rejected << ',' << diva_build << ',' << diva_probe << '\n'
	          << "grafite," << grafite.size() << ',' << grafite_rejected << ',' << grafite_build << ',' << grafite_probe
	          << '\n';
	for (auto key : keys) {
		data_t bytes[17];
		if (!diva->ContainsOrdered(Key(key, bytes)) || !grafite.query(key, key)) {
			throw std::runtime_error("point false negative");
		}
	}
}
