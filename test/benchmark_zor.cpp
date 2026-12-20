// Independent, benchmark-only implementation of the method in Limasset,
// ZOR Filters (SEA 2026), sections 2.2-2.6. No upstream ZOR code.
// The 8-bit primary is never queried without its 16-bit fallback.
#include "vendor/fastfilter/binaryfusefilter.h"
#include <algorithm>
#include <array>
#include <chrono>
#include <iostream>
#include <numeric>
#include <stdexcept>
#include <string>
#include <sys/resource.h>
#include <vector>

using namespace std;
using Clock = chrono::steady_clock;
using Keys = vector<uint64_t>;

static uint64_t Mix(uint64_t x) {
	x = (x ^ (x >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
	x = (x ^ (x >> 27)) * UINT64_C(0x94d049bb133111eb);
	return x ^ (x >> 31);
}

struct Baseline {
	binary_fuse8_t data {};
	size_t abandoned = 0, auxiliary = 0;
	explicit Baseline(Keys &keys) {
		if (!binary_fuse8_allocate(keys.size(), &data) || !binary_fuse8_populate(keys.data(), keys.size(), &data))
			throw runtime_error("Fuse8 build failed");
	}
	bool Contains(uint64_t key) const {
		return binary_fuse8_contain(key, &data);
	}
	size_t Bytes() const {
		return data.ArrayLength;
	}
	~Baseline() {
		binary_fuse8_free(&data);
	}
};

template <unsigned Arity, unsigned Bits>
struct Zor {
	static constexpr uint32_t SEGMENT = 1U << Bits;
	using Edge = array<uint32_t, Arity>;
	uint32_t starts;
	vector<uint8_t> cells;
	binary_fuse16_t fallback {};
	size_t abandoned = 0, auxiliary = 0;

	// Choose consecutive segments, then use separate bit fields of a second
	// hash for the offsets. Keep the low fingerprint byte out of routing.
	Edge Locations(uint64_t hash) const {
		const auto base = uint32_t(((hash >> 32) * starts) >> 32) * SEGMENT;
		const uint64_t offsets[] = {Mix(hash + 17), Mix(hash + 31)};
		Edge edge;
		for (unsigned j = 0; j < Arity; ++j)
			edge[j] = base + j * SEGMENT + ((offsets[j / 4] >> (Bits * (j % 4))) & (SEGMENT - 1));
		return edge;
	}

	uint8_t Residual(uint64_t key) const {
		auto hash = Mix(key + 1234567);
		uint8_t value = uint8_t(hash);
		for (auto v : Locations(hash))
			value ^= cells[v];
		return value;
	}
	bool Contains(uint64_t key) const {
		return Residual(key) == 0 || (auxiliary && binary_fuse16_contain(key, &fallback));
	}
	size_t Bytes() const {
		return cells.size() + 2ULL * fallback.ArrayLength;
	}
	~Zor() {
		binary_fuse16_free(&fallback);
	}

	explicit Zor(const Keys &keys) {
		const uint32_t n = keys.size();
		const uint32_t segments = max<uint32_t>(Arity, (n + SEGMENT - 1) / SEGMENT);
		starts = segments - Arity + 1;
		cells.resize(segments * SEGMENT);
		const uint32_t m = cells.size();
		vector<Edge> edges(n);
		vector<uint32_t> degree(m), offsets(m + 1), ids(size_t(n) * Arity);
		vector<uint8_t> live(n, 1);
		for (uint32_t i = 0; i < n; ++i) {
			edges[i] = Locations(Mix(keys[i] + 1234567));
			for (auto v : edges[i])
				++degree[v];
		}
		partial_sum(degree.begin(), degree.end(), offsets.begin() + 1);
		fill(degree.begin(), degree.end(), 0);
		for (uint32_t i = 0; i < n; ++i)
			for (auto v : edges[i])
				ids[offsets[v] + degree[v]++] = i;

		vector<pair<uint32_t, uint32_t>> order;
		vector<uint32_t> singles, pairs;
		Keys rest;
		auto enqueue = [&](uint32_t v) {
			if (degree[v] == 1)
				singles.push_back(v);
			if (degree[v] == 2)
				pairs.push_back(v);
		};
		for (uint32_t v = 0; v < m; ++v)
			enqueue(v);
		auto take = [&](vector<uint32_t> &queue, uint32_t wanted) {
			while (!queue.empty()) {
				auto v = queue.back();
				queue.pop_back();
				if (degree[v] == wanted)
					return v;
			}
			return m;
		};
		while (order.size() + rest.size() < n) {
			uint32_t v = take(singles, 1);
			if (v == m)
				v = take(pairs, 2);
			if (v == m) {
				// Rare residual cores of minimum degree greater than two.
				for (uint32_t j = 0; j < m; ++j)
					if (degree[j] && (v == m || degree[j] < degree[v]))
						v = j;
			}
			if (v == m)
				throw runtime_error("inconsistent core");
			// Deterministic tie break: keep the first live edge in input
			// order. Remove all other incident edges to the auxiliary.
			bool first = true;
			for (auto p = offsets[v]; p < offsets[v + 1]; ++p) {
				auto i = ids[p];
				if (!live[i])
					continue;
				live[i] = 0;
				if (first)
					order.emplace_back(i, v);
				else
					rest.push_back(keys[i]);
				first = false;
				for (auto u : edges[i]) {
					--degree[u];
					enqueue(u);
				}
			}
		}
		for (auto it = order.rbegin(); it != order.rend(); ++it)
			cells[it->second] = Residual(keys[it->first]);
		abandoned = rest.size();
		rest.erase(remove_if(rest.begin(), rest.end(), [&](uint64_t k) { return !Residual(k); }), rest.end());
		auxiliary = rest.size();
		if (auxiliary && (!binary_fuse16_allocate(auxiliary, &fallback) ||
		                  !binary_fuse16_populate(rest.data(), auxiliary, &fallback)))
			throw runtime_error("auxiliary Fuse16 build failed");
	}
};

template <class Filter>
static void Run(Keys &keys, uint32_t queries, uint64_t seed) {
	auto t = Clock::now();
	Filter filter(keys);
	double build_ms = chrono::duration<double, milli>(Clock::now() - t).count();
	rusage usage {};
	if (getrusage(RUSAGE_SELF, &usage))
		throw runtime_error("getrusage");
	uint64_t peak = usage.ru_maxrss;
#ifndef __APPLE__
	peak *= 1024;
#endif
	Keys absent(queries);
	for (uint32_t i = 0; i < queries; ++i)
		absent[i] = Mix(seed + 2ULL * i + 1);
	auto probe = [&](const Keys &items, size_t &hits) {
		auto start = Clock::now();
		for (auto key : items)
			hits += filter.Contains(key);
		return chrono::duration<double, nano>(Clock::now() - start).count() / items.size();
	};
	size_t positives = 0, fp = 0;
	double pos = probe(keys, positives);
	double neg = probe(absent, fp);
	if (positives != keys.size())
		throw runtime_error("false negative");
	cout << "{\"fingerprint_bytes\":" << filter.Bytes() << ",\"abandoned\":" << filter.abandoned
	     << ",\"auxiliary_keys\":" << filter.auxiliary << ",\"build_ms\":" << build_ms << ",\"peak_rss_bytes\":" << peak
	     << ",\"positive_ns\":" << pos << ",\"negative_ns\":" << neg << ",\"members_found\":" << positives
	     << ",\"false_positives\":" << fp << "}\n";
}

int main(int argc, char **argv) {
	if (argc != 5)
		throw runtime_error("usage: benchmark_zor variant keys queries seed");
	auto n = stoull(argv[2]), q = stoull(argv[3]);
	if (!n || !q || n > 10000000 || q > 100000000)
		throw runtime_error("unsupported size");
	auto seed = Mix(stoull(argv[4]));
	Keys keys(n);
	for (size_t i = 0; i < n; ++i)
		keys[i] = Mix(seed + 2 * i);
	string variant = argv[1];
	if (variant == "fuse")
		Run<Baseline>(keys, q, seed);
	else if (variant == "zor4-256")
		Run<Zor<4, 8>>(keys, q, seed);
	else if (variant == "zor4-1024")
		Run<Zor<4, 10>>(keys, q, seed);
	else if (variant == "zor4-4096")
		Run<Zor<4, 12>>(keys, q, seed);
	else if (variant == "zor8-256")
		Run<Zor<8, 8>>(keys, q, seed);
	else if (variant == "zor8-1024")
		Run<Zor<8, 10>>(keys, q, seed);
	else if (variant == "zor8-4096")
		Run<Zor<8, 12>>(keys, q, seed);
	else
		throw runtime_error("unknown variant");
}
