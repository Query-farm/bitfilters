// Static experiment with the order-preserving coding idea in Diva++ section 4.1.
// Feed the existing Diva core directly. No upstream code or SQL format changes.
#include "bitfilters_diva_filter.hpp"
#include <algorithm>
#include <array>
#include <chrono>
#include <iostream>
#include <random>
#include <unordered_map>

namespace {
using namespace std;
using Clock = chrono::steady_clock;
using Keys = vector<string>;
using Counts = array<uint32_t, 257>;

struct Code {
	uint64_t value;
	unsigned length;
};
using Table = array<Code, 257>;

// Split ordered symbols at the most balanced frequency boundary, giving
// every byte and the end marker a positive weight, even on unseen inputs.
void Split(Table &out, const Counts &counts, unsigned begin, unsigned end, Code path) {
	if (begin + 1 == end) {
		out[begin] = path;
		return;
	}
	if (path.length == 64)
		throw runtime_error("code too long");
	uint64_t total = 0, left = 0, best = UINT64_MAX;
	unsigned pivot = begin + 1;
	for (unsigned i = begin; i < end; ++i)
		total += counts[i] + 1;
	for (unsigned i = begin + 1; i < end; ++i) {
		left += counts[i - 1] + 1;
		auto cost = max(left, total - left);
		if (cost < best) {
			best = cost;
			pivot = i;
		}
	}
	Split(out, counts, begin, pivot, {path.value * 2, path.length + 1});
	Split(out, counts, pivot, end, {path.value * 2 + 1, path.length + 1});
}

struct Model {
	int order;
	unordered_map<unsigned, Table> tables;
	unsigned Next(unsigned context, unsigned symbol) const {
		return order == 0 ? 0 : (context % 257) * 257 + symbol;
	}
	// Context 0 at start, bytes 1..256, end marker 0 sorts before
	// every continuation. Identical prefixes select identical tables.
	Model(int order, const Keys &keys) : order(order) {
		if (order < 0)
			return;
		unordered_map<unsigned, Counts> counts;
		for (const auto &s : keys) {
			unsigned context = 0;
			for (unsigned char c : s) {
				++counts[context][c + 1];
				context = Next(context, c + 1);
			}
			++counts[context][0];
		}
		for (auto &entry : counts)
			Split(tables[entry.first], entry.second, 0, 257, {0, 0});
	}

	string Encode(const string &s) const {
		if (order < 0)
			return s;
		unsigned context = 0, used = 0;
		uint8_t byte = 0;
		string out;
		for (size_t i = 0; i <= s.size(); ++i) {
			unsigned sym = i == s.size() ? 0 : 1 + uint8_t(s[i]);
			auto it = tables.find(context);
			Code code = it == tables.end() ? Code {sym, 9} : it->second[sym];
			context = Next(context, sym);
			for (unsigned b = code.length; b > 0; --b) {
				byte = uint8_t((byte << 1) | ((code.value >> (b - 1)) & 1));
				if (++used == 8) {
					out.push_back(char(byte));
					used = byte = 0;
				}
			}
		}
		if (used)
			out.push_back(char(byte << (8 - used)));
		return out;
	}
};

using Range = pair<string, string>;
void CheckOrder() {
	mt19937_64 gen(123);
	Keys keys = {"", string(1, 0), string(2, 0), "a", string("a\0", 2), string(1, char(255))};
	for (unsigned i = 0; i < 10000; ++i) {
		string s(i % 32, 'a');
		for (char &c : s)
			c = char(gen() % (i % 2 ? 256 : 4));
		keys.push_back(s);
	}
	for (int order : {0, 2}) {
		Model model(order, Keys(keys.begin(), keys.begin() + 100));
		auto sorted = keys;
		sort(sorted.begin(), sorted.end());
		sorted.erase(unique(sorted.begin(), sorted.end()), sorted.end());
		string prev;
		duckdb::DivaBuilder builder(duckdb::Allocator::DefaultAllocator(), 8);
		for (auto &s : sorted) {
			auto cur = model.Encode(s);
			if (cur <= prev)
				throw runtime_error("order violation");
			builder.Add(duckdb::string_t(cur));
			prev = cur;
		}
		builder.Finish();
		vector<uint8_t> bytes(builder.SerializationSize());
		builder.Serialize(bytes.data());
		auto f = duckdb::DivaFilterOpen(bytes.data(), bytes.size(), "order check");
		for (unsigned i = 0; i < 20000; ++i) {
			string lo = keys[gen() % keys.size()], hi = keys[gen() % keys.size()];
			if (lo > hi)
				swap(lo, hi);
			auto a = model.Encode(lo), b = model.Encode(hi);
			if (!f->MayContainRange(duckdb::string_t(a), duckdb::string_t(b)))
				throw runtime_error("range false negative");
		}
	}
}

string Key(const string &kind, uint64_t x) {
	if (kind == "binary") {
		string bytes(8, 0);
		for (unsigned i = 0; i < 8; ++i)
			bytes[7 - i] = char(x >> (i * 8));
		return bytes;
	}
	auto padded = [](uint64_t v) {
		string s = to_string(v);
		return string(16 - s.size(), '0') + s;
	};
	if (kind == "path")
		return "/org/" + padded(x / 64000) + "/accounts/active/invoices/" + padded(x % 64000);
	return "item/" + padded(x);
}

double Millis(Clock::time_point t) {
	return chrono::duration<double, milli>(Clock::now() - t).count();
}

// Feasibility model for static differentiation (Diva++ section 4.2).
// Count the topology and label bits of a compressed binary trie. No
// serialized trie or lookup structure is built. Keys here are fixed
// length or prefix-free, so a branch always exists between two keys.
unsigned Common(const string &a, const string &b) {
	unsigned i = 0;
	while (i < min(a.size(), b.size()) && a[i] == b[i])
		++i;
	if (i == min(a.size(), b.size()))
		return 8 * i;
	unsigned diff = uint8_t(a[i]) ^ uint8_t(b[i]);
	return 8 * i + __builtin_clz(diff) - 24;
}
unsigned Bit(const string &s, unsigned b) {
	return (uint8_t(s.at(b / 8)) >> (7 - b % 8)) & 1;
}

struct TrieCost {
	size_t unary = 0, gamma = 0;
	void Visit(const Keys &group, vector<unsigned> &depth, size_t first, size_t end, unsigned start, bool root) {
		if (first + 1 == end) {
			depth[first] = start;
			++unary;
			++gamma;
			return;
		}
		auto split = Common(group[first], group[end - 1]);
		auto labels = split - start;
		// Incoming direction after a fork is implicit. A top branch
		// can have zero incoming edges. Use gamma(path length + 1).
		auto length = labels + !root;
		unary += 1 + labels + (labels + 1);
		gamma += 1 + labels + 1 + 2 * (31 - __builtin_clz(length + 1));
		auto mid = first;
		while (mid < end && !Bit(group[mid], split))
			++mid;
		if (mid == first || mid == end)
			throw runtime_error("invalid trie split");
		Visit(group, depth, first, mid, split + 1, false);
		Visit(group, depth, mid, end, split + 1, false);
	}
};

struct Estimate {
	size_t collision_keys = 0, refined_keys = 0, rejected = 0;
	Estimate(const Model &model, const Keys &keys, const vector<Range> &gaps, unsigned precision) {
		for (size_t base = 0; base < keys.size(); base += 1024) {
			Keys group;
			for (size_t i = base; i < min(base + 1024, keys.size()); ++i)
				group.push_back(model.Encode(keys[i]));
			size_t n = group.size();
			unsigned width = Common(group.front(), group.back()) + precision;
			for (size_t k = 1; k < n; k *= 2)
				++width;
			vector<unsigned> depth(n, width);
			for (size_t first = 0, end; first < n; first = end) {
				end = first + 1;
				while (end < n && Common(group[first], group[end]) >= width)
					++end;
				auto count = end - first;
				if (count == 1)
					continue;
				collision_keys += count;
				TrieCost cost;
				cost.Visit(group, depth, first, end, width, true);
				// Retain one remainder. Reserve a mode bit and 8 bits
				// for the tail length. Excludes indexing and framing.
				size_t bits = 9 + min(cost.unary, cost.gamma), budget = (count - 1) * precision;
				if (bits <= budget) {
					refined_keys += count;
					for (auto i = first; i < end; ++i)
						depth[i] += (budget - bits) / count;
				} else
					fill(depth.begin() + first, depth.begin() + end, width);
			}
			// Only for known gaps between adjacent members. The nearest
			// two prefix intervals bound all others within this group.
			for (size_t i = 0; i < n && base + i < gaps.size(); ++i) {
				if (i + 1 == n) {
					++rejected; // exact group bounds
					continue;
				}
				auto &gap = gaps[base + i];
				auto a = model.Encode(gap.first), b = model.Encode(gap.second);
				rejected += Common(group[i], a) < depth[i] && Common(group[i + 1], b) < depth[i + 1];
			}
		}
	}
};

void Benchmark(const string &kind, size_t n, size_t queries) {
	Keys keys;
	vector<Range> gaps;
	for (size_t i = 0; i < n; ++i)
		keys.push_back(Key(kind, i * 1000));
	for (size_t i = 0; i < queries; ++i) {
		size_t j = i;
		auto lo = Key(kind, j * 1000 + 10), hi = Key(kind, j * 1000 + 20);
		if (!(keys[j] < lo && lo <= hi && hi < keys[j + 1]))
			throw runtime_error("invalid gap");
		gaps.emplace_back(lo, hi);
	}
	for (int order : {-1, 0, 2}) {
		auto t = Clock::now();
		Model model(order, keys);
		auto train = Millis(t);
		for (int p : {8, 16, 24}) {
			t = Clock::now();
			duckdb::DivaBuilder builder(duckdb::Allocator::DefaultAllocator(), p);
			for (const auto &s : keys) {
				auto k = model.Encode(s);
				builder.Add(duckdb::string_t(k));
			}
			builder.Finish();
			if (builder.Count() != n)
				throw runtime_error("key collision");
			vector<uint8_t> bytes(builder.SerializationSize());
			builder.Serialize(bytes.data());
			auto f = duckdb::DivaFilterOpen(bytes.data(), bytes.size(), "benchmark");
			auto build = Millis(t);
			t = Clock::now();
			size_t rejected = 0;
			for (const auto &gap : gaps) {
				auto a = model.Encode(gap.first), b = model.Encode(gap.second);
				rejected += !f->MayContainRange(duckdb::string_t(a), duckdb::string_t(b));
			}
			auto probe = Millis(t);
			for (const auto &s : keys) {
				auto k = model.Encode(s);
				if (!f->ContainsOrdered(duckdb::string_t(k)))
					throw runtime_error("point false negative");
			}
			Estimate estimate(model, keys, gaps, p);
			if (estimate.rejected < rejected || (!estimate.refined_keys && estimate.rejected != rejected))
				throw runtime_error("inconsistent modeled rejection");
			cout << kind << ',' << n << ',' << queries << ',' << order << ',' << p << ','
			     << bytes.size() + duckdb::BITFILTERS_HEADER_SIZE << ',' << model.tables.size() << ','
			     << model.tables.size() * sizeof(Table) << ',' << rejected << ',' << train << ',' << build << ','
			     << probe << ',' << estimate.collision_keys << ',' << estimate.refined_keys << ',' << estimate.rejected
			     << '\n';
		}
	}
}
} // namespace

int main(int argc, char **argv) {
	CheckOrder();
	bool quick = argc == 2 && string(argv[1]) == "--quick";
	cout << "workload,keys,gaps,order,precision,filter_bytes,contexts,table_bytes,rejected,train_ms,build_ms,probe_ms,"
	        "colliding_keys,modeled_refined_keys,modeled_rejected\n";
	for (string kind : {"padded", "path", "binary"})
		Benchmark(kind, quick ? 5000 : 1000000, quick ? 4000 : 200000);
}
