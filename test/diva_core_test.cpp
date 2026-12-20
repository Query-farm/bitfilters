// Standalone property and malformed-payload test. See test/README.md for the
// sanitizer build command; the SQL suite covers DuckDB binding and encoding.
#include "bitfilters_diva_filter.hpp"

#include <algorithm>
#include <iostream>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

using namespace duckdb;

static void Require(bool value, const char *message) {
	if (!value) {
		throw std::runtime_error(message);
	}
}

int main() {
	std::mt19937_64 random(0xD17A);
	idx_t probes = 0, mutations = 0, refined = 0;
	for (auto mode : {DivaMode::RAW, DivaMode::PLUS, DivaMode::AUTO}) {
		for (idx_t trial = 0; trial < 80; trial++) {
			std::vector<std::string> keys;
			const idx_t count = trial < 4 ? trial + 1 : 900 + random() % 1500;
			const auto common = trial % 3 == 0 ? std::string(100, 'x') : std::string();
			auto make_key = [&]() {
				auto key = common;
				// Repetition after a changing prefix forces identical truncated
				// infixes. Mix absent bounds and actual keys in each run.
				if (trial % 5 == 4) {
					key += char(random() % 12);
					key += std::string(48, 'p');
					key += char(random() % 256);
					key += char(random() % 256);
					return key;
				}
				for (idx_t j = 0, length = random() % 40; j < length; j++) {
					key += char(random() % (trial % 2 ? 256 : 3));
				}
				return key;
			};
			for (idx_t i = 0; i < count; i++) {
				keys.push_back(make_key());
			}
			std::sort(keys.begin(), keys.end());
			const auto precision = uint8_t(4 + trial % 21);
			DivaBuilder builder(Allocator::DefaultAllocator(), precision, mode);
			for (auto &key : keys) {
				builder.Add(string_t(key));
			}
			keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
			Require(builder.Count() == keys.size(), "deduplication changed cardinality");
			builder.Finish();
			std::vector<data_t> payload(builder.SerializationSize());
			builder.Serialize(payload.data());
			auto probe = DivaFilterOpen(payload.data(), payload.size(), "property test");
			BitfilterInfo info;
			probe->Describe(info);
			refined += info.diva_tries;
			for (auto &key : keys) {
				Require(probe->ContainsOrdered(string_t(key)), "point false negative");
			}
			for (idx_t i = 0; i < 3000; i++) {
				auto left = i % 4 ? make_key() : keys[random() % keys.size()];
				auto right = i % 5 ? make_key() : keys[random() % keys.size()];
				if (left > right && i % 7) {
					std::swap(left, right);
				}
				auto first = std::lower_bound(keys.begin(), keys.end(), left);
				const bool exact = first != keys.end() && *first <= right;
				const bool maybe = probe->MayContainRange(string_t(left), string_t(right));
				Require(!exact || maybe, "range false negative");
				Require(left <= right || !maybe, "reversed interval accepted");
				probes++;
			}
			for (idx_t i = 0; i < 500; i++) {
				auto corrupted = payload;
				if (i % 5 == 0) {
					corrupted.resize(random() % corrupted.size());
				} else {
					for (idx_t j = 0; j < 1 + i % 4; j++) {
						corrupted[random() % corrupted.size()] ^= data_t(1 << (random() % 8));
					}
				}
				try {
					auto bad = DivaFilterOpen(corrupted.data(), corrupted.size(), "mutation test");
					for (idx_t j = 0; j < 10; j++) {
						auto key = make_key();
						bad->ContainsOrdered(string_t(key));
					}
				} catch (InvalidInputException &) {
				}
				mutations++;
			}
		}
	}
	Require(refined > 0, "no trie refinement exercised");
	std::cout << refined << " refined runs, " << probes << " oracle interval checks and " << mutations
	          << " payload mutations passed\n";
}
