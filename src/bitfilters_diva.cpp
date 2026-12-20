#include "bitfilters_diva_filter.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"

#include <algorithm>
#include <array>
#include <cstring>

namespace duckdb {
namespace {

// The 32-byte DIVA header stores version, precision, log2 group size
// and table count, followed by u64 entry, group and block-byte counts.
// v1: blocks then u64 offsets. v2: code tables BEFORE the blocks, the
// same relative offsets, and optional tries after each group's lower
// array. Group count is split into u16 slots and u16 original entries.
// All multi-byte fields use little endian.
constexpr idx_t GROUP_KEYS = 1024;
constexpr idx_t SELECT_STRIDE = 32;
constexpr idx_t HEADER_BYTES = 32;
constexpr idx_t GROUP_HEADER_BYTES = 40;
constexpr uint8_t MIN_PRECISION = 4;
constexpr uint8_t MAX_PRECISION = 24;

uint64_t ReadLE(const_data_ptr_t data, idx_t bytes) {
	uint64_t result = 0;
	for (idx_t i = 0; i < bytes; i++) {
		result |= uint64_t(data[i]) << (8 * i);
	}
	return result;
}

void WriteLE(data_ptr_t data, uint64_t value, idx_t bytes) {
	for (idx_t i = 0; i < bytes; i++) {
		data[i] = data_t(value >> (8 * i));
	}
}

int Compare(string_t left, string_t right) {
	const auto length = MinValue(left.GetSize(), right.GetSize());
	const auto cmp = length ? memcmp(left.GetData(), right.GetData(), length) : 0;
	return cmp ? cmp : (left.GetSize() > right.GetSize()) - (left.GetSize() < right.GetSize());
}

uint32_t CommonPrefix(string_t left, string_t right) {
	const auto length = MinValue(left.GetSize(), right.GetSize());
	idx_t i = 0;
	while (i < length && left.GetData()[i] == right.GetData()[i]) {
		i++;
	}
	uint32_t result = uint32_t(i * 8);
	if (i < length) {
		auto difference = uint8_t(left.GetData()[i]) ^ uint8_t(right.GetData()[i]);
		for (uint8_t mask = 128; !(difference & mask); mask >>= 1) {
			result++;
		}
	}
	return result;
}

// Zero extension is monotone for binary strings, including embedded NULs and
// keys that are prefixes of other keys. Equal encodings only add false positives.
uint64_t Infix(string_t key, uint32_t prefix, uint32_t width) {
	uint64_t result = 0;
	for (uint32_t i = 0; i < width; i++) {
		const auto bit = uint64_t(prefix) + i;
		result <<= 1;
		if (bit / 8 < key.GetSize()) {
			result |= (uint8_t(key.GetData()[bit / 8]) >> (7 - bit % 8)) & 1;
		}
	}
	return result;
}

uint32_t QuotientBits(idx_t count) {
	uint32_t bits = 0;
	while ((idx_t(1) << bits) < count) {
		bits++;
	}
	return bits;
}

idx_t WordBytes(idx_t bits) {
	return ((bits + 63) / 64) * 8;
}

uint32_t Popcount(uint64_t value) {
	uint32_t result = 0;
	while (value) {
		value &= value - 1;
		result++;
	}
	return result;
}

uint32_t TrailingZeros(uint64_t value) {
	D_ASSERT(value);
	uint32_t result = 0;
	while (!(value & 1)) {
		value >>= 1;
		result++;
	}
	return result;
}

// All variable-sized builder storage is charged to DuckDB's buffer allocator.
class DivaBuffer {
public:
	explicit DivaBuffer(Allocator &allocator_p) : allocator(allocator_p) {
	}
	template <size_t N>
	DivaBuffer(Allocator &allocator_p, data_t (&scratch)[N])
	    : data(scratch), allocator(allocator_p), capacity(N), local(scratch) {
	}
	~DivaBuffer() {
		if (data && data != local) {
			allocator.FreeData(data, capacity);
		}
	}
	DivaBuffer(const DivaBuffer &) = delete;
	DivaBuffer &operator=(const DivaBuffer &) = delete;

	idx_t Append(const void *source, idx_t count) {
		const auto offset = size;
		Resize(size + count);
		if (count) {
			memcpy(data + offset, source, count);
		}
		return offset;
	}
	void Resize(idx_t new_size) {
		if (new_size > NumericLimits<uint32_t>::Maximum()) {
			throw InvalidInputException("diva_filter: filter or key batch exceeds the BLOB size limit");
		}
		if (new_size > capacity) {
			const auto next = MaxValue(new_size, MaxValue<idx_t>(256, capacity * 2));
			if (data && data == local) {
				data = allocator.AllocateData(next);
				memcpy(data, local, size);
			} else {
				data = data ? allocator.ReallocateData(data, capacity, next) : allocator.AllocateData(next);
			}
			capacity = next;
		}
		size = new_size;
	}
	data_ptr_t data = nullptr;
	idx_t size = 0;

private:
	Allocator &allocator;
	idx_t capacity = 0;
	data_ptr_t local = nullptr;
};

// Static Diva++ adaptation (Eslami, Bercea and Dayan, section 4.1).
// One alphabetic code plus at most four frequent two-byte contexts.
// Serialize lengths in symbol order. The codewords are consecutive aligned
// intervals covering [0, 2^32), which also makes validation inexpensive.
constexpr idx_t SYMBOLS = 257;
constexpr idx_t MAX_TABLES = 5;
constexpr idx_t TABLE_BYTES = 4 + SYMBOLS;
using Histogram = std::array<uint32_t, SYMBOLS>;

void Bisect(const Histogram &counts, idx_t begin, idx_t end, uint8_t depth, data_ptr_t lengths) {
	if (end == begin + 1) {
		lengths[begin] = depth;
		return;
	}
	uint64_t sum = 0, left = 0, best = UINT64_MAX;
	idx_t split = begin + 1;
	for (idx_t i = begin; i < end; i++)
		sum += counts[i] + 1;
	for (idx_t i = begin + 1; i < end; i++) {
		left += counts[i - 1] + 1;
		const auto cost = MaxValue(left, sum - left);
		if (cost < best) {
			best = cost;
			split = i;
		}
	}
	Bisect(counts, begin, split, depth + 1, lengths);
	Bisect(counts, split, end, depth + 1, lengths);
}

uint64_t Cost(const Histogram &counts, const_data_ptr_t lengths) {
	uint64_t result = 0;
	for (idx_t i = 0; i < SYMBOLS; i++)
		result += uint64_t(counts[i]) * lengths[i];
	return result;
}

struct DivaCodes {
	idx_t tables = 0;
	uint32_t context[MAX_TABLES] {};
	const_data_ptr_t lengths[MAX_TABLES] {};
	AllocatedData words;

	void Open(Allocator &allocator, const_data_ptr_t data, idx_t count) {
		tables = count;
		words = allocator.Allocate(count * SYMBOLS * sizeof(uint32_t));
		auto codes = reinterpret_cast<uint32_t *>(words.get());
		for (idx_t t = 0; t < count; t++, data += TABLE_BYTES) {
			context[t] = uint32_t(ReadLE(data, 4));
			if ((t == 0) != (context[t] == 0) || context[t] >= SYMBOLS * SYMBOLS)
				throw InvalidInputException("invalid Diva++ context");
			for (idx_t j = 0; j < t; j++) {
				if (context[t] == context[j])
					throw InvalidInputException("duplicate Diva++ context");
			}
			lengths[t] = data + 4;
			uint64_t cursor = 0;
			for (idx_t i = 0; i < SYMBOLS; i++) {
				const auto len = lengths[t][i];
				if (!len || len > 32)
					throw InvalidInputException("invalid Diva++ code length");
				const auto step = uint64_t(1) << (32 - len);
				if (cursor % step)
					throw InvalidInputException("unaligned Diva++ code");
				codes[t * SYMBOLS + i] = uint32_t(cursor >> (32 - len));
				cursor += step;
			}
			if (cursor != (uint64_t(1) << 32))
				throw InvalidInputException("incomplete Diva++ code");
		}
	}

	// Encode the end marker before zero padding. At the first differing
	// symbol both strings use the same code, even for unseen query bytes.
	string_t Append(string_t key, DivaBuffer &out) const {
		const auto start = out.size;
		auto codes = reinterpret_cast<const uint32_t *>(words.get());
		uint32_t prev = 0;
		uint64_t bits = 0;
		unsigned used = 0;
		for (idx_t i = 0; i <= key.GetSize(); i++) {
			const auto sym = i == key.GetSize() ? 0 : 1 + uint8_t(key.GetData()[i]);
			idx_t t = tables - 1;
			while (t && context[t] != prev)
				--t;
			prev = (prev % SYMBOLS) * SYMBOLS + sym;
			const auto len = lengths[t][sym];
			bits = (bits << len) | codes[t * SYMBOLS + sym];
			used += len;
			while (used >= 8) {
				used -= 8;
				out.Resize(out.size + 1);
				out.data[out.size - 1] = data_t(bits >> used);
			}
		}
		if (used) {
			out.Resize(out.size + 1);
			out.data[out.size - 1] = data_t(bits << (8 - used));
		}
		if (out.size - start > (UINT32_MAX - 64) / 8)
			throw InvalidInputException("diva_filter: encoded key too large");
		return string_t(const_char_ptr_cast(out.data + start), uint32_t(out.size - start));
	}
};

// Train once, on at most 64 KiB of the first sorted batch. The fixed budget
// avoids a second pass over a spilled aggregate. A conditional code must
// pay for its own serialized table on the sample.
template <class GET>
void Train(Allocator &allocator, DivaMode mode, idx_t count, GET get, DivaBuffer &model, DivaCodes &codes) {
	if (mode == DivaMode::RAW || (mode == DivaMode::AUTO && count < 256))
		return;
	auto visit = [&](auto accept) {
		idx_t remaining = 65536;
		for (idx_t i = 0; i < count && remaining; i++) {
			auto k = get(i);
			uint32_t context = 0;
			for (idx_t j = 0; j <= k.GetSize() && remaining; j++, remaining--) {
				uint32_t sym = j == k.GetSize() ? 0 : 1 + uint8_t(k.GetData()[j]);
				accept(context, sym);
				context = (context % SYMBOLS) * SYMBOLS + sym;
			}
		}
	};
	Histogram global {};
	uint64_t raw = 0;
	visit([&](uint32_t, uint32_t sym) {
		++global[sym];
		if (sym)
			raw += 8;
	});
	data_t lengths[SYMBOLS];
	Bisect(global, 0, SYMBOLS, 0, lengths);
	if (mode == DivaMode::AUTO && Cost(global, lengths) + TABLE_BYTES * 8 >= raw)
		return;
	auto add = [&](uint32_t context) {
		const auto start = model.size;
		model.Resize(start + TABLE_BYTES);
		WriteLE(model.data + start, context, 4);
		memcpy(model.data + start + 4, lengths, SYMBOLS);
	};
	add(0);
	if (raw >= TABLE_BYTES * 8) {
		auto buffer = allocator.Allocate(SYMBOLS * SYMBOLS * sizeof(uint32_t));
		auto freq = reinterpret_cast<uint32_t *>(buffer.get());
		memset(freq, 0, SYMBOLS * SYMBOLS * sizeof(uint32_t));
		visit([&](uint32_t c, uint32_t) { ++freq[c]; });
		for (idx_t t = 1; t < MAX_TABLES; t++) {
			auto best = std::max_element(freq + 1, freq + SYMBOLS * SYMBOLS);
			if (*best < 128)
				break;
			const auto context = uint32_t(best - freq);
			*best = 0;
			Histogram hist {};
			visit([&](uint32_t c, uint32_t sym) {
				if (c == context)
					++hist[sym];
			});
			Bisect(hist, 0, SYMBOLS, 0, lengths);
			if (Cost(hist, lengths) + TABLE_BYTES * 8 < Cost(hist, model.data + 4))
				add(context);
		}
	}
	codes.Open(allocator, model.data, model.size / TABLE_BYTES);
}

// One shared infix replaces a run only when a compressed distinguishing
// trie fits in the discarded remainders. Preorder: a leaf is 1 and t tail
// bits. A branch is 0, gamma(skip+1), shared bits, then its zero and one
// children. The fork directions are implicit. Limit recursion for both
// adversarial strings and untrusted BLOBs. A run can always stay unrefined.
constexpr idx_t TRIE_HEADER = 5; // slot:u16, tail:u8, byte length:u16
constexpr unsigned MAX_DEPTH = 48;

struct TrieWriter {
	data_ptr_t data;
	idx_t limit;
	idx_t pos = 0;

	void Put(uint64_t value, unsigned bits) {
		for (unsigned i = bits; i && pos < limit; --i) {
			if (pos % 8 == 0)
				data[pos / 8] = 0;
			data[pos / 8] |= data_t(((value >> (i - 1)) & 1) << (pos % 8));
			pos++;
		}
	}

	template <class GET>
	bool Node(GET &get, idx_t first, idx_t end, uint32_t start, uint8_t tail, unsigned depth) {
		if (pos >= limit || depth > MAX_DEPTH)
			return false;
		auto key = get(first);
		if (first + 1 == end) {
			if (pos + 1 + tail > limit)
				return false;
			Put(1, 1);
			Put(Infix(key, start, tail), tail);
			return true;
		}
		const auto split = CommonPrefix(key, get(end - 1));
		if (split < start || split - start > limit - pos)
			return false;
		const auto skip = split - start;
		unsigned width = 1;
		for (auto x = skip + 1; x > 1; x >>= 1)
			width++;
		Put(0, 1);
		Put(skip + 1, 2 * width - 1);
		for (uint32_t i = start; i < split; i++)
			Put(Infix(key, i, 1), 1);
		idx_t mid = first;
		while (mid < end && !Infix(get(mid), split, 1))
			++mid;
		return first < mid && mid < end && Node(get, first, mid, split + 1, tail, depth + 1) &&
		       Node(get, mid, end, split + 1, tail, depth + 1);
	}
};

template <class GET>
bool Refine(DivaBuffer &tries, GET get, idx_t slot, idx_t first, idx_t end, uint32_t start, uint8_t precision) {
	const auto budget = ((end - first - 1) * precision) / 8;
	if (budget <= TRIE_HEADER)
		return false;
	auto offset = tries.size;
	tries.Resize(offset + budget);
	auto header = tries.data + offset;
	TrieWriter writer {header + TRIE_HEADER, (budget - TRIE_HEADER) * 8};
	if (!writer.Node(get, first, end, start, 0, 0)) {
		tries.Resize(offset);
		return false;
	}
	const auto tail = uint8_t((writer.limit - writer.pos) / (end - first));
	if (tail) {
		writer.pos = 0;
		if (!writer.Node(get, first, end, start, tail, 0))
			throw InternalException("Diva++ trie sizing failed");
	}
	WriteLE(header, slot, 2);
	header[2] = tail;
	const auto bytes = (writer.pos + 7) / 8;
	WriteLE(header + 3, bytes, 2);
	tries.Resize(offset + TRIE_HEADER + bytes);
	return true;
}

struct TrieReader {
	const_data_ptr_t data;
	idx_t limit;
	uint8_t tail;
	idx_t pos = 0;
	idx_t leaves = 0;

	unsigned Bit() {
		if (pos >= limit)
			throw InvalidInputException("truncated Diva++ trie");
		const auto bit = pos++;
		return (data[bit / 8] >> (bit % 8)) & 1;
	}

	// A missing bound means this subtree already lies inside that bound.
	// A differing path bit either removes a bound or excludes the subtree.
	// Even excluded branches are consumed to locate the next sibling.
	bool Node(uint32_t start, const string_t *lo, const string_t *hi, bool active, unsigned depth) {
		if (depth > MAX_DEPTH)
			throw InvalidInputException("Diva++ trie too deep");
		const auto leaf = Bit();
		uint32_t length = tail;
		if (!leaf) {
			unsigned zeros = 0;
			while (!Bit()) {
				if (++zeros > 15)
					throw InvalidInputException("invalid Diva++ trie path");
			}
			length = 1;
			for (unsigned i = 0; i < zeros; i++)
				length = length * 2 + Bit();
			length--;
		}
		if (length > limit - pos || start >= UINT32_MAX - length)
			throw InvalidInputException("invalid Diva++ path length");
		if (!active || (!lo && !hi)) {
			pos += length;
		} else {
			for (uint32_t i = 0; i < length; i++) {
				const auto bit = Bit();
				if (lo && bit != Infix(*lo, start + i, 1)) {
					active &= bit == 1;
					lo = nullptr;
				}
				if (hi && bit != Infix(*hi, start + i, 1)) {
					active &= bit == 0;
					hi = nullptr;
				}
			}
		}
		if (leaf) {
			leaves++;
			return active;
		}
		const auto split = start + length;
		const bool lower_one = lo && Infix(*lo, split, 1);
		const bool upper_zero = hi && !Infix(*hi, split, 1);
		const bool left = Node(split + 1, lo, upper_zero ? hi : nullptr, active && !lower_one, depth + 1);
		const bool right = Node(split + 1, lower_one ? lo : nullptr, hi, active && !upper_zero, depth + 1);
		return left || right;
	}
};

struct GroupView {
	const_data_ptr_t data;
	uint32_t count;
	uint32_t prefix;
	uint32_t quotient_bits;
	string_t minimum;
	string_t maximum;
	const_data_ptr_t selects;
	const_data_ptr_t upper;
	const_data_ptr_t lower;
	idx_t upper_bytes;
	idx_t lower_bytes;
	idx_t byte_size;

	explicit GroupView(const_data_ptr_t input) : data(input) {
		count = uint32_t(ReadLE(data, 2));
		prefix = uint32_t(ReadLE(data + 4, 4));
		const auto min_length = uint32_t(ReadLE(data + 8, 4));
		const auto max_length = uint32_t(ReadLE(data + 12, 4));
		quotient_bits = uint32_t(ReadLE(data + 16, 4));
		upper_bytes = ReadLE(data + 20, 4);
		lower_bytes = ReadLE(data + 24, 4);
		const auto select_count = ReadLE(data + 28, 4);
		byte_size = ReadLE(data + 32, 8);
		minimum = string_t(const_char_ptr_cast(data + GROUP_HEADER_BYTES), min_length);
		maximum = string_t(const_char_ptr_cast(data + GROUP_HEADER_BYTES + min_length), max_length);
		selects = data + GROUP_HEADER_BYTES + min_length + max_length;
		upper = selects + select_count * 2;
		lower = upper + upper_bytes;
	}

	uint64_t ValueAt(idx_t index, uint8_t precision) const {
		const auto sample = index / SELECT_STRIDE;
		idx_t position = ReadLE(selects + sample * 2, 2);
		idx_t remaining = index % SELECT_STRIDE;
		idx_t word = position / 64;
		auto bits = ReadLE(upper + word * 8, 8) & (UINT64_MAX << (position % 64));
		while (remaining >= Popcount(bits)) {
			remaining -= Popcount(bits);
			word++;
			D_ASSERT(word * 8 < upper_bytes);
			bits = ReadLE(upper + word * 8, 8);
		}
		while (remaining--) {
			bits &= bits - 1;
		}
		position = word * 64 + TrailingZeros(bits);
		const auto bit = index * precision;
		auto remainder = ReadLE(lower + (bit / 64) * 8, 8) >> (bit % 64);
		if (bit % 64 + precision > 64) {
			remainder |= ReadLE(lower + (bit / 64 + 1) * 8, 8) << (64 - bit % 64);
		}
		remainder &= (uint64_t(1) << precision) - 1;
		return ((position - index) << precision) | remainder;
	}

	bool MayContain(string_t left, string_t right, uint8_t precision) const {
		if (Compare(right, minimum) < 0 || Compare(left, maximum) > 0) {
			return false;
		}
		if (Compare(left, minimum) <= 0 || Compare(right, maximum) >= 0) {
			return true;
		}
		const auto low = Infix(left, prefix, quotient_bits + precision);
		const auto high = Infix(right, prefix, quotient_bits + precision);
		idx_t begin = 0, end = count;
		while (begin < end) {
			const auto middle = begin + (end - begin) / 2;
			if (ValueAt(middle, precision) < low) {
				begin = middle + 1;
			} else {
				end = middle;
			}
		}
		// At most the two boundary infixes require refinement. Any
		// interior infix guarantees a candidate regardless of its suffix.
		auto trie = lower + lower_bytes;
		const auto end_ptr = data + byte_size;
		while (begin < count) {
			auto value = ValueAt(begin, precision);
			if (value > high)
				return false;
			if (value > low && value < high)
				return true;
			while (trie < end_ptr && ReadLE(trie, 2) < begin)
				trie += TRIE_HEADER + ReadLE(trie + 3, 2);
			if (trie == end_ptr || ReadLE(trie, 2) != begin)
				return true;
			TrieReader reader {trie + TRIE_HEADER, ReadLE(trie + 3, 2) * 8, trie[2]};
			if (reader.Node(prefix + quotient_bits + precision, value == low ? &left : nullptr,
			                value == high ? &right : nullptr, true, 0))
				return true;
			begin++;
		}
		return false;
	}
};

class DivaProbe final : public BitfilterProbe {
public:
	DivaProbe(const_data_ptr_t payload, idx_t size, const char *function, Allocator &allocator_p)
	    : data(payload), allocator(allocator_p) {
		auto invalid = [&]() {
			throw InvalidInputException("%s: invalid experimental Diva filter BLOB", function);
		};
		if (size < HEADER_BYTES || memcmp(data, "DIVA", 4) || (data[4] != 1 && data[4] != 2) ||
		    data[5] < MIN_PRECISION || data[5] > MAX_PRECISION || data[6] != 10 ||
		    (data[4] == 1 ? data[7] != 0 : !data[7] || data[7] > MAX_TABLES)) {
			invalid();
		}
		precision = data[5];
		entries = ReadLE(data + 8, 8);
		groups = ReadLE(data + 16, 8);
		const auto block_bytes = ReadLE(data + 24, 8);
		const auto model_size = data[7] * TABLE_BYTES;
		if (model_size > size - HEADER_BYTES || block_bytes > size - HEADER_BYTES - model_size || !groups ||
		    groups > (size - HEADER_BYTES - model_size - block_bytes) / 8 ||
		    HEADER_BYTES + model_size + block_bytes + groups * 8 != size || !entries || groups > entries) {
			invalid();
		}

		if (model_size)
			codes.Open(allocator, data + HEADER_BYTES, data[7]);
		blocks = data + HEADER_BYTES + model_size;
		directory = blocks + block_bytes;
		idx_t consumed = 0, seen_entries = 0;
		string_t previous;
		for (idx_t i = 0; i < groups; i++) {
			if (ReadLE(directory + i * 8, 8) != consumed || block_bytes - consumed < GROUP_HEADER_BYTES) {
				invalid();
			}
			const auto ptr = blocks + consumed;
			const auto count = ReadLE(ptr, 2);
			const auto original = codes.tables ? ReadLE(ptr + 2, 2) : ReadLE(ptr, 4);
			const auto min_length = ReadLE(ptr + 8, 4), max_length = ReadLE(ptr + 12, 4);
			const auto quotient_bits = ReadLE(ptr + 16, 4);
			if (!count || count > original || original > GROUP_KEYS || (!codes.tables && count != original) ||
			    quotient_bits != QuotientBits(original)) {
				invalid();
			}
			const auto upper_bytes = WordBytes((idx_t(1) << quotient_bits) + count);
			const auto lower_bytes = WordBytes(count * precision);
			const auto select_count = (count + SELECT_STRIDE - 1) / SELECT_STRIDE;
			const auto base_size =
			    GROUP_HEADER_BYTES + min_length + max_length + select_count * 2 + upper_bytes + lower_bytes;
			const auto expected_size = ReadLE(ptr + 32, 8);
			if (expected_size < base_size || expected_size > block_bytes - consumed ||
			    ReadLE(ptr + 20, 4) != upper_bytes || ReadLE(ptr + 24, 4) != lower_bytes ||
			    ReadLE(ptr + 28, 4) != select_count ||
			    expected_size - base_size > ((original - count) * precision) / 8 || min_length > UINT32_MAX / 8 ||
			    max_length > UINT32_MAX / 8) {
				invalid();
			}
			GroupView group(ptr);
			if ((codes.tables && group.prefix > UINT32_MAX - 64) || Compare(group.minimum, group.maximum) > 0 ||
			    (i && Compare(previous, group.minimum) >= 0) ||
			    group.prefix != CommonPrefix(group.minimum, group.maximum)) {
				invalid();
			}
			// Check select checkpoints and the unary upper sequence before probes
			// use it. Lower bits are arbitrary fingerprints, like those of XOR.
			idx_t rank = 0;
			for (idx_t word = 0; word < upper_bytes / 8; word++) {
				auto bits = ReadLE(group.upper + word * 8, 8);
				while (bits) {
					const auto position = word * 64 + TrailingZeros(bits);
					if (rank >= count || position - rank >= (idx_t(1) << quotient_bits) ||
					    (rank % SELECT_STRIDE == 0 &&
					     ReadLE(group.selects + (rank / SELECT_STRIDE) * 2, 2) != position)) {
						invalid();
					}
					rank++;
					bits &= bits - 1;
				}
			}
			if (rank != count) {
				invalid();
			}
			auto trie = ptr + base_size;
			idx_t restored = count, next_slot = 0;
			while (trie < ptr + expected_size) {
				const auto remaining = idx_t(ptr + expected_size - trie);
				if (remaining < TRIE_HEADER)
					invalid();
				const auto slot = ReadLE(trie, 2), bytes = ReadLE(trie + 3, 2);
				if (slot < next_slot || slot >= count || bytes > remaining - TRIE_HEADER || trie[2] > precision)
					invalid();
				TrieReader reader {trie + TRIE_HEADER, bytes * 8, trie[2]};
				reader.Node(group.prefix + group.quotient_bits + precision, nullptr, nullptr, false, 0);
				if (reader.leaves < 2 || (reader.pos + 7) / 8 != bytes ||
				    (bytes + TRIE_HEADER) * 8 > (reader.leaves - 1) * precision)
					invalid();
				restored += reader.leaves - 1;
				next_slot = slot + 1;
				trie += TRIE_HEADER + bytes;
				tries++;
			}
			if (restored != original)
				invalid();
			previous = group.maximum;
			consumed += expected_size;
			seen_entries += original;
		}
		if (consumed != block_bytes || seen_entries != entries) {
			invalid();
		}
	}

	bool Contains(uint64_t) const override {
		throw InternalException("Diva probes require ordered keys");
	}
	void ContainsBatch(const uint64_t *, idx_t, bool *) const override {
		throw InternalException("Diva probes require ordered keys");
	}
	bool ContainsOrdered(string_t key) const override {
		return MayContainRange(key, key);
	}
	bool MayContainRange(string_t left, string_t right) const override {
		if (Compare(left, right) > 0) {
			return false;
		}
		if (!codes.tables)
			return Search(left, right);
		data_t small[256];
		DivaBuffer scratch(allocator, small);
		auto a = codes.Append(left, scratch);
		if (Compare(left, right) == 0)
			return Search(a, a);
		const auto len = a.GetSize();
		auto b = codes.Append(right, scratch);
		// Appending the right key can reallocate the scratch buffer.
		return Search(string_t(const_char_ptr_cast(scratch.data), len), b);
	}
	bool Search(string_t left, string_t right) const {
		idx_t begin = 0, end = groups;
		while (begin < end) {
			const auto middle = begin + (end - begin) / 2;
			GroupView group(blocks + ReadLE(directory + middle * 8, 8));
			if (Compare(group.maximum, left) < 0) {
				begin = middle + 1;
			} else {
				end = middle;
			}
		}
		return begin < groups &&
		       GroupView(blocks + ReadLE(directory + begin * 8, 8)).MayContain(left, right, precision);
	}
	void Describe(BitfilterInfo &info) const override {
		info.entries = entries;
		info.diva_mode = codes.tables ? "diva++" : "raw";
		info.diva_tables = codes.tables;
		info.diva_tries = tries;
		info.fingerprint_bits = precision;
		// No distribution-independent FPR claim for this experimental layout.
	}

private:
	const_data_ptr_t data;
	Allocator &allocator;
	DivaCodes codes;
	idx_t tries = 0;
	const_data_ptr_t blocks;
	const_data_ptr_t directory;
	idx_t entries;
	idx_t groups;
	uint8_t precision;
};

} // namespace

struct DivaBuilder::Impl {
	Impl(Allocator &allocator, uint8_t precision_p, DivaMode mode_p)
	    : keys(allocator), offsets(allocator), blocks(allocator), directory(allocator), model(allocator),
	      encoded(allocator), tries(allocator), allocator(allocator), mode(mode_p), precision(precision_p) {
		D_ASSERT(precision >= MIN_PRECISION && precision <= MAX_PRECISION);
	}
	string_t Key(idx_t index) const {
		const auto start = ReadLE(offsets.data + index * 8, 4);
		const auto length = uint32_t(ReadLE(offsets.data + index * 8 + 4, 4));
		return string_t(const_char_ptr_cast((encoding ? encoded.data : keys.data) + start), length);
	}
	void Flush() {
		auto count = offsets.size / 8;
		if (!count) {
			return;
		}
		if (!directory.size)
			Train(
			    allocator, mode, count, [&](idx_t i) { return Key(i); }, model, codes);
		if (codes.tables) {
			encoded.Resize(0);
			for (idx_t i = 0; i < count; i++) {
				const auto start = encoded.size;
				auto key = codes.Append(Key(i), encoded);
				WriteLE(offsets.data + i * 8, start, 4);
				WriteLE(offsets.data + i * 8 + 4, key.GetSize(), 4);
			}
			encoding = true;
		}
		const auto minimum = Key(0), maximum = Key(count - 1);
		const auto prefix = CommonPrefix(minimum, maximum);
		const auto quotient_bits = QuotientBits(count);
		const auto original = count;
		tries.Resize(0);
		if (codes.tables) {
			const auto width = quotient_bits + precision;
			idx_t slots = 0;
			for (idx_t first = 0, end; first < count; first = end) {
				const auto value = Infix(Key(first), prefix, width);
				end = first + 1;
				while (end < count && Infix(Key(end), prefix, width) == value)
					++end;
				const auto refined = Refine(
				    tries, [&](idx_t i) { return Key(i); }, slots, first, end, prefix + width, precision);
				const auto keep = refined ? idx_t(1) : end - first;
				if (slots != first)
					memmove(offsets.data + slots * 8, offsets.data + first * 8, keep * 8);
				slots += keep;
			}
			count = slots;
		}
		const auto upper_bytes = WordBytes((idx_t(1) << quotient_bits) + count);
		const auto lower_bytes = WordBytes(count * precision);
		const auto select_count = (count + SELECT_STRIDE - 1) / SELECT_STRIDE;
		const auto byte_size = GROUP_HEADER_BYTES + minimum.GetSize() + maximum.GetSize() + select_count * 2 +
		                       upper_bytes + lower_bytes + tries.size;
		const auto start = blocks.size;
		blocks.Resize(start + byte_size);
		auto out = blocks.data + start;
		memset(out, 0, byte_size);
		WriteLE(out, count, 4);
		if (codes.tables)
			WriteLE(out + 2, original, 2);
		WriteLE(out + 4, prefix, 4);
		WriteLE(out + 8, minimum.GetSize(), 4);
		WriteLE(out + 12, maximum.GetSize(), 4);
		WriteLE(out + 16, quotient_bits, 4);
		WriteLE(out + 20, upper_bytes, 4);
		WriteLE(out + 24, lower_bytes, 4);
		WriteLE(out + 28, select_count, 4);
		WriteLE(out + 32, byte_size, 8);
		memcpy(out + GROUP_HEADER_BYTES, minimum.GetData(), minimum.GetSize());
		memcpy(out + GROUP_HEADER_BYTES + minimum.GetSize(), maximum.GetData(), maximum.GetSize());
		auto selects = out + GROUP_HEADER_BYTES + minimum.GetSize() + maximum.GetSize();
		auto upper = selects + select_count * 2;
		auto lower = upper + upper_bytes;
		for (idx_t i = 0; i < count; i++) {
			const auto infix = Infix(Key(i), prefix, quotient_bits + precision);
			const auto position = (infix >> precision) + i;
			upper[position / 8] |= data_t(1U << (position % 8));
			if (i % SELECT_STRIDE == 0) {
				WriteLE(selects + (i / SELECT_STRIDE) * 2, position, 2);
			}
			const auto remainder = infix & ((uint64_t(1) << precision) - 1);
			const auto bit = i * precision;
			for (uint32_t j = 0; j < precision; j++) {
				lower[(bit + j) / 8] |= data_t(((remainder >> j) & 1) << ((bit + j) % 8));
			}
		}
		if (tries.size)
			memcpy(lower + lower_bytes, tries.data, tries.size);
		encoding = false;
		directory.Resize(directory.size + 8);
		WriteLE(directory.data + directory.size - 8, start, 8);
		keys.Resize(0);
		offsets.Resize(0);
	}
	DivaBuffer keys;
	DivaBuffer offsets;
	DivaBuffer blocks;
	DivaBuffer directory;
	DivaBuffer model;
	DivaBuffer encoded;
	DivaBuffer tries;
	DivaCodes codes;
	Allocator &allocator;
	DivaMode mode;
	bool encoding = false;
	idx_t entries = 0;
	uint8_t precision;
	bool finished = false;
};

DivaBuilder::DivaBuilder(Allocator &allocator, uint8_t precision, DivaMode mode)
    : impl(make_uniq<Impl>(allocator, precision, mode)) {
}
DivaBuilder::~DivaBuilder() = default;

void DivaBuilder::Add(string_t key) {
	D_ASSERT(!impl->finished);
	if (key.GetSize() > UINT32_MAX / 8) {
		throw InvalidInputException("diva_filter: key exceeds the supported bit-prefix length");
	}
	const auto count = impl->offsets.size / 8;
	if (count) {
		const auto cmp = Compare(impl->Key(count - 1), key);
		if (cmp == 0) {
			return;
		}
		if (cmp > 0) {
			throw InternalException("diva_filter: ordered aggregate supplied unsorted keys");
		}
	}
	if (count == GROUP_KEYS) {
		impl->Flush();
	}
	const auto start = impl->keys.Append(key.GetData(), key.GetSize());
	// An empty string still needs a valid storage pointer for string_t.
	if (!impl->keys.data) {
		impl->keys.Resize(1);
		impl->keys.Resize(0);
	}
	impl->offsets.Resize(impl->offsets.size + 8);
	WriteLE(impl->offsets.data + impl->offsets.size - 8, start, 4);
	WriteLE(impl->offsets.data + impl->offsets.size - 4, key.GetSize(), 4);
	impl->entries++;
}

idx_t DivaBuilder::Count() const {
	return impl->entries;
}

void DivaBuilder::Finish() {
	if (!impl->finished) {
		impl->Flush();
		impl->finished = true;
	}
}

idx_t DivaBuilder::SerializationSize() const {
	D_ASSERT(impl->finished);
	return HEADER_BYTES + impl->model.size + impl->blocks.size + impl->directory.size;
}

void DivaBuilder::Serialize(data_ptr_t out) const {
	D_ASSERT(impl->finished);
	memcpy(out, "DIVA", 4);
	out[4] = impl->codes.tables ? 2 : 1;
	out[5] = impl->precision;
	out[6] = 10;
	out[7] = data_t(impl->codes.tables);
	WriteLE(out + 8, impl->entries, 8);
	WriteLE(out + 16, impl->directory.size / 8, 8);
	WriteLE(out + 24, impl->blocks.size, 8);
	if (impl->model.size) {
		memcpy(out + HEADER_BYTES, impl->model.data, impl->model.size);
		out += impl->model.size;
	}
	memcpy(out + HEADER_BYTES, impl->blocks.data, impl->blocks.size);
	memcpy(out + HEADER_BYTES + impl->blocks.size, impl->directory.data, impl->directory.size);
}

unique_ptr<BitfilterProbe> DivaFilterOpen(const_data_ptr_t payload, idx_t size, const char *function,
                                          Allocator &allocator) {
	return make_uniq<DivaProbe>(payload, size, function, allocator);
}

} // namespace duckdb
