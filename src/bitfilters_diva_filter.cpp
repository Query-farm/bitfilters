#include "bitfilters_diva_filter.hpp"
#include "bitfilters_aggregate_util.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/parser/parsed_data/create_aggregate_function_info.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"

// Source design: https://github.com/n3slami/Diva (VLDB 2025). This is a
// static adaptation; see docs/README.md for differences and benchmark limits.

#include <type_traits>

namespace duckdb {
namespace {

bool SupportedType(const LogicalType &type) {
	BitfilterKeyFormat format;
	format.hash = BitfilterHash::ORDERED;
	format.key_type = type.id();
	return type.id() == LogicalTypeId::SQLNULL ||
	       (DivaIsValidKeyFormat(format) &&
	        (type.id() != LogicalTypeId::VARCHAR || StringType::GetCollation(type).empty()));
}

void BigEndian(data_ptr_t out, uint64_t value, idx_t bytes) {
	for (idx_t i = 0; i < bytes; i++) {
		out[bytes - i - 1] = data_t(value >> (8 * i));
	}
}

// A sign byte followed by 128 two's-complement bits gives every integer width
// the same order, including comparisons between HUGEINT and UHUGEINT. Probes
// never round or narrow a range endpoint to the type used at construction.
template <class T>
void IntegerBytes(T value, data_ptr_t out) {
	const bool negative = std::is_signed<T>::value && value < 0;
	out[0] = negative ? 0 : 1;
	BigEndian(out + 1, negative ? UINT64_MAX : 0, 8);
	BigEndian(out + 9, uint64_t(value), 8);
}

template <>
void IntegerBytes(hugeint_t value, data_ptr_t out) {
	out[0] = value.upper < 0 ? 0 : 1;
	BigEndian(out + 1, uint64_t(value.upper), 8);
	BigEndian(out + 9, value.lower, 8);
}

template <>
void IntegerBytes(uhugeint_t value, data_ptr_t out) {
	out[0] = 1;
	BigEndian(out + 1, value.upper, 8);
	BigEndian(out + 9, value.lower, 8);
}

template <class T, class ENCODE>
void EncodeKeys(Vector &input, Vector &keys, idx_t count, idx_t width, ENCODE encode) {
	auto values = input.Values<T>();
	auto writer = FlatVector::Writer<string_t>(keys, count);
	for (idx_t i = 0; i < count; i++) {
		if (!values[i].IsValid()) {
			writer.WriteNull();
		} else {
			data_t bytes[17];
			encode(values[i].GetValue(), bytes);
			writer.WriteValue(StringVector::AddStringOrBlob(keys, const_char_ptr_cast(bytes), width));
		}
	}
}

template <class T>
void EncodeIntegers(Vector &input, Vector &keys, idx_t count) {
	EncodeKeys<T>(input, keys, count, 17, IntegerBytes<T>);
}

struct DivaBindData : public BitfiltersKeyBindData {
	DivaBindData(BitfilterKeyFormat format, uint8_t precision_p, DivaMode mode_p)
	    : BitfiltersKeyBindData(format), precision(precision_p), mode(mode_p) {
	}
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<DivaBindData>(keys, precision, mode);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<DivaBindData>();
		return keys == other.keys && precision == other.precision && mode == other.mode;
	}
	uint8_t precision;
	DivaMode mode;
};

struct DivaState {
	DivaBuilder *builder;
};

struct DivaOperation {
	template <class STATE>
	static void Initialize(STATE &state) {
		state.builder = nullptr;
	}
	template <class STATE>
	static void Destroy(STATE &state, AggregateInputData &) {
		delete state.builder;
		state.builder = nullptr;
	}
	static bool IgnoreNull() {
		return true;
	}
	static void Update(Vector inputs[], AggregateInputData &input, idx_t, Vector &states_vector, idx_t count) {
		Vector keys(LogicalType::BLOB, count);
		DivaComputeKeys(inputs[0], keys, count);
		auto values = keys.Values<string_t>();
		auto states = states_vector.Values<DivaState *>();
		auto &bind = input.bind_data->Cast<DivaBindData>();
		for (idx_t i = 0; i < count; i++) {
			if (!values[i].IsValid()) {
				continue;
			}
			auto &state = *states[i].GetValue();
			if (!state.builder) {
				state.builder = new DivaBuilder(input.allocator.GetAllocator(), bind.precision, bind.mode);
			}
			state.builder->Add(values[i].GetValue());
		}
	}
	static void Combine(Vector &, Vector &, AggregateInputData &, idx_t) {
		throw InternalException("diva_filter: sorted builders cannot be combined");
	}
	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &data) {
		if (!state.builder || !state.builder->Count()) {
			data.ReturnNull();
			return;
		}
		state.builder->Finish();
		const auto size = BITFILTERS_HEADER_SIZE + state.builder->SerializationSize();
		if (size > NumericLimits<uint32_t>::Maximum()) {
			throw InvalidInputException("diva_filter: filter exceeds the BLOB size limit");
		}
		target = StringVector::EmptyString(data.result, size);
		auto out = data_ptr_cast(target.GetDataWriteable());
		BitfiltersWriteHeader(out, BitfilterType::DIVA, data.input.bind_data->template Cast<DivaBindData>().keys);
		state.builder->Serialize(out + BITFILTERS_HEADER_SIZE);
		target.Finalize();
	}
};

unique_ptr<FunctionData> BindDiva(BindAggregateFunctionInput &input) {
	auto &arguments = input.GetArguments();
	auto &context = input.GetClientContext();
	auto format = DivaKeyFormat(arguments[0]->GetReturnType());
	int32_t precision = 8;
	if (arguments.size() >= 2) {
		if (arguments[1]->HasParameter()) {
			throw ParameterNotResolvedException();
		}
		if (!arguments[1]->IsFoldable()) {
			throw BinderException("diva_filter: precision must be a constant between 4 and 24");
		}
		auto value = ExpressionExecutor::EvaluateScalar(context, *arguments[1]);
		if (value.IsNull()) {
			throw BinderException("diva_filter: precision cannot be NULL");
		}
		precision = value.GetValue<int32_t>();
		if (precision < 4 || precision > 24) {
			throw BinderException("diva_filter: precision must be between 4 and 24");
		}
	}
	auto mode = format.key_type == LogicalTypeId::VARCHAR ? DivaMode::AUTO : DivaMode::RAW;
	if (arguments.size() == 3) {
		if (arguments[2]->HasParameter())
			throw ParameterNotResolvedException();
		if (!arguments[2]->IsFoldable())
			throw BinderException("diva_filter: mode must be constant");
		auto value = ExpressionExecutor::EvaluateScalar(context, *arguments[2]);
		if (value.IsNull())
			throw BinderException("diva_filter: mode cannot be NULL");
		auto name = StringUtil::Lower(value.GetValue<string>());
		if (name == "diva++") {
			if (format.key_type != LogicalTypeId::VARCHAR && format.key_type != LogicalTypeId::BLOB &&
			    format.key_type != LogicalTypeId::SQLNULL)
				throw BinderException("diva_filter: diva++ mode requires VARCHAR or BLOB");
			mode = DivaMode::PLUS;
		} else if (name == "raw") {
			mode = DivaMode::RAW;
		} else if (name != "auto") {
			throw BinderException("diva_filter: mode must be auto, raw or diva++");
		}
	}
	auto &bound = input.GetBoundFunction();
	child_list_t<LogicalType> fields;
	for (idx_t i = 0; i < arguments.size(); i++) {
		bound.GetArguments()[i] = arguments[i]->GetReturnType();
		fields.emplace_back("v" + to_string(i), arguments[i]->GetReturnType());
	}
	// DuckDB owns collection, parallel combination and external sorting. The
	// inner builder sees ordered batches and retains only one group of keys.
	auto wrapped = FunctionBinder::BindSortedAggregateState(
	    context, bound, make_uniq<DivaBindData>(format, uint8_t(precision), mode),
	    LogicalType::STRUCT(std::move(fields)), {{0, OrderType::ASCENDING, OrderByNullType::NULLS_LAST}},
	    arguments.size());
	// The ordered wrapper consumes its collected state during finalization,
	// so it cannot safely serve reusable window frames.
	wrapped.first.SetWindowBatchCallback([](AggregateInputData &, const WindowPartitionInput &, const_data_ptr_t,
	                                        data_ptr_t, const SubFrames *, idx_t, Vector &, idx_t) {
		throw NotImplementedException("diva_filter: window frames are not supported; build filters with GROUP BY");
	});
	wrapped.first.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	bound.ReplaceImplementation(wrapped.first);
	return std::move(wrapped.second);
}

FunctionDescription Description(string text, vector<string> names, vector<LogicalType> types, string example) {
	FunctionDescription desc;
	desc.description = std::move(text);
	desc.parameter_names = std::move(names);
	desc.parameter_types = std::move(types);
	desc.examples.push_back(std::move(example));
	desc.categories = {"bitfilters", "probabilistic"};
	return desc;
}

} // namespace

bool DivaIsValidKeyFormat(const BitfilterKeyFormat &format) {
	if (format.hash != BitfilterHash::ORDERED || format.width || format.scale) {
		return false;
	}
	switch (format.key_type) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
		return true;
	default:
		return false;
	}
}

BitfilterKeyFormat DivaKeyFormat(const LogicalType &type) {
	if (!SupportedType(type)) {
		throw BinderException("diva_filter: supported types are integers, DATE, TIMESTAMP types, BLOB and VARCHAR "
		                      "with binary ordering; got %s",
		                      type.ToString());
	}
	BitfilterKeyFormat result;
	result.hash = BitfilterHash::ORDERED;
	result.key_type = type.id();
	return result;
}

void DivaCheckProbeType(const BitfilterKeyFormat &format, const LogicalType &type, const char *function) {
	if (type.id() == LogicalTypeId::SQLNULL) {
		return;
	}
	auto original = format.KeyLogicalType();
	if (SupportedType(type) && (original == type || (original.IsIntegral() && type.IsIntegral()))) {
		return;
	}
	throw InvalidInputException("%s: filter contains %s values; explicitly cast the probe or bounds to that type "
	                            "(got %s)",
	                            function, format.KeyTypeName(), type.ToString());
}

void DivaComputeKeys(Vector &input, Vector &keys, idx_t count) {
	const auto &type = input.GetType();
	if (type.id() == LogicalTypeId::SQLNULL) {
		auto writer = FlatVector::Writer<string_t>(keys, count);
		for (idx_t i = 0; i < count; i++) {
			writer.WriteNull();
		}
		return;
	}
	if (type.id() == LogicalTypeId::DATE) {
		EncodeKeys<date_t>(input, keys, count, 4, [](date_t value, data_ptr_t out) {
			BigEndian(out, uint32_t(value.days) ^ (uint32_t(1) << 31), 4);
		});
		return;
	}
	if (type.id() == LogicalTypeId::TIMESTAMP || type.id() == LogicalTypeId::TIMESTAMP_SEC ||
	    type.id() == LogicalTypeId::TIMESTAMP_MS || type.id() == LogicalTypeId::TIMESTAMP_NS ||
	    type.id() == LogicalTypeId::TIMESTAMP_TZ) {
		EncodeKeys<int64_t>(input, keys, count, 8, [](int64_t value, data_ptr_t out) {
			BigEndian(out, uint64_t(value) ^ (uint64_t(1) << 63), 8);
		});
		return;
	}
	switch (type.InternalType()) {
	case PhysicalType::INT8:
		EncodeIntegers<int8_t>(input, keys, count);
		break;
	case PhysicalType::INT16:
		EncodeIntegers<int16_t>(input, keys, count);
		break;
	case PhysicalType::INT32:
		EncodeIntegers<int32_t>(input, keys, count);
		break;
	case PhysicalType::INT64:
		EncodeIntegers<int64_t>(input, keys, count);
		break;
	case PhysicalType::UINT8:
		EncodeIntegers<uint8_t>(input, keys, count);
		break;
	case PhysicalType::UINT16:
		EncodeIntegers<uint16_t>(input, keys, count);
		break;
	case PhysicalType::UINT32:
		EncodeIntegers<uint32_t>(input, keys, count);
		break;
	case PhysicalType::UINT64:
		EncodeIntegers<uint64_t>(input, keys, count);
		break;
	case PhysicalType::INT128:
		EncodeIntegers<hugeint_t>(input, keys, count);
		break;
	case PhysicalType::UINT128:
		EncodeIntegers<uhugeint_t>(input, keys, count);
		break;
	case PhysicalType::VARCHAR: {
		auto values = input.Values<string_t>();
		auto writer = FlatVector::Writer<string_t>(keys, count);
		for (idx_t i = 0; i < count; i++) {
			if (!values[i].IsValid()) {
				writer.WriteNull();
			} else {
				writer.WriteValue(StringVector::AddStringOrBlob(keys, values[i].GetValue()));
			}
		}
		break;
	}
	default:
		throw InternalException("diva_filter: unsupported ordered encoding");
	}
}

void LoadDivaFilter(ExtensionLoader &loader) {
	AggregateFunctionSet aggregates("diva_filter");
	vector<FunctionDescription> descriptions;
	for (int arity : {1, 2, 3}) {
		vector<LogicalType> types {LogicalType::ANY};
		vector<string> names {"value"};
		if (arity >= 2) {
			types.push_back(LogicalType::INTEGER);
			names.push_back("precision");
		}
		if (arity == 3) {
			types.push_back(LogicalType::VARCHAR);
			names.push_back("mode");
		}
		AggregateFunction fun(types, LogicalType::BLOB, AggregateFunction::StateSize<DivaState>,
		                      AggregateFunction::StateInitialize<DivaState, DivaOperation>, DivaOperation::Update,
		                      DivaOperation::Combine,
		                      AggregateFunction::StateFinalize<DivaState, string_t, DivaOperation>,
		                      FunctionNullHandling::DEFAULT_NULL_HANDLING);
		fun.SetStateDestructorCallback(AggregateFunction::StateDestroy<DivaState, DivaOperation>);
		fun.SetBindCallback(BindDiva);
		fun.SetFallible();
		aggregates.AddFunction(fun);
		descriptions.push_back(Description(
		    "Creates an experimental static Diva-style range filter over ordered values. Precision is 4..24 bits "
		    "per infix remainder (default 8); false positives depend on the data and query distribution. "
		    "Mode auto (default) adapts to VARCHAR samples. Raw preserves the original format. "
		    "Diva++ enables alphabetic coding and trie refinement for VARCHAR or BLOB. NULLs are ignored.",
		    names, types,
		    arity == 3   ? "SELECT diva_filter(i::VARCHAR, 16, 'diva++') FROM range(100) t(i)"
		    : arity == 2 ? "SELECT diva_filter(i, 12) FROM range(100) t(i)"
		                 : "SELECT diva_filter(i) FROM range(100) t(i)"));
	}
	CreateAggregateFunctionInfo info(aggregates);
	info.descriptions = std::move(descriptions);
	BitfiltersApplyParameterNames(info.functions, info.descriptions);
	loader.RegisterFunction(info);

	const auto type = BitfilterType::DIVA;
	for (bool range : {false, true}) {
		const string name = range ? "diva_filter_may_contain_range" : "diva_filter_contains";
		ScalarFunctionSet set {Identifier(name)};
		set.AddFunction(range ? BitfiltersDivaRangeFunction() : BitfiltersContainsFunction(&type));
		set.SetFallible();
		CreateScalarFunctionInfo scalar(std::move(set));
		scalar.descriptions.push_back(
		    range ? Description("Tests whether an experimental Diva filter may contain any value in the inclusive "
		                        "interval [lower, upper]. "
		                        "False proves the range empty; true may be a false positive. Reversed bounds return "
		                        "false. NULL arguments "
		                        "return NULL. Integers may use any width; other bounds must match the stored type and "
		                        "binary ordering.",
		                        {"filter", "lower", "upper"}, {LogicalType::BLOB, LogicalType::ANY, LogicalType::ANY},
		                        "SELECT diva_filter_may_contain_range(diva_filter(i), 40, 50) FROM range(100) t(i)")
		          : Description("Tests if an experimental Diva filter may contain a value. False proves absence; true "
		                        "may be a false "
		                        "positive. Integer widths may differ; other probe types must match the stored type and "
		                        "binary ordering.",
		                        {"filter", "value"}, {LogicalType::BLOB, LogicalType::ANY},
		                        "SELECT diva_filter_contains(diva_filter(i), 42) FROM range(100) t(i)"));
		BitfiltersApplyParameterNames(scalar.functions, scalar.descriptions);
		loader.RegisterFunction(scalar);
	}
}

} // namespace duckdb
