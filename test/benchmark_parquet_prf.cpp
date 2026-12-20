// One trial, one fresh DuckDB instance. See benchmark_parquet_prf.py.
// The native arm uses an ordinary join. The matched manifest arm invokes
// DuckDB's own bitmap implementation directly with the same file bounds as Diva++.
#include "duckdb.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include <chrono>
#include <iostream>
#include <stdexcept>

using namespace duckdb;
using Clock = std::chrono::steady_clock;

static unique_ptr<QueryResult> Run(Connection &con, const string &sql) {
	auto result = con.Query(sql);
	if (result->HasError())
		throw std::runtime_error(result->GetError());
	return result;
}

static string Quote(const string &s) {
	return "'" + StringUtil::Replace(s, "'", "''") + "'";
}

static double Elapsed(Clock::time_point start) {
	return std::chrono::duration<double, std::milli>(Clock::now() - start).count();
}

static void SelectPRF(Connection &con, vector<string> &files) {
	auto limits = Run(con, "SELECT min(k), max(k), count(*) FROM needles")->Fetch();
	auto lo = limits->GetValue(0, 0), hi = limits->GetValue(1, 0);
	// Match the small-span path in PhysicalHashJoin. All sampled workloads
	// use a span below this cutoff, so no shifting of the prefixes is needed.
	uhugeint_t span;
	constexpr idx_t max_bits = 1ULL << 26;
	if (!PrefixRangeFilter::TryComputeSpan(lo, hi, span) || span >= max_bits)
		throw std::runtime_error("unexpected PRF span");
	auto prf = PrefixRangeFilter::CreatePrefixRangeFilter(LogicalType::BLOB);
	prf->Initialize(*con.context, limits->GetValue(2, 0).GetValue<idx_t>(), lo, hi, max_bits);
	auto state = prf->InitializeBuildState(*con.context);
	auto input = Run(con, "SELECT k FROM needles");
	while (auto chunk = input->Fetch())
		prf->InsertKeys(chunk->data[0], *state);
	prf->MergeBuildState(*state);
	auto ranges = Run(con, "SELECT file, lo, hi FROM ranges ORDER BY file");
	for (auto &row : *ranges) {
		if (prf->LookupRange(row.GetBaseValue(1), row.GetBaseValue(2)) != FilterPropagateResult::FILTER_ALWAYS_FALSE)
			files.push_back(row.GetValue<string>(0));
	}
}

int main(int argc, char **argv) try {
	if (argc != 7)
		throw std::runtime_error("expected extension, layout, workload, strategy, base URL, profile path");
	const string layout = argv[2], workload = argv[3], strategy = argv[4], base = argv[5];
	DBConfig config;
	config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
	DuckDB db("meta.db", &config);
	Connection con(db);
	Run(con, "SET threads=1");
	Run(con, "SET enable_external_file_cache=false");
	Run(con, "SET parquet_metadata_cache=false");
	Run(con, "LOAD " + Quote(argv[1]));
	if (base.find("http://") == 0) {
		auto version = Run(con, "FROM pragma_version()")->Fetch();
		// This local build of the v2.0.0 tag reports a commit identifier,
		// while the official httpfs binary for that commit reports v2.0.0.
		const bool tag = version->GetValue(1, 0).ToString() == "d54cbbe3df" &&
		                 version->GetValue(0, 0).ToString().find("-dev") != string::npos;
		if (tag)
			Run(con, "SET allow_extensions_metadata_mismatch=true");
		Run(con, "LOAD httpfs");
		if (tag)
			Run(con, "SET allow_extensions_metadata_mismatch=false");
	}
	Run(con, "CREATE TEMP TABLE needles AS SELECT k FROM probes WHERE workload=" + Quote(workload));
	Run(con, "CREATE TEMP TABLE ranges AS SELECT * FROM bounds WHERE layout=" + Quote(layout));
	if (strategy != "native")
		Run(con, "SET disabled_optimizers='join_filter_pushdown'");

	const auto start = Clock::now();
	vector<string> files;
	if (strategy == "prf") {
		SelectPRF(con, files);
	} else {
		string predicate;
		if (strategy == "diva16" || strategy == "diva24") {
			Run(con, "SET VARIABLE f=(SELECT diva_filter(k," + strategy.substr(4) + ",'diva++') FROM needles)");
			predicate = " WHERE diva_filter_may_contain_range(getvariable('f'),lo,hi)";
		} else if (strategy == "exact") {
			predicate = " WHERE EXISTS (SELECT 1 FROM needles WHERE k BETWEEN lo AND hi)";
		} else if (strategy != "native" && strategy != "plain") {
			throw std::runtime_error("bad strategy");
		}
		auto rows = Run(con, "SELECT file FROM ranges" + predicate + " ORDER BY file");
		for (auto &row : *rows)
			files.push_back(row.GetValue<string>(0));
	}
	if (files.empty())
		throw std::runtime_error("unexpected empty candidate set");
	string paths;
	for (auto &file : files) {
		if (!paths.empty())
			paths += ",";
		paths += Quote(base + file);
	}
	const string col = layout == "original" ? "URL" : "k";
	auto query = "SELECT count(*),sum(p.UserID::HUGEINT) FROM read_parquet([" + paths +
	             "],hive_partitioning=false) p INNER JOIN needles n ON p." + col + "=n.k";
	const double setup = Elapsed(start);
	Run(con, "SET enable_profiling='json'");
	Run(con, "SET profiling_output=" + Quote(argv[6]));
	const auto scan_start = Clock::now();
	auto result = Run(con, query)->Fetch();
	const double total = setup + Elapsed(scan_start);
	std::cout << "{\"files\":" << files.size() << ",\"setup_ms\":" << setup << ",\"total_ms\":" << total
	          << ",\"matches\":" << result->GetValue(0, 0).ToString()
	          << ",\"sum_user_id\":" << result->GetValue(1, 0).ToString() << "}\n";
	return 0;
} catch (std::exception &e) {
	std::cerr << e.what() << std::endl;
	return 1;
}
