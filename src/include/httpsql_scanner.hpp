#pragma once
#include "duckdb.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "httpsql_config.hpp"

namespace duckdb {

class HttpSQLTableEntry;

// One result column of a pushed-down aggregate, sent to the server as is: func "" is a GROUP BY key,
// column "" only for count(*). The server returns the column as type (it converts each value and fails
// the query when one does not fit), so the Arrow stream always decodes as the plan expects.
struct AggOutputCol {
	string func;
	string column;
	LogicalType type;
};

struct AggPushdown {
	vector<AggOutputCol> output_cols;
};

struct HttpSQLBindData;

// Column → the values it must equal for a row to qualify; sent as eq_filters so the server can skip shards.
using HttpSQLEqFilters = vector<pair<string, vector<Value>>>;

// ArrowScanFactory implementation: bridges DuckDB v2.0's Arrow scan framework
// (which calls factory->ProduceStream during execution) to httpsql's HTTP-based
// stream producer.  Holds a raw back-pointer to the bind_data that owns the
// factory (via ArrowScanFunctionData::factory); the bind_data outlives the factory.
struct HttpSQLArrowScanFactory : public ArrowScanFactory {
	HttpSQLBindData *bind_data = nullptr;

	void GetSchema(ArrowSchema &schema) override;
	unique_ptr<ArrowArrayStreamWrapper> ProduceStream(ArrowStreamParameters &parameters) override;
};

struct HttpSQLBindData : public ArrowScanFunctionData {
	explicit HttpSQLBindData(HttpSQLTableEntry &table_p);

	// Keep a reference to the table entry (lifetime managed by catalog).
	HttpSQLTableEntry &table;

	// All column names in physical schema order; used to map filter col IDs → names.
	vector<string> all_names;

	// ── Pushdown state (written by optimizer, read by ProduceStream) ──────
	string limit_clause;
	string order_clause;
	unique_ptr<AggPushdown> agg_pushdown;
	// WHERE clause pre-computed by the optimizer before agg column rewrite.
	string agg_where_clause;
	HttpSQLEqFilters agg_eq_filters;
	// WHERE captured from parent LogicalFilter
	string pre_filter_where;
	// What translates of the filter DuckDB keeps directly above this scan (one spanning several columns, an
	// OR of IN lists). DuckDB still applies that filter, so this only has to keep a superset of its rows.
	string kept_filter_where;
	// Set once KeepUnpushableFiltersInDuckDB has run: every filter left on the scan translates. Without it
	// (SET disabled_optimizers = 'extension') one that does not translate has nobody else to apply it.
	bool filters_classified = false;

	// The context that bound this scan; its interrupt flag cancels the HTTP reads.
	weak_ptr<ClientContext> context;

	unique_ptr<FunctionData> Copy() const override {
		throw NotImplementedException("HttpSQLBindData copy not supported");
	}
	bool Equals(const FunctionData &) const override {
		return false;
	}
};

// Arrow layout the scan decodes with. Fixed rather than taken from the client's arrow_* settings: the
// server's layout does not change with them, and DuckDB decodes the stream with this bind-time schema.
ClientProperties HttpSQLArrowProperties(ClientContext &context);

// SET httpsql_max_in_list_size = N: IN lists longer than N are pushed to MySQL as a [min, max] range
// (columns with portable ordering only, otherwise the IN is not pushed). 0 pushes every IN as a range.
static constexpr const char *HTTPSQL_MAX_IN_LIST_SIZE_SETTING = "httpsql_max_in_list_size";
static constexpr idx_t HTTPSQL_DEFAULT_MAX_IN_LIST_SIZE = 1000;
// SET httpsql_assume_binary_collation = true: the server's string columns order like DuckDB VARCHAR (byte
// order, no space padding), so string ranges may be pushed. Off by default: under *_ci collations or
// utf8mb4_bin's PAD SPACE a pushed string range can drop rows.
static constexpr const char *HTTPSQL_ASSUME_BINARY_COLLATION_SETTING = "httpsql_assume_binary_collation";

struct HttpSQLFilterSettings {
	idx_t max_in_list_size = HTTPSQL_DEFAULT_MAX_IN_LIST_SIZE;
	bool assume_binary_collation = false;
};
HttpSQLFilterSettings HttpSQLGetFilterSettings(optional_ptr<ClientContext> context);

// A constant in a WHERE fragment. Fragments are built and combined as strings, so each constant stays a
// token in them until the request is sent; there it becomes a ? and a typed arg the server binds (nothing
// here quotes strings). DECIMAL and HUGEINT are written inline as numbers: no arg type binds them exactly (MySQL compares a
// DECIMAL column with a string as DOUBLE, and int64/uint64 cannot hold a HUGEINT).
string HttpSQLConstantSQL(const Value &val);

struct HttpSQLArg {
	string type;  // int | uint | float | str | bool | blob | null
	string value; // int/uint/float/bool as decimal text; str/blob as raw bytes
};
string HttpSQLWhereWithParams(const string &where, vector<HttpSQLArg> &args);

class TableFilter;

// How the scan hands a column filter to the server. The arrow scan does not re-apply pushed filters, so the
// optimizer leaves a NONE filter to DuckDB and keeps a copy of a SUPERSET one above the scan.
enum class HttpSQLFilterPushdown {
	NONE,     // does not translate
	EXACT,    // translates in full, or is only optional (DuckDB derived it; skipping it keeps a superset)
	SUPERSET, // a required IN list too long to send goes out as [min, max]
};
HttpSQLFilterPushdown HttpSQLClassifyFilter(const string &col, const TableFilter &filter,
                                            const HttpSQLFilterSettings &settings);
// A filter expression DuckDB evaluates above the scan, as MySQL SQL that keeps a superset of its rows: parts
// of an AND that do not translate are dropped, an OR or comparison that does not translate gives "".
// column_name gives a column reference's quoted name, or "" for a reference it cannot place; its second
// argument is `exact` at that reference. exact: the fragment's value must match DuckDB's on every row.
using HttpSQLColumnNameFun = std::function<string(const Expression &, bool)>;
string HttpSQLKeptFilterToSQL(const Expression &expr, const HttpSQLColumnNameFun &column_name,
                              const HttpSQLFilterSettings &settings, bool exact = false);

string HttpSQLQuoteIdentifier(const string &name);

// Types MySQL orders like DuckDB (strings only with httpsql_assume_binary_collation): MIN/MAX and ORDER BY
// on other types are not pushed.
bool HttpSQLHasPortableOrdering(const LogicalType &type, const HttpSQLFilterSettings &settings);

// Build a SQL WHERE clause from a LogicalGet's table_filters before they are
// invalidated by the agg-pushdown column rewrite.
string HttpSQLBuildWhereFromTableFilters(const TableFilterSet &filters, const vector<ColumnIndex> &column_ids,
                                          const vector<string> &names, const HttpSQLFilterSettings &settings,
                                          HttpSQLEqFilters *eq_filters = nullptr);

TableFunction CreateHttpSQLScanFunction();

} // namespace duckdb
