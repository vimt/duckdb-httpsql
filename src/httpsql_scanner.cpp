#include "httpsql_scanner.hpp"
#include "httpsql_catalog.hpp"
#include "httpsql_table_entry.hpp"
#include "httpsql_http_client.hpp"
#include "httpsql_ipc_stream.hpp"

#include "duckdb/common/types/blob.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "yyjson.hpp"
#include "nanoarrow/nanoarrow.hpp"

#include "duckdb/planner/filter/conjunction_filter.hpp"
#include "duckdb/planner/filter/constant_filter.hpp"
#include "duckdb/planner/filter/null_filter.hpp"
#include "duckdb/planner/filter/in_filter.hpp"
#include "duckdb/planner/filter/optional_filter.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/storage/table_storage_info.hpp"
#include "duckdb/function/scalar/tablefilter_functions.hpp"

using namespace duckdb_yyjson;

namespace duckdb {

// ─── HttpSQLArrowScanFactory / HttpSQLBindData ───────────────────────────────

// Forward declaration: produce logic is defined after filter helpers below.
static unique_ptr<ArrowArrayStreamWrapper> DoProduceStream(HttpSQLBindData &bind,
                                                           ArrowStreamParameters &parameters);

void HttpSQLArrowScanFactory::GetSchema(ArrowSchema &schema) {
	ArrowSchema &src = bind_data->schema_root.arrow_schema;
	ArrowError err;
	int rc = ArrowSchemaDeepCopy(&src, &schema);
	if (rc != NANOARROW_OK) {
		throw IOException("httpsql: ArrowSchemaDeepCopy failed");
	}
}

unique_ptr<ArrowArrayStreamWrapper> HttpSQLArrowScanFactory::ProduceStream(ArrowStreamParameters &parameters) {
	return DoProduceStream(*bind_data, parameters);
}

HttpSQLBindData::HttpSQLBindData(HttpSQLTableEntry &table_p)
    : ArrowScanFunctionData(make_shared_ptr<HttpSQLArrowScanFactory>()), table(table_p) {
	auto *f = static_cast<HttpSQLArrowScanFactory *>(factory.get());
	f->bind_data = this;
}

// ─── Filter → SQL WHERE clause ───────────────────────────────────────────────

// ─── Constants: tokens in WHERE fragments, args or literals on the wire ─────
// Token: \x01 <type> ':' <value as hex> \x02. Only hex digits sit between the markers, so no value can end a
// token early; identifiers, operators and inline numbers never contain the markers.
static constexpr char ARG_BEGIN = '\x01';
static constexpr char ARG_END = '\x02';
static constexpr const char *HEX_DIGITS = "0123456789abcdef";

static string ArgToken(const char *type, const string &value) {
	string out;
	out.reserve(value.size() * 2 + 8);
	out += ARG_BEGIN;
	out += type;
	out += ':';
	for (unsigned char c : value) {
		out += HEX_DIGITS[c >> 4];
		out += HEX_DIGITS[c & 0xf];
	}
	out += ARG_END;
	return out;
}

string HttpSQLConstantSQL(const Value &val) {
	if (val.IsNull()) {
		return ArgToken("null", "");
	}
	switch (val.type().id()) {
	case LogicalTypeId::BOOLEAN:
		return ArgToken("bool", val.GetValue<bool>() ? "1" : "0");
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
		return ArgToken("int", val.ToString());
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
		return ArgToken("uint", val.ToString());
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
		return ArgToken("float", val.ToString());
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::DECIMAL:
		return val.ToString();
	case LogicalTypeId::BLOB:
		return ArgToken("blob", StringValue::Get(val));
	default:
		return ArgToken("str", val.ToString());
	}
}

static int HexValue(char c) {
	if (c >= '0' && c <= '9') return c - '0';
	if (c >= 'a' && c <= 'f') return c - 'a' + 10;
	throw InternalException("httpsql: malformed constant token");
}

// Calls emit for each token in where, in order, and returns where with each token replaced by what emit
// returned.
template <class EMIT>
static string ReplaceArgTokens(const string &where, EMIT &&emit) {
	string out;
	out.reserve(where.size());
	idx_t pos = 0;
	while (pos < where.size()) {
		auto begin = where.find(ARG_BEGIN, pos);
		if (begin == string::npos) {
			out.append(where, pos, string::npos);
			break;
		}
		out.append(where, pos, begin - pos);
		auto colon = where.find(':', begin);
		auto end = where.find(ARG_END, begin);
		if (colon == string::npos || end == string::npos || colon > end || (end - colon - 1) % 2 != 0) {
			throw InternalException("httpsql: malformed constant token");
		}
		HttpSQLArg arg;
		arg.type = where.substr(begin + 1, colon - begin - 1);
		for (idx_t i = colon + 1; i < end; i += 2) {
			arg.value += static_cast<char>(HexValue(where[i]) << 4 | HexValue(where[i + 1]));
		}
		out += emit(arg);
		pos = end + 1;
	}
	return out;
}

string HttpSQLWhereWithParams(const string &where, vector<HttpSQLArg> &args) {
	return ReplaceArgTokens(where, [&](HttpSQLArg &arg) {
		args.push_back(std::move(arg));
		return string("?");
	});
}

static string TransformConstant(const Value &val) {
	return HttpSQLConstantSQL(val);
}

static string TransformComparison(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return "=";
	case ExpressionType::COMPARE_NOTEQUAL:
		return "!=";
	case ExpressionType::COMPARE_LESSTHAN:
		return "<";
	case ExpressionType::COMPARE_GREATERTHAN:
		return ">";
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return "<=";
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ">=";
	default:
		throw NotImplementedException("Unsupported comparison type");
	}
}

// Options that shape how a table filter is rendered as MySQL SQL.
struct FilterSQLOptions {
	HttpSQLFilterSettings settings;
	// Inside optional_filter / selectivity_optional_filter: filters DuckDB derived itself (IN lists, join
	// runtime filters). The arrow scan does not re-apply pushed filters, so what MySQL returns must be a
	// superset of the rows DuckDB would keep.
	bool optional = false;
	// Below a comparison or IS [NOT] NULL: the fragment is an operand there, so its value must match
	// DuckDB's on every row. A superset is not enough: "(a AND b) IS NULL" is not implied by "a IS NULL".
	bool exact = false;
	// Set when a required IN list too long to send went out as [min, max]: MySQL returns a superset, so
	// DuckDB must apply the filter itself too (the optimizer keeps a copy above the scan).
	bool *superset = nullptr;
	// Names the column a reference stands for, when the expression spans several columns (a filter DuckDB
	// keeps above the scan). Unset: every reference is the table filter's column `col`.
	const HttpSQLColumnNameFun *column_name = nullptr;

	bool MayWiden() const {
		return optional && !exact;
	}
};

HttpSQLFilterSettings HttpSQLGetFilterSettings(optional_ptr<ClientContext> context) {
	HttpSQLFilterSettings result;
	if (!context) {
		return result;
	}
	Value v;
	if (context->TryGetCurrentSetting(HTTPSQL_MAX_IN_LIST_SIZE_SETTING, v) && !v.IsNull()) {
		result.max_in_list_size = v.GetValue<uint64_t>();
	}
	if (context->TryGetCurrentSetting(HTTPSQL_ASSUME_BINARY_COLLATION_SETTING, v) && !v.IsNull()) {
		result.assume_binary_collation = v.GetValue<bool>();
	}
	return result;
}

static string TransformFilter(const string &col, const TableFilter &filter, const FilterSQLOptions &opts);

static bool IsOptionalOnlyFilter(const TableFilter &filter);

// An AND may skip optional children (DuckDB derived them; a superset stays correct); any other child that
// does not translate fails the whole expression, the scan does not re-apply what it pushes.
static string CreateExpression(const string &col, const vector<unique_ptr<TableFilter>> &filters,
                               const string &op, const FilterSQLOptions &opts) {
	vector<string> parts;
	for (auto &f : filters) {
		auto s = TransformFilter(col, *f, opts);
		if (s.empty()) {
			if (op == "AND" && (opts.MayWiden() || IsOptionalOnlyFilter(*f))) {
				continue;
			}
			return "";
		}
		parts.push_back(s);
	}
	if (parts.empty()) {
		return "";
	}
	return "(" + StringUtil::Join(parts, " " + op + " ") + ")";
}

// Constants whose MySQL ordering matches DuckDB's. Strings only with httpsql_assume_binary_collation:
// *_ci collations fold case ('B' <= x <= 'a' is empty there) and utf8mb4_bin pads with spaces
// ('a\t' < 'a'). FLOAT/DOUBLE are out
// too: the server may expose a wide MySQL DECIMAL as DOUBLE, and MySQL then compares the exact decimal.
static bool HasPortableOrdering(const LogicalType &type, const FilterSQLOptions &opts) {
	if (type.HasAlias()) {
		return false;
	}
	switch (type.id()) {
	case LogicalTypeId::VARCHAR:
		return opts.settings.assume_binary_collation;
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
		return true;
	default:
		return false;
	}
}

// Constants TransformConstant renders as a literal MySQL compares the same way for equality (strings may
// match more rows under a *_ci collation, never fewer). BLOB, UUID, TIMESTAMP WITH TIME ZONE … are not.
static bool HasPortableLiteral(const LogicalType &type, const FilterSQLOptions &opts) {
	if (type.HasAlias()) {
		return false; // JSON is an aliased VARCHAR; MySQL compares a JSON column with a string as a JSON string
	}
	return HasPortableOrdering(type, opts) || (type.id() == LogicalTypeId::VARCHAR && !opts.exact) ||
	       type.id() == LogicalTypeId::BOOLEAN;
}

// A constant that renders as a MySQL literal with the same value: a NUL byte would cut the request's
// JSON string short, and infinite dates/timestamps have no MySQL form.
static bool IsPushableConstant(const Value &v, const FilterSQLOptions &opts) {
	if (v.IsNull() || !HasPortableLiteral(v.type(), opts)) {
		return false;
	}
	switch (v.type().id()) {
	case LogicalTypeId::VARCHAR:
		return StringValue::Get(v).find('\0') == string::npos;
	case LogicalTypeId::DATE:
		return Value::IsFinite(v.GetValue<date_t>());
	case LogicalTypeId::TIMESTAMP:
		return Value::IsFinite(v.GetValue<timestamp_t>());
	default:
		return true;
	}
}

// For an optional comparison operand: constants must render exactly, columns must have a portable type.
static bool IsPortableOperand(const Expression &expr, bool need_ordering, const FilterSQLOptions &opts) {
	auto portable_type = [&](const LogicalType &type) {
		return need_ordering ? HasPortableOrdering(type, opts) : HasPortableLiteral(type, opts);
	};
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		auto &v = expr.Cast<BoundConstantExpression>().GetValue();
		return IsPushableConstant(v, opts) && portable_type(v.type());
	}
	return portable_type(expr.GetReturnType());
}

static bool IsOptionalFilterWrapper(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto fname = expr.Cast<BoundFunctionExpression>().Function().GetName().GetIdentifierName();
	return fname == TableFilterOptionalFun::Name || fname == TableFilterSelectivityOptionalFun::Name;
}

// An optional filter, or an AND/OR of them: a join runtime filter arrives as
// "(optional: min AND optional: max) AND optional: IN/bloom", one for a CTE that several joins read as an OR
// of those. Skipping it keeps a superset.
static bool IsOptionalOnly(const Expression &expr) {
	if (IsOptionalFilterWrapper(expr)) {
		return true;
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONJUNCTION) {
		return false;
	}
	for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
		if (!IsOptionalOnly(*child)) {
			return false;
		}
	}
	return true;
}

static string ExprFilterToSQL(const Expression &expr, const string &col, const FilterSQLOptions &opts);

static bool IsColumnRef(const Expression &expr) {
	auto cls = expr.GetExpressionClass();
	return cls == ExpressionClass::BOUND_REF || cls == ExpressionClass::BOUND_COLUMN_REF;
}

// col IN (c1, ...): children[0] must be the bare column (a cast around it changes the comparison
// semantics, so it is not pushed) and the rest non-NULL constants.
static string InListToSQL(const BoundOperatorExpression &in_expr, const string &col, const FilterSQLOptions &opts) {
	auto &children = in_expr.GetChildren();
	if (children.size() < 2 || !IsColumnRef(*children[0]) || !HasPortableLiteral(children[0]->GetReturnType(), opts)) {
		return "";
	}
	string column = ExprFilterToSQL(*children[0], col, opts);
	if (column.empty()) {
		return "";
	}
	vector<Value> values;
	for (idx_t i = 1; i < children.size(); i++) {
		if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
			return "";
		}
		auto &v = children[i]->Cast<BoundConstantExpression>().GetValue();
		if (!IsPushableConstant(v, opts)) {
			return "";
		}
		values.push_back(v);
	}
	if (values.size() > opts.settings.max_in_list_size) {
		// [min, max] keeps a superset of the rows. An optional filter may; a required one only when the
		// caller asked to be told (opts.superset), so that DuckDB applies the IN itself as well.
		if (opts.exact || (!opts.optional && !opts.superset) || !HasPortableOrdering(values[0].type(), opts)) {
			return "";
		}
		if (!opts.optional) {
			*opts.superset = true;
		}
		Value min_v = values[0], max_v = values[0];
		for (auto &v : values) {
			if (v < min_v) min_v = v;
			if (v > max_v) max_v = v;
		}
		return "(" + column + " >= " + TransformConstant(min_v) + " AND " + column + " <= " + TransformConstant(max_v) + ")";
	}
	vector<string> parts;
	for (auto &v : values) {
		parts.push_back(TransformConstant(v));
	}
	return column + " IN (" + StringUtil::Join(parts, ",") + ")";
}

// The operand of a comparison or IS [NOT] NULL: translated exactly, and in parentheses unless it is a column
// or a constant ("(a = 1) = (b = 2)" without them reads as "((a = 1) = b) = 2").
static string OperandToSQL(const Expression &expr, const string &col, const FilterSQLOptions &opts) {
	FilterSQLOptions operand_opts = opts;
	operand_opts.exact = true;
	string s = ExprFilterToSQL(expr, col, operand_opts);
	if (s.empty() || IsColumnRef(expr) || expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		return s;
	}
	return "(" + s + ")";
}

// Convert an ExpressionFilter's expression tree to a SQL fragment.
// The column is referenced inside the tree as BoundReferenceExpression(0);
// we substitute the actual column name passed in `col`.
static string ExprFilterToSQL(const Expression &expr, const string &col, const FilterSQLOptions &opts) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_COLUMN_REF:
	case ExpressionClass::BOUND_REF:
		return opts.column_name ? (*opts.column_name)(expr, opts.exact) : col;
	case ExpressionClass::BOUND_CONSTANT:
		return TransformConstant(expr.Cast<BoundConstantExpression>().GetValue());
	case ExpressionClass::BOUND_FUNCTION: {
		auto &func = expr.Cast<BoundFunctionExpression>();
		if (BoundComparisonExpression::IsComparison(expr)) {
			auto et = expr.GetExpressionType();
			string op;
			switch (et) {
			case ExpressionType::COMPARE_EQUAL:                op = "="; break;
			case ExpressionType::COMPARE_NOTEQUAL:             op = "!="; break;
			case ExpressionType::COMPARE_LESSTHAN:             op = "<"; break;
			case ExpressionType::COMPARE_GREATERTHAN:          op = ">"; break;
			case ExpressionType::COMPARE_LESSTHANOREQUALTO:    op = "<="; break;
			case ExpressionType::COMPARE_GREATERTHANOREQUALTO: op = ">="; break;
			default: return "";
			}
			auto &left_expr = BoundComparisonExpression::Left(func);
			auto &right_expr = BoundComparisonExpression::Right(func);
			// Required filters too: the scan does not re-apply them, so MySQL must compare the same way.
			bool need_ordering = et != ExpressionType::COMPARE_EQUAL;
			if (!IsPortableOperand(left_expr, need_ordering, opts) ||
			    !IsPortableOperand(right_expr, need_ordering, opts)) {
				return "";
			}
			string left  = OperandToSQL(left_expr, col, opts);
			string right = OperandToSQL(right_expr, col, opts);
			if (left.empty() || right.empty()) return "";
			return left + " " + op + " " + right;
		}
		if (BoundCastExpression::IsCast(expr)) {
			if (opts.optional) {
				return "";
			}
			return ExprFilterToSQL(BoundCastExpression::Child(func), col, opts);
		}
		auto fname = func.Function().GetName().GetIdentifierName();
		const Expression *child = nullptr;
		if (fname == TableFilterOptionalFun::Name && func.BindInfo()) {
			child = func.BindInfo()->Cast<OptionalFilterFunctionData>().child_filter_expr.get();
		} else if (fname == TableFilterSelectivityOptionalFun::Name && func.BindInfo()) {
			child = func.BindInfo()->Cast<SelectivityOptionalFilterFunctionData>().child_filter_expr.get();
		}
		if (child) {
			FilterSQLOptions child_opts = opts;
			child_opts.optional = true;
			return ExprFilterToSQL(*child, col, child_opts);
		}
		return "";
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conj = expr.Cast<BoundConjunctionExpression>();
		bool is_and = conj.GetExpressionType() == ExpressionType::CONJUNCTION_AND;
		string op = is_and ? " AND " : " OR ";
		vector<string> parts;
		for (auto &child : conj.GetChildren()) {
			string s = ExprFilterToSQL(*child, col, opts);
			if (s.empty()) {
				// An optional conjunct may be skipped: the rest of the AND still holds (a join publishes
				// "IN (...) AND <prefix-range/bloom>" on one column, and only the IN translates).
				if (is_and && (opts.MayWiden() || IsOptionalOnly(*child))) continue;
				return "";
			}
			parts.push_back(s);
		}
		if (parts.empty()) return "";
		return "(" + StringUtil::Join(parts, op) + ")";
	}
	case ExpressionClass::BOUND_OPERATOR: {
		auto &op_expr = expr.Cast<BoundOperatorExpression>();
		if (op_expr.GetExpressionType() == ExpressionType::COMPARE_IN) {
			return InListToSQL(op_expr, col, opts);
		}
		if (op_expr.GetChildren().size() == 1) {
			string c = OperandToSQL(*op_expr.GetChildren()[0], col, opts);
			if (c.empty()) return "";
			if (op_expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL) return c + " IS NULL";
			if (op_expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL) return c + " IS NOT NULL";
		}
		return "";
	}
	default:
		return "";
	}
}

static string TransformFilter(const string &col, const TableFilter &filter, const FilterSQLOptions &opts) {
	switch (filter.filter_type) {
	case TableFilterType::LEGACY_IS_NULL:
		return col + " IS NULL";
	case TableFilterType::LEGACY_IS_NOT_NULL:
		return col + " IS NOT NULL";
	case TableFilterType::LEGACY_CONJUNCTION_AND: {
		auto &cf = filter.Cast<LegacyConjunctionAndFilter>();
		return CreateExpression(col, cf.child_filters, "AND", opts);
	}
	case TableFilterType::LEGACY_CONJUNCTION_OR: {
		auto &cf = filter.Cast<LegacyConjunctionOrFilter>();
		return CreateExpression(col, cf.child_filters, "OR", opts);
	}
	case TableFilterType::LEGACY_CONSTANT_COMPARISON: {
		auto &cf = filter.Cast<LegacyConstantFilter>();
		return StringUtil::Format("%s %s %s", col, TransformComparison(cf.comparison_type),
		                          TransformConstant(cf.constant));
	}
	case TableFilterType::LEGACY_IN_FILTER: {
		auto &inf = filter.Cast<LegacyInFilter>();
		string in_list;
		for (auto &v : inf.values) {
			if (!in_list.empty()) {
				in_list += ",";
			}
			in_list += TransformConstant(v);
		}
		return col + " IN (" + in_list + ")";
	}
	case TableFilterType::LEGACY_OPTIONAL_FILTER: {
		auto &of = filter.Cast<LegacyOptionalFilter>();
		if (of.child_filter) {
			return TransformFilter(col, *of.child_filter, opts);
		}
		return "";
	}
	case TableFilterType::EXPRESSION_FILTER: {
		auto &ef = filter.Cast<ExpressionFilter>();
		if (ef.expr) {
			return ExprFilterToSQL(*ef.expr, col, opts);
		}
		return "";
	}
	default:
		return "";
	}
}

static bool IsOptionalOnlyFilter(const TableFilter &filter) {
	switch (filter.filter_type) {
	case TableFilterType::LEGACY_OPTIONAL_FILTER:
		return true;
	case TableFilterType::LEGACY_CONJUNCTION_AND:
		for (auto &child : filter.Cast<LegacyConjunctionAndFilter>().child_filters) {
			if (!IsOptionalOnlyFilter(*child)) {
				return false;
			}
		}
		return true;
	case TableFilterType::EXPRESSION_FILTER: {
		auto &ef = filter.Cast<ExpressionFilter>();
		return ef.expr && IsOptionalOnly(*ef.expr);
	}
	default:
		return false;
	}
}

HttpSQLFilterPushdown HttpSQLClassifyFilter(const string &col, const TableFilter &filter,
                                            const HttpSQLFilterSettings &settings) {
	if (IsOptionalOnlyFilter(filter)) {
		return HttpSQLFilterPushdown::EXACT;
	}
	bool superset = false;
	FilterSQLOptions opts;
	opts.settings = settings;
	opts.superset = &superset;
	if (TransformFilter(col, filter, opts).empty()) {
		return HttpSQLFilterPushdown::NONE;
	}
	return superset ? HttpSQLFilterPushdown::SUPERSET : HttpSQLFilterPushdown::EXACT;
}

string HttpSQLKeptFilterToSQL(const Expression &expr, const HttpSQLColumnNameFun &column_name,
                              const HttpSQLFilterSettings &settings, bool exact) {
	FilterSQLOptions opts;
	opts.settings = settings;
	opts.optional = true;
	opts.exact = exact;
	opts.column_name = &column_name;
	return ExprFilterToSQL(expr, "", opts);
}

bool HttpSQLHasPortableOrdering(const LogicalType &type, const HttpSQLFilterSettings &settings) {
	FilterSQLOptions opts;
	opts.settings = settings;
	return HasPortableOrdering(type, opts);
}

string HttpSQLQuoteIdentifier(const string &name) {
	if (name.find(ARG_BEGIN) != string::npos || name.find(ARG_END) != string::npos) {
		throw InvalidInputException("httpsql: column names with control characters are not supported");
	}
	return "`" + StringUtil::Replace(name, "`", "``") + "`";
}

// ─── eq_filters: equality values for server-side shard pruning ──────────────
// The values a column must equal for a row to qualify: col = c, col IN (...), or an AND holding one.
// Optional filters (IN lists, join runtime filters) count too: DuckDB derived them from the query, so no
// qualifying row lies outside them. Strings and integers only: the server reads a shard number from
// their text.
static bool IsEqFilterValue(const Value &v) {
	if (v.IsNull() || v.type().HasAlias()) {
		return false;
	}
	switch (v.type().id()) {
	case LogicalTypeId::VARCHAR:
		return StringValue::Get(v).find('\0') == string::npos;
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
		return true;
	default:
		return false;
	}
}

static bool SetEqValues(const vector<Value> &values, const FilterSQLOptions &opts, vector<Value> &out) {
	if (values.empty() || values.size() > opts.settings.max_in_list_size) {
		return false;
	}
	for (auto &v : values) {
		if (!IsEqFilterValue(v)) {
			return false;
		}
	}
	out = values;
	return true;
}

static bool ExprEqValues(const Expression &expr, const FilterSQLOptions &opts, vector<Value> &out) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_FUNCTION: {
		auto &func = expr.Cast<BoundFunctionExpression>();
		if (BoundComparisonExpression::IsComparison(expr)) {
			if (expr.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
				return false;
			}
			auto &left = BoundComparisonExpression::Left(func);
			auto &right = BoundComparisonExpression::Right(func);
			const Expression *constant = IsColumnRef(left) ? &right : IsColumnRef(right) ? &left : nullptr;
			if (!constant || constant->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
				return false;
			}
			return SetEqValues({constant->Cast<BoundConstantExpression>().GetValue()}, opts, out);
		}
		auto fname = func.Function().GetName().GetIdentifierName();
		if (fname == TableFilterOptionalFun::Name && func.BindInfo()) {
			return ExprEqValues(*func.BindInfo()->Cast<OptionalFilterFunctionData>().child_filter_expr, opts, out);
		}
		if (fname == TableFilterSelectivityOptionalFun::Name && func.BindInfo()) {
			return ExprEqValues(*func.BindInfo()->Cast<SelectivityOptionalFilterFunctionData>().child_filter_expr,
			                    opts, out);
		}
		return false;
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		if (expr.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
			return false;
		}
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			if (ExprEqValues(*child, opts, out)) {
				return true;
			}
		}
		return false;
	}
	case ExpressionClass::BOUND_OPERATOR: {
		auto &op_expr = expr.Cast<BoundOperatorExpression>();
		auto &children = op_expr.GetChildren();
		if (op_expr.GetExpressionType() != ExpressionType::COMPARE_IN || children.size() < 2 ||
		    !IsColumnRef(*children[0])) {
			return false;
		}
		vector<Value> values;
		for (idx_t i = 1; i < children.size(); i++) {
			if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
				return false;
			}
			values.push_back(children[i]->Cast<BoundConstantExpression>().GetValue());
		}
		return SetEqValues(values, opts, out);
	}
	default:
		return false;
	}
}

static bool FilterEqValues(const TableFilter &filter, const FilterSQLOptions &opts, vector<Value> &out) {
	switch (filter.filter_type) {
	case TableFilterType::LEGACY_CONSTANT_COMPARISON: {
		auto &cf = filter.Cast<LegacyConstantFilter>();
		return cf.comparison_type == ExpressionType::COMPARE_EQUAL && SetEqValues({cf.constant}, opts, out);
	}
	case TableFilterType::LEGACY_IN_FILTER:
		return SetEqValues(filter.Cast<LegacyInFilter>().values, opts, out);
	case TableFilterType::LEGACY_CONJUNCTION_AND:
		for (auto &child : filter.Cast<LegacyConjunctionAndFilter>().child_filters) {
			if (FilterEqValues(*child, opts, out)) {
				return true;
			}
		}
		return false;
	case TableFilterType::LEGACY_OPTIONAL_FILTER: {
		auto &of = filter.Cast<LegacyOptionalFilter>();
		return of.child_filter && FilterEqValues(*of.child_filter, opts, out);
	}
	case TableFilterType::EXPRESSION_FILTER: {
		auto &ef = filter.Cast<ExpressionFilter>();
		return ef.expr && ExprEqValues(*ef.expr, opts, out);
	}
	default:
		return false;
	}
}

static void AddEqFilter(HttpSQLEqFilters *eq_filters, const string &col_name, const TableFilter &filter,
                        const FilterSQLOptions &opts) {
	vector<Value> values;
	if (eq_filters && FilterEqValues(filter, opts, values)) {
		eq_filters->emplace_back(col_name, std::move(values));
	}
}

// Build WHERE clause directly from a LogicalGet's table_filters.
// In DuckDB v2.0 the filter key is a ProjectionIndex (position in the Get's
// column_ids projection list), NOT a physical column index.  column_ids maps
// projection position → ColumnIndex, whose GetPrimaryIndex() gives the
// physical column.  names must be the full original column list
// (bind_data.all_names).  Called by the optimizer before the agg-pushdown
// column rewrite replaces column_ids and makes the projection indices invalid.
string HttpSQLBuildWhereFromTableFilters(const TableFilterSet &filters, const vector<ColumnIndex> &column_ids,
                                          const vector<string> &names, const HttpSQLFilterSettings &settings,
                                          HttpSQLEqFilters *eq_filters) {
	FilterSQLOptions opts;
	opts.settings = settings;
	if (!filters.HasFilters()) {
		return "";
	}
	vector<string> parts;
	for (auto &entry : filters) {
		idx_t proj_idx = entry.GetIndex().GetIndex();
		if (proj_idx == COLUMN_IDENTIFIER_ROW_ID || proj_idx >= column_ids.size()) {
			continue;
		}
		auto &ci = column_ids[proj_idx];
		if (ci.IsRowIdColumn()) {
			continue;
		}
		idx_t phys_col = ci.GetPrimaryIndex();
		if (phys_col >= names.size()) {
			continue;
		}
		AddEqFilter(eq_filters, names[phys_col], entry.Filter(), opts);
		string col_name = HttpSQLQuoteIdentifier(names[phys_col]);
		bool superset = false; // the optimizer kept a copy of such a filter above the scan
		FilterSQLOptions col_opts = opts;
		col_opts.superset = &superset;
		auto s = TransformFilter(col_name, entry.Filter(), col_opts);
		if (!s.empty()) {
			parts.push_back(s);
		}
	}
	return parts.empty() ? "" : StringUtil::Join(parts, " AND ");
}

// A column's filter while the query runs: what the optimizer left on the scan (all of it translates, see
// KeepUnpushableFiltersInDuckDB) AND whatever joins published since. A conjunct that does not translate is
// therefore a join's, which the join checks again; leave out that one alone, the others are still needed.
static void AddRuntimeFilter(const Expression &expr, const string &col, const FilterSQLOptions &opts,
                             bool filters_classified, vector<string> &parts) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION &&
	    expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			AddRuntimeFilter(*child, col, opts, filters_classified, parts);
		}
		return;
	}
	auto s = ExprFilterToSQL(expr, col, opts);
	if (!s.empty()) {
		parts.push_back(s);
	} else if (!filters_classified && !IsOptionalOnly(expr)) {
		throw InvalidInputException("httpsql: the filter on %s can only run in DuckDB, which needs the extension's "
		                            "optimizer (disabled_optimizers contains 'extension')",
		                            col);
	}
}

// Build WHERE clause from ArrowStreamParameters::filters.
// filter_to_col maps filter column index → physical schema column index.
static string BuildWhereClause(const ArrowStreamParameters &parameters, const vector<string> &all_names,
                               const HttpSQLFilterSettings &settings, bool filters_classified,
                               HttpSQLEqFilters &eq_filters) {
	FilterSQLOptions opts;
	opts.settings = settings;
	if (!parameters.filters || !parameters.filters->HasFilters()) {
		return "";
	}
	vector<string> parts;
	for (auto &entry : *parameters.filters) {
		auto filter_col_idx = entry.GetIndex();
		auto &filter = entry.Filter();
		// Map filter column index → physical column index.
		auto it = parameters.projected_columns.filter_to_col.find(filter_col_idx);
		if (it == parameters.projected_columns.filter_to_col.end()) {
			continue;
		}
		idx_t phys_col = it->second;
		if (phys_col == COLUMN_IDENTIFIER_ROW_ID || phys_col >= all_names.size()) {
			continue;
		}
		AddEqFilter(&eq_filters, all_names[phys_col], filter, opts);
		string col_name = HttpSQLQuoteIdentifier(all_names[phys_col]);
		bool superset = false; // the optimizer kept a copy of such a filter above the scan
		FilterSQLOptions col_opts = opts;
		col_opts.superset = filters_classified ? &superset : nullptr;
		if (filter.filter_type == TableFilterType::EXPRESSION_FILTER && filter.Cast<ExpressionFilter>().expr) {
			AddRuntimeFilter(*filter.Cast<ExpressionFilter>().expr, col_name, col_opts, filters_classified, parts);
			continue;
		}
		auto s = TransformFilter(col_name, filter, col_opts);
		if (!s.empty()) {
			parts.push_back(s);
		}
	}
	return parts.empty() ? "" : StringUtil::Join(parts, " AND ");
}

ClientProperties HttpSQLArrowProperties(ClientContext &context) {
	ClientProperties props;
	props.client_context = &context;
	return props;
}

// Arrow formats that decode the same way. The server labels timestamps with a zone ("tsu:UTC") while
// the bind-time schema has none; only the unit changes the decoding.
static bool SameArrowLayout(const ArrowSchema &actual, const ArrowSchema &expected) {
	string a = actual.format ? actual.format : "";
	string e = expected.format ? expected.format : "";
	if (StringUtil::StartsWith(a, "ts") && StringUtil::StartsWith(e, "ts")) {
		a = a.substr(0, 4);
		e = e.substr(0, 4);
	}
	// "d:p,s" is the 128-bit default; DuckDB spells the bit width out.
	if (StringUtil::StartsWith(a, "d:") && StringUtil::EndsWith(a, ",128")) {
		a = a.substr(0, a.size() - 4);
	}
	if (StringUtil::StartsWith(e, "d:") && StringUtil::EndsWith(e, ",128")) {
		e = e.substr(0, e.size() - 4);
	}
	if (a != e || actual.n_children != expected.n_children) {
		return false;
	}
	for (int64_t i = 0; i < actual.n_children; i++) {
		if (!SameArrowLayout(*actual.children[i], *expected.children[i])) {
			return false;
		}
	}
	return true;
}

// The stream must carry exactly the columns DuckDB will decode, in order and with the same layout:
// DuckDB converts by position with the bind-time schema, so a mismatch reads wrong values silently.
// expected holds the bind-time schema's fields for the requested columns.
static string CheckStreamSchema(const ArrowSchema &actual, const vector<const ArrowSchema *> &expected,
                                bool check_names) {
	// "__row" answers a request for no columns. For an aggregate it means the server predates the request's
	// "aggregate" field and ignored it; a lone MIN/MAX(TINYINT) has the same type and would read it.
	if (!check_names && actual.n_children == 1 && actual.children[0]->name &&
	    string(actual.children[0]->name) == "__row") {
		return "httpsql: the server does not support this version's aggregate requests";
	}
	if (actual.n_children != (int64_t)expected.size()) {
		return StringUtil::Format("httpsql: server returned %d columns, expected %d", actual.n_children,
		                          expected.size());
	}
	for (idx_t i = 0; i < expected.size(); i++) {
		auto &a = *actual.children[i];
		auto &e = *expected[i];
		string a_name = a.name ? a.name : "";
		string e_name = e.name ? e.name : "";
		if (check_names && a_name != e_name) {
			return StringUtil::Format("httpsql: server returned column \"%s\" at position %d, expected \"%s\"",
			                          a_name, i, e_name);
		}
		if (!SameArrowLayout(a, e)) {
			return StringUtil::Format(
			    "httpsql: column \"%s\" has Arrow type %s, expected %s (catalog out of date?)", e_name,
			    a.format ? a.format : "?", e.format ? e.format : "?");
		}
	}
	return "";
}

// ─── Produce (called via HttpSQLArrowScanFactory::ProduceStream) ─────────────

static unique_ptr<ArrowArrayStreamWrapper> DoProduceStream(HttpSQLBindData &bind,
                                                           ArrowStreamParameters &parameters) {
	auto &table = bind.table;
	auto &cat = table.catalog.Cast<HttpSQLCatalog>();

	bool agg_mode = bind.agg_pushdown != nullptr;

	// ── Build columns list ──────────────────────────────────────────────────
	vector<string> col_names;
	if (!agg_mode) {
		// Use column names from projection pushdown.
		for (auto &name : parameters.projected_columns.columns) {
			col_names.push_back(name);
		}
	}

	// ── Build WHERE clause ──────────────────────────────────────────────────
	// In agg mode the optimizer has already rewritten LogicalGet's columns to
	// virtual names (_a0, _g0 …), so parameters.filters / filter_to_col no
	// longer map to real columns.  Use the pre-computed clause saved before the
	// rewrite.  In non-agg mode use the live parameters as usual.
	string where_clause;
	HttpSQLEqFilters eq_filters;
	if (agg_mode) {
		where_clause = bind.agg_where_clause;
		eq_filters = bind.agg_eq_filters;
	} else {
		where_clause = BuildWhereClause(parameters, bind.all_names, HttpSQLGetFilterSettings(bind.context.lock().get()),
		                                bind.filters_classified, eq_filters);
		if (!bind.kept_filter_where.empty()) {
			where_clause = where_clause.empty() ? bind.kept_filter_where : where_clause + " AND " + bind.kept_filter_where;
		}
	}

	// ── Assemble JSON request body ─────────────────────────────────────────
	yyjson_mut_doc *jdoc = yyjson_mut_doc_new(nullptr);
	yyjson_mut_val *jroot = yyjson_mut_obj(jdoc);
	yyjson_mut_doc_set_root(jdoc, jroot);

	yyjson_mut_obj_add_strcpy(jdoc, jroot, "schema", table.schema.name.c_str());
	yyjson_mut_obj_add_strcpy(jdoc, jroot, "table", table.name.c_str());

	yyjson_mut_val *jcols = yyjson_mut_arr(jdoc);
	yyjson_mut_obj_add_val(jdoc, jroot, "columns", jcols);
	for (auto &c : col_names) {
		yyjson_mut_arr_add_strcpy(jdoc, jcols, c.c_str());
	}

	if (!where_clause.empty()) {
		// The server binds "args" to the placeholders of "where" in order.
		vector<HttpSQLArg> args;
		string where = HttpSQLWhereWithParams(where_clause, args);
		yyjson_mut_obj_add_val(jdoc, jroot, "where", yyjson_mut_strncpy(jdoc, where.data(), where.size()));
		yyjson_mut_val *jargs = yyjson_mut_arr(jdoc);
		yyjson_mut_obj_add_val(jdoc, jroot, "args", jargs);
		for (auto &arg : args) {
			yyjson_mut_val *jarg = yyjson_mut_obj(jdoc);
			yyjson_mut_obj_add_strcpy(jdoc, jarg, "t", arg.type.c_str());
			string v = arg.type == "blob" ? Blob::ToBase64(string_t(arg.value)) : arg.value;
			yyjson_mut_obj_add_val(jdoc, jarg, "v", yyjson_mut_strncpy(jdoc, v.data(), v.size()));
			yyjson_mut_arr_append(jargs, jarg);
		}
	}
	if (!eq_filters.empty()) {
		yyjson_mut_val *jeq = yyjson_mut_obj(jdoc);
		yyjson_mut_obj_add_val(jdoc, jroot, "eq_filters", jeq);
		for (auto &entry : eq_filters) {
			yyjson_mut_val *jvals = yyjson_mut_arr(jdoc);
			for (auto &v : entry.second) {
				yyjson_mut_arr_add_strcpy(jdoc, jvals, v.ToString().c_str());
			}
			yyjson_mut_obj_add(jeq, yyjson_mut_strcpy(jdoc, entry.first.c_str()), jvals);
		}
	}
	if (!bind.limit_clause.empty()) {
		yyjson_mut_obj_add_strcpy(jdoc, jroot, "limit", bind.limit_clause.c_str());
	}
	if (!bind.order_clause.empty()) {
		yyjson_mut_obj_add_strcpy(jdoc, jroot, "order", bind.order_clause.c_str());
	}
	if (agg_mode) {
		yyjson_mut_val *jagg = yyjson_mut_arr(jdoc);
		yyjson_mut_obj_add_val(jdoc, jroot, "aggregate", jagg);
		for (auto &col : bind.agg_pushdown->output_cols) {
			yyjson_mut_val *jcol = yyjson_mut_obj(jdoc);
			yyjson_mut_obj_add_strcpy(jdoc, jcol, "func", col.func.c_str());
			yyjson_mut_obj_add_strcpy(jdoc, jcol, "column", col.column.c_str());
			yyjson_mut_obj_add_strcpy(jdoc, jcol, "type", col.type.ToString().c_str());
			yyjson_mut_arr_append(jagg, jcol);
		}
	}

	size_t json_len = 0;
	char *json_raw = yyjson_mut_write(jdoc, 0, &json_len);
	string body(json_raw, json_len);
	free(json_raw);
	yyjson_mut_doc_free(jdoc);

	// DuckDB cancels a query (duckdb_interrupt from a client's ctx, Ctrl-C) by setting a flag on the
	// ClientContext; the socket reads poll it, and closing the socket makes the server stop the query.
	weak_ptr<ClientContext> weak_context = bind.context;
	HttpSQLInterruptCheck interrupted = [weak_context]() {
		auto context = weak_context.lock();
		return !context || context->IsInterrupted();
	};
	auto resp = cat.http.PostStreaming("/api/query", body, interrupted);
	if (resp.interrupted) {
		throw InterruptException();
	}
	if (!resp.ok()) {
		throw IOException("httpsql: POST /api/query failed (status %d): %s", resp.status_code,
		                  resp.error.c_str());
	}

	// Bind-time fields for the requested columns: by name for a plain scan, all virtual columns in
	// order for an aggregate pushdown. An empty projection has nothing to decode and is not checked.
	auto &root = bind.schema_root.arrow_schema;
	vector<const ArrowSchema *> expected;
	if (agg_mode) {
		for (int64_t i = 0; i < root.n_children; i++) {
			expected.push_back(root.children[i]);
		}
	} else {
		for (auto &c : col_names) {
			for (int64_t i = 0; i < root.n_children; i++) {
				if (root.children[i]->name && c == root.children[i]->name) {
					expected.push_back(root.children[i]);
					break;
				}
			}
		}
		if (expected.size() != col_names.size()) {
			throw InternalException("httpsql: projected column missing from the bind-time schema");
		}
	}
	HttpSQLSchemaCheck check;
	if (!expected.empty()) {
		check = [expected, agg_mode](const ArrowSchema &actual) {
			return CheckStreamSchema(actual, expected, !agg_mode);
		};
	}
	return HttpSQLMakeIPCStream(std::move(resp.body), std::move(check));
}

// ─── Scan function registration ───────────────────────────────────────────────

static unique_ptr<FunctionData> HttpSQLBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &,
                                             vector<Identifier> &) {
	throw InternalException("HttpSQLBind should not be called directly");
}

static InsertionOrderPreservingMap<string> HttpSQLToString(TableFunctionToStringInput &input) {
	InsertionOrderPreservingMap<string> result;
	auto &bind_data = input.bind_data->Cast<HttpSQLBindData>();
	result["Schema"] = bind_data.table.schema.name.GetIdentifierName();
	result["Table"] = bind_data.table.name.GetIdentifierName();
	return result;
}

static void HttpSQLSerialize(Serializer &, const optional_ptr<FunctionData>, const BoundTableFunction &) {
	throw NotImplementedException("HttpSQLSerialize");
}

static unique_ptr<FunctionData> HttpSQLDeserialize(Deserializer &, BoundTableFunction &) {
	throw NotImplementedException("HttpSQLDeserialize");
}

// Row count the server reported for the table (sum of information_schema.TABLE_ROWS over the shards).
// Without it every scan is estimated at ~1 row and the join optimizer cannot tell the small side.
static unique_ptr<NodeStatistics> HttpSQLCardinality(ClientContext &context, const FunctionData *bind_data_p) {
	auto &bind_data = bind_data_p->Cast<HttpSQLBindData>();
	auto rows = bind_data.table.GetStorageInfo(context).cardinality;
	if (!rows.IsValid() || rows.GetIndex() == 0) {
		return nullptr;
	}
	return make_uniq<NodeStatistics>(rows.GetIndex());
}

static BindInfo HttpSQLGetBindInfo(TableFunctionGetBindInfoInput &input) {
	BindInfo info(ScanType::EXTERNAL);
	return info;
}

TableFunction CreateHttpSQLScanFunction() {
	TableFunction func("httpsql_scan_internal", {}, ArrowTableFunction::ArrowScanFunction, HttpSQLBind,
	                   ArrowTableFunction::ArrowScanInitGlobal, ArrowTableFunction::ArrowScanInitLocal);
	func.to_string = HttpSQLToString;
	func.SetSerializeCallback(HttpSQLSerialize);
	func.SetDeserializeCallback(HttpSQLDeserialize);
	func.get_bind_info = HttpSQLGetBindInfo;
	func.cardinality = HttpSQLCardinality;
	func.projection_pushdown = true;
	func.filter_pushdown = true;
	return func;
}

} // namespace duckdb
