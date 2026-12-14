#include "httpsql_optimizer.hpp"
#include "httpsql_scanner.hpp"
#include "httpsql_table_entry.hpp"

#include "duckdb/common/arrow/arrow_converter.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"

#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"

namespace duckdb {

static const char *HTTPSQL_SCAN_NAME = "httpsql_scan_internal";

static bool IsHttpSQLScan(const LogicalGet &get) {
	return get.function.GetDefinition()->GetName().GetIdentifierName() == HTTPSQL_SCAN_NAME;
}

static LogicalOperator &SkipProjections(LogicalOperator &op) {
	LogicalOperator *cur = &op;
	while (cur->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		cur = cur->children[0].get();
	}
	return *cur;
}

static string WriteIdentifier(const string &col) {
	return HttpSQLQuoteIdentifier(col);
}

// Finds the physical column behind a binding by walking down through projections to the Get.
static bool ResolveToColumn(ColumnBinding binding, LogicalOperator &start_op, string &name, bool &nullable,
                            LogicalType &type) {
	LogicalOperator *cur = &start_op;
	while (cur) {
		if (cur->type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = cur->Cast<LogicalGet>();
			if (binding.table_index != get.table_index) return false;
			auto &col_ids = get.GetColumnIds();
			if (binding.column_index >= col_ids.size()) return false;
			auto &ci = col_ids[binding.column_index];
			if (ci.IsRowIdColumn() || ci.GetPrimaryIndex() >= get.names.size()) return false;
			name = get.names[ci.GetPrimaryIndex()].GetIdentifierName();
			type = get.returned_types[ci.GetPrimaryIndex()];
			nullable = true;
			if (IsHttpSQLScan(get)) {
				for (auto &constraint : get.bind_data->Cast<HttpSQLBindData>().table.GetConstraints()) {
					if (constraint->type == ConstraintType::NOT_NULL &&
					    constraint->Cast<NotNullConstraint>().index.index == ci.GetPrimaryIndex()) {
						nullable = false;
					}
				}
			}
			return true;
		}
		if (cur->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			auto &proj = cur->Cast<LogicalProjection>();
			if (proj.table_index == binding.table_index) {
				if (binding.column_index >= proj.expressions.size()) return false;
				auto *expr = proj.expressions[binding.column_index].get();
				if (expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) return false;
				binding = reinterpret_cast<BoundColumnRefExpression *>(expr)->Binding();
			}
		}
		if (cur->children.empty()) break;
		cur = cur->children[0].get();
	}
	return false;
}

// Returns "" when any key cannot be expressed in MySQL with the same ordering as DuckDB.
static string BuildOrderClause(const vector<BoundOrderByNode> &orders, LogicalOperator &child_of_sort,
                               const HttpSQLFilterSettings &settings) {
	string parts;
	for (auto &node : orders) {
		if (node.expression->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) return "";
		if (node.type != OrderType::ASCENDING && node.type != OrderType::DESCENDING) return "";
		if (node.null_order != OrderByNullType::NULLS_FIRST && node.null_order != OrderByNullType::NULLS_LAST) return "";
		auto &col_ref = node.expression->Cast<BoundColumnRefExpression>();
		string col_name;
		bool nullable;
		LogicalType type;
		if (!ResolveToColumn(col_ref.Binding(), child_of_sort, col_name, nullable, type)) return "";
		// JSON, FLOAT (NaN), BLOB, strings without binary collation: MySQL orders them differently
		if (!HttpSQLHasPortableOrdering(type, settings)) return "";
		string col = WriteIdentifier(col_name);
		bool asc = node.type == OrderType::ASCENDING;
		bool want_nulls_first = node.null_order == OrderByNullType::NULLS_FIRST;
		if (!parts.empty()) parts += ", ";
		// MySQL sorts NULL as the smallest value (first under ASC, last under DESC). A per-shard
		// top-N sorted the other way keeps the wrong rows, so put NULLs where DuckDB wants them.
		if (nullable && asc != want_nulls_first) {
			parts += col + (want_nulls_first ? " IS NULL DESC, " : " IS NULL ASC, ");
		}
		parts += col + (asc ? " ASC" : " DESC");
	}
	return parts.empty() ? "" : " ORDER BY " + parts;
}

// The server runs the pushed query on every shard separately (UNION ALL of per-table SELECTs) and
// DuckDB keeps its own LIMIT/OFFSET above the scan. Pushing OFFSET skips rows on every shard and then
// again in DuckDB, so each shard gets LIMIT limit+offset instead, which still covers the global cut.
static string ShardLimitClause(idx_t limit, idx_t offset) {
	if (limit == NumericLimits<idx_t>::Maximum() || offset > NumericLimits<idx_t>::Maximum() - limit) return "";
	return " LIMIT " + to_string(limit + offset);
}

// LIMIT is only pushed together with an ORDER BY the server can reproduce (or with no ORDER BY at
// all): a per-shard LIMIT under a sort the server did not apply keeps arbitrary rows.
static void PushOrderedLimit(ClientContext &context, LogicalGet &get, const vector<BoundOrderByNode> *orders,
                             LogicalOperator &child_of_sort, const string &limit_clause) {
	if (!IsHttpSQLScan(get)) return;
	string order_clause;
	if (orders) {
		order_clause = BuildOrderClause(*orders, child_of_sort, HttpSQLGetFilterSettings(&context));
		if (order_clause.empty()) return;
	}
	auto &bd = get.bind_data->Cast<HttpSQLBindData>();
	bd.order_clause = order_clause;
	bd.limit_clause = limit_clause;
}

static void HandleLimit(ClientContext &context, LogicalLimit &limit) {
	if (limit.limit_val.Type() != LimitNodeType::CONSTANT_VALUE) return;
	idx_t offset = 0;
	if (limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
		offset = limit.offset_val.GetConstantValue();
	} else if (limit.offset_val.Type() != LimitNodeType::UNSET) {
		return;
	}
	string limit_clause = ShardLimitClause(limit.limit_val.GetConstantValue(), offset);
	if (limit_clause.empty()) return;

	D_ASSERT(!limit.children.empty());
	LogicalOperator &child = SkipProjections(*limit.children[0]);
	if (child.type == LogicalOperatorType::LOGICAL_GET) {
		PushOrderedLimit(context, child.Cast<LogicalGet>(), nullptr, child, limit_clause);
		return;
	}
	if (child.type == LogicalOperatorType::LOGICAL_ORDER_BY) {
		auto &order_op = child.Cast<LogicalOrder>();
		LogicalOperator &order_child = SkipProjections(*order_op.children[0]);
		if (order_child.type != LogicalOperatorType::LOGICAL_GET) return;
		PushOrderedLimit(context, order_child.Cast<LogicalGet>(), &order_op.orders, *order_op.children[0], limit_clause);
	}
}

static void HandleTopN(ClientContext &context, LogicalTopN &top_n) {
	D_ASSERT(!top_n.children.empty());
	string limit_clause = ShardLimitClause(top_n.limit, top_n.offset);
	if (limit_clause.empty()) return;
	LogicalOperator &child = SkipProjections(*top_n.children[0]);
	if (child.type != LogicalOperatorType::LOGICAL_GET) return;
	PushOrderedLimit(context, child.Cast<LogicalGet>(), &top_n.orders, *top_n.children[0], limit_clause);
}

static void RemapExpressionBindings(Expression &expr, const column_binding_map_t<ColumnBinding> &remap) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto &col_ref = expr.Cast<BoundColumnRefExpression>();
		auto it = remap.find(col_ref.Binding());
		if (it != remap.end()) col_ref.BindingMutable() = it->second;
	}
	ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) {
		RemapExpressionBindings(child, remap);
	});
}

static void RemapOperatorBindings(LogicalOperator &op, const column_binding_map_t<ColumnBinding> &remap) {
	// op.expressions alone misses LogicalComparisonJoin::conditions, aggregate groups, etc.; a join ON the
	// pushed-down aggregate's group column kept the stale binding and DuckDB failed in ColumnBindingResolver.
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) {
		RemapExpressionBindings(**expr, remap);
	});
}

// ─── Expression → SQL (for capturing parent LogicalFilter WHERE) ─────────────

static string ValueToSQL(const Value &val) {
	return HttpSQLConstantSQL(val);
}

static string ComparisonOpToSQL(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:                return "=";
	case ExpressionType::COMPARE_NOTEQUAL:             return "!=";
	case ExpressionType::COMPARE_LESSTHAN:             return "<";
	case ExpressionType::COMPARE_GREATERTHAN:          return ">";
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:    return "<=";
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO: return ">=";
	default: return "";
	}
}

// Forward declaration.
static string ExprToSQL(const Expression &expr, const LogicalGet &get);

static string ExprToSQL(const Expression &expr, const LogicalGet &get) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_COLUMN_REF: {
		auto &col_ref = expr.Cast<BoundColumnRefExpression>();
		if (col_ref.Binding().table_index != get.table_index) return "";
		auto &col_ids = get.GetColumnIds();
		if (col_ref.Binding().column_index >= col_ids.size()) return "";
		auto &ci = col_ids[col_ref.Binding().column_index];
		if (ci.IsRowIdColumn() || ci.GetPrimaryIndex() >= get.names.size()) return "";
		return WriteIdentifier(get.names[ci.GetPrimaryIndex()].GetIdentifierName());
	}
	case ExpressionClass::BOUND_CONSTANT:
		return ValueToSQL(expr.Cast<BoundConstantExpression>().GetValue());
	case ExpressionClass::BOUND_FUNCTION: {
		if (BoundComparisonExpression::IsComparison(expr)) {
			auto &cmp = expr.Cast<BoundFunctionExpression>();
			string op = ComparisonOpToSQL(expr.GetExpressionType());
			if (op.empty()) return "";
			string left  = ExprToSQL(BoundComparisonExpression::Left(cmp), get);
			string right = ExprToSQL(BoundComparisonExpression::Right(cmp), get);
			if (left.empty() || right.empty()) return "";
			return left + " " + op + " " + right;
		}
		if (BoundCastExpression::IsCast(expr)) {
			// Pass through implicit casts (e.g. int literal cast to bigint).
			return ExprToSQL(BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>()), get);
		}
		return "";
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conj = expr.Cast<BoundConjunctionExpression>();
		string op = (conj.GetExpressionType() == ExpressionType::CONJUNCTION_AND) ? " AND " : " OR ";
		vector<string> parts;
		for (auto &child : conj.GetChildren()) {
			string s = ExprToSQL(*child, get);
			if (s.empty()) return "";
			parts.push_back(s);
		}
		if (parts.empty()) return "";
		return "(" + StringUtil::Join(parts, op) + ")";
	}
	case ExpressionClass::BOUND_OPERATOR: {
		auto &op_expr = expr.Cast<BoundOperatorExpression>();
		if (op_expr.GetChildren().size() == 1) {
			string col = ExprToSQL(*op_expr.GetChildren()[0], get);
			if (col.empty()) return "";
			if (op_expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL)     return col + " IS NULL";
			if (op_expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL) return col + " IS NOT NULL";
		}
		return "";
	}
	default:
		return "";
	}
}

// Top-down pre-pass: when we see LogicalFilter → LogicalAggregate → LogicalGet(httpsql),
// capture the filter expressions as SQL before children are processed and the agg
// column rewrite invalidates the column bindings.
static void CaptureParentFilterWhereForAgg(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_FILTER) {
		return;
	}
	if (op.children.empty()) return;

	LogicalOperator &agg_candidate = SkipProjections(*op.children[0]);
	if (agg_candidate.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return;
	}

	auto &agg = agg_candidate.Cast<LogicalAggregate>();
	if (agg.children.empty()) return;

	LogicalOperator &get_candidate = SkipProjections(*agg.children[0]);
	if (get_candidate.type != LogicalOperatorType::LOGICAL_GET) return;

	auto &get = get_candidate.Cast<LogicalGet>();
	if (!IsHttpSQLScan(get)) return;

	auto &bind_data = get.bind_data->Cast<HttpSQLBindData>();
	if (bind_data.pre_filter_where.empty()) {
		// Translate each filter expression; skip any we can't handle.
		vector<string> parts;
		for (auto &expr : op.expressions) {
			string s = ExprToSQL(*expr, get);
			if (!s.empty()) parts.push_back(s);
		}
		if (!parts.empty()) {
			bind_data.pre_filter_where = StringUtil::Join(parts, " AND ");
		}
	}
}

// ─── Aggregate pushdown ──────────────────────────────────────────────────────

enum class AggKind { COUNT_STAR, COUNT_COL, SUM, MIN, MAX };

struct AggInfo {
	AggKind kind;
	string func;   // as sent to the server: count, sum, min, max
	string column; // empty for count(*)
	LogicalType orig_type;
};

static bool ClassifyAggregate(const BoundAggregateExpression &agg_expr, const LogicalGet &get,
                              const HttpSQLFilterSettings &settings, AggInfo &out) {
	if (agg_expr.IsDistinct() || agg_expr.GetFilter() || agg_expr.GetOrderBys()) return false;
	const auto &fname = agg_expr.Function().GetName().GetIdentifierName();
	out.orig_type = agg_expr.GetReturnType();
	// partial_aggregate_pushdown splits an aggregate below a join into one exporting its state
	// (AGGREGATE_STATE) and one combining above; the server only returns final values.
	if (out.orig_type.IsAggregateState()) return false;

	if (fname == "count_star") {
		out.kind = AggKind::COUNT_STAR;
		out.func = "count";
		return true;
	}
	if (agg_expr.GetChildren().size() != 1) return false;
	auto &child = *agg_expr.GetChildren()[0];
	if (child.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) return false;
	auto &col_ref = child.Cast<BoundColumnRefExpression>();
	if (col_ref.Binding().table_index != get.table_index) return false;
	auto &col_ids = get.GetColumnIds();
	if (col_ref.Binding().column_index >= col_ids.size()) return false;
	auto &ci = col_ids[col_ref.Binding().column_index];
	if (ci.IsRowIdColumn() || ci.GetPrimaryIndex() >= get.names.size()) return false;
	out.column = get.names[ci.GetPrimaryIndex()].GetIdentifierName();
	out.func = fname;

	if (fname == "count") { out.kind = AggKind::COUNT_COL; return true; }
	if (fname == "sum")   { out.kind = AggKind::SUM;       return true; }
	if (fname == "min" || fname == "max") {
		if (!HttpSQLHasPortableOrdering(col_ref.GetReturnType(), settings)) {
			return false; // JSON, FLOAT, BLOB, strings without binary collation: MySQL picks a different value
		}
		out.kind = fname == "min" ? AggKind::MIN : AggKind::MAX;
		return true;
	}
	return false;
}

static AggregateFunction LookupAggFunction(ClientContext &context, const string &name,
                                            const vector<LogicalType> &arg_types) {
	auto &entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(
	    context, QualifiedName(Identifier(name)));
	return *entry.functions.GetFunctionByArguments(context, arg_types);
}

static column_binding_map_t<ColumnBinding> TryHandleAggregate(OptimizerExtensionInput &input,
                                                               unique_ptr<LogicalOperator> &op) {
	column_binding_map_t<ColumnBinding> remap;
	if (op->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) return remap;
	auto &agg = op->Cast<LogicalAggregate>();
	if (agg.grouping_sets.size() > 1 || !agg.grouping_functions.empty()) return remap;
	if (agg.expressions.empty()) return remap;

	LogicalOperator &child = SkipProjections(*agg.children[0]);
	if (child.type != LogicalOperatorType::LOGICAL_GET) return remap;
	auto &get = child.Cast<LogicalGet>();
	if (!IsHttpSQLScan(get)) return remap;
	auto &bind_data = get.bind_data->Cast<HttpSQLBindData>();
	if (bind_data.agg_pushdown) return remap;

	struct GroupInfo { string column; LogicalType type; };
	vector<GroupInfo> group_infos;
	auto &col_ids = get.GetColumnIds();
	for (auto &grp_expr : agg.groups) {
		if (grp_expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) return remap;
		auto &col_ref = grp_expr->Cast<BoundColumnRefExpression>();
		if (col_ref.Binding().table_index != get.table_index) return remap;
		if (col_ref.Binding().column_index >= col_ids.size()) return remap;
		auto &ci = col_ids[col_ref.Binding().column_index];
		if (ci.IsRowIdColumn() || ci.GetPrimaryIndex() >= get.names.size()) return remap;
		// JSON: MySQL groups by value (1 and 1.0 are one group), DuckDB by text; merged groups cannot be split again.
		if (col_ref.GetReturnType().HasAlias()) return remap;
		group_infos.push_back({get.names[ci.GetPrimaryIndex()].GetIdentifierName(), col_ref.GetReturnType()});
	}

	vector<AggInfo> agg_infos;
	for (auto &expr : agg.expressions) {
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) return remap;
		AggInfo info;
		if (!ClassifyAggregate(expr->Cast<BoundAggregateExpression>(), get, HttpSQLGetFilterSettings(&input.context),
		                       info)) return remap;
		agg_infos.push_back(std::move(info));
	}

	auto pushdown = make_uniq<AggPushdown>();
	idx_t num_groups = group_infos.size();
	idx_t num_aggs = agg_infos.size();
	idx_t total_cols = num_groups + num_aggs;

	vector<LogicalType> virtual_types;
	vector<string> virtual_names;

	for (idx_t i = 0; i < num_groups; i++) {
		virtual_types.push_back(group_infos[i].type);
		virtual_names.push_back("_g" + to_string(i));
		pushdown->output_cols.push_back({"", group_infos[i].column, group_infos[i].type});
	}

	bool has_count_rewrite = false;
	for (idx_t i = 0; i < num_aggs; i++) {
		auto &info = agg_infos[i];
		LogicalType vtype;
		switch (info.kind) {
		case AggKind::MIN: case AggKind::MAX:
			vtype = info.orig_type; break;
		case AggKind::SUM:
			// SUM of DECIMAL columns returns a wider DECIMAL in DuckDB
			// (e.g. DECIMAL(38,0) for DECIMAL(10,0)), and the MySQL result has
			// different precision than DuckDB's expected virtual type.
			// Skip pushdown for DECIMAL to avoid type-binding errors; DuckDB
			// will compute the sum locally on the raw scanned values.
			if (info.orig_type.id() == LogicalTypeId::DECIMAL) {
				return remap; // Don't push down SUM(DECIMAL) — type-binding is complex
			}
			// SUM of integers is HUGEINT in DuckDB; the server returns it as BIGINT and fails on overflow.
			vtype = (info.orig_type == LogicalType::HUGEINT) ? LogicalType::BIGINT : info.orig_type;
			break;
		case AggKind::COUNT_STAR: case AggKind::COUNT_COL:
			vtype = LogicalType::BIGINT; has_count_rewrite = true; break;
		}
		virtual_types.push_back(vtype);
		virtual_names.push_back("_a" + to_string(i));
		pushdown->output_cols.push_back({info.func, info.column, vtype});
	}

	// ── Save WHERE from table_filters (group-col filters pushed down to Get) ──
	// After SetColumnIds/names the old filter_to_col mapping is invalid; save
	// the SQL WHERE string now so HttpSQLProduce can use it in agg mode.
	if (get.table_filters.HasFilters()) {
		bind_data.agg_where_clause =
		    HttpSQLBuildWhereFromTableFilters(get.table_filters, get.GetColumnIds(), bind_data.all_names,
		                                      HttpSQLGetFilterSettings(&input.context), &bind_data.agg_eq_filters);
		get.table_filters.ClearFilters();
	}

	// ── Merge pre_filter_where (non-group-col filters from parent LogicalFilter) ──
	// FilterPushdown cannot push non-group-column filters through an aggregate;
	// they stay as a LogicalFilter above the aggregate.  CaptureParentFilterWhereForAgg
	// ran top-down and captured those as SQL before the column rewrite below.
	if (!bind_data.pre_filter_where.empty()) {
		if (bind_data.agg_where_clause.empty()) {
			bind_data.agg_where_clause = bind_data.pre_filter_where;
		} else {
			bind_data.agg_where_clause =
			    "(" + bind_data.agg_where_clause + ") AND (" + bind_data.pre_filter_where + ")";
		}
		bind_data.pre_filter_where.clear();
	}

	vector<ColumnIndex> new_col_ids;
	for (idx_t i = 0; i < total_cols; i++) new_col_ids.push_back(ColumnIndex(i));
	get.SetColumnIds(std::move(new_col_ids));
	get.returned_types = virtual_types;
	vector<Identifier> virtual_names_ident;
	for (auto &n : virtual_names) virtual_names_ident.push_back(Identifier(n));
	get.names = virtual_names_ident;
	get.projection_ids.clear();
	bind_data.agg_pushdown = std::move(pushdown);

	// ── Sync ArrowScanFunctionData schema to virtual columns ────────────────
	// ArrowScanInitGlobal / ArrowToDuckDB uses schema_root + arrow_table to
	// map column_ids → Arrow types. After agg_pushdown they hold virtual cols
	// (0..total_cols-1), so we must update all three schema structures.
	bind_data.all_types = virtual_types;
	// Release the old Arrow schema before overwriting.
	if (bind_data.schema_root.arrow_schema.release) {
		bind_data.schema_root.arrow_schema.release(&bind_data.schema_root.arrow_schema);
	}
	auto options = HttpSQLArrowProperties(input.context);
	ArrowConverter::ToArrowSchema(&bind_data.schema_root.arrow_schema, virtual_types, virtual_names, options);
	bind_data.arrow_table = ArrowTableSchema();
	ArrowTableFunction::PopulateArrowTableSchema(input.context, bind_data.arrow_table,
	                                              bind_data.schema_root.arrow_schema);

	for (idx_t i = 0; i < num_groups; i++) {
		agg.groups[i] = make_uniq<BoundColumnRefExpression>(
		    group_infos[i].type, ColumnBinding(get.table_index, ProjectionIndex(i)));
	}

	FunctionBinder function_binder(input.context);
	for (idx_t i = 0; i < num_aggs; i++) {
		idx_t vcol = num_groups + i;
		auto &info = agg_infos[i];
		auto &expr = agg.expressions[i];

		switch (info.kind) {
		case AggKind::MIN: case AggKind::MAX: {
			auto &agg_expr = expr->Cast<BoundAggregateExpression>();
			agg_expr.GetChildrenMutable().clear();
			agg_expr.GetChildrenMutable().push_back(make_uniq<BoundColumnRefExpression>(
			    info.orig_type, ColumnBinding(get.table_index, ProjectionIndex(vcol))));
			break;
		}
		case AggKind::SUM: {
			auto &vtype = virtual_types[vcol];
			auto sum_func = LookupAggFunction(input.context, "sum", {vtype});
			vector<unique_ptr<Expression>> children;
			children.push_back(make_uniq<BoundColumnRefExpression>(vtype, ColumnBinding(get.table_index, ProjectionIndex(vcol))));
			expr = function_binder.BindAggregateFunction(sum_func, std::move(children), nullptr,
			                                             AggregateType::NON_DISTINCT);
			break;
		}
		case AggKind::COUNT_STAR: case AggKind::COUNT_COL: {
			auto sum_func = LookupAggFunction(input.context, "sum", {LogicalType::BIGINT});
			vector<unique_ptr<Expression>> children;
			children.push_back(make_uniq<BoundColumnRefExpression>(
			    LogicalType::BIGINT, ColumnBinding(get.table_index, ProjectionIndex(vcol))));
			expr = function_binder.BindAggregateFunction(sum_func, std::move(children), nullptr,
			                                             AggregateType::NON_DISTINCT);
			break;
		}
		}
	}

	// ── Bug fix: bypass intermediate projections between aggregate and Get ──
	// SELECT * (or any subquery that adds a LogicalProjection) leaves a
	// projection whose expressions reference the original Get column bindings.
	// After the virtual-column rewrite those bindings are invalid; remove the
	// intermediate projection(s) by making the aggregate's direct child the Get.
	if (agg.children[0].get() != &child) {
		LogicalOperator *cur = agg.children[0].get();
		while (cur->type == LogicalOperatorType::LOGICAL_PROJECTION && !cur->children.empty() &&
		       cur->children[0].get() != &child) {
			cur = cur->children[0].get();
		}
		if (!cur->children.empty() && cur->children[0].get() == &child) {
			agg.children[0] = std::move(cur->children[0]);
		}
	}

	if (has_count_rewrite) {
		auto proj_index = input.optimizer.binder.GenerateTableIndex();
		vector<unique_ptr<Expression>> proj_exprs;
		for (idx_t i = 0; i < num_groups; i++) {
			proj_exprs.push_back(make_uniq<BoundColumnRefExpression>(
			    group_infos[i].type, ColumnBinding(agg.group_index, ProjectionIndex(i))));
		}
		for (idx_t i = 0; i < num_aggs; i++) {
			auto binding = ColumnBinding(agg.aggregate_index, ProjectionIndex(i));
			auto new_type = agg.expressions[i]->GetReturnType();
			auto &orig_type = agg_infos[i].orig_type;
			unique_ptr<Expression> ref = make_uniq<BoundColumnRefExpression>(new_type, binding);
			bool is_count = agg_infos[i].kind == AggKind::COUNT_STAR || agg_infos[i].kind == AggKind::COUNT_COL;
			if (is_count && num_groups == 0) {
				// No partial counts at all (conflicting shard keys leave no shard to ask): SUM gives NULL, COUNT is 0.
				auto coalesce = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, new_type);
				coalesce->GetChildrenMutable().push_back(std::move(ref));
				coalesce->GetChildrenMutable().push_back(
				    make_uniq<BoundConstantExpression>(Value::BIGINT(0).DefaultCastAs(new_type)));
				ref = std::move(coalesce);
			}
			if (new_type != orig_type)
				proj_exprs.push_back(BoundCastExpression::AddCastToType(input.context, std::move(ref), orig_type));
			else
				proj_exprs.push_back(std::move(ref));
		}
		for (idx_t i = 0; i < num_groups; i++)
			remap[ColumnBinding(agg.group_index, ProjectionIndex(i))] = ColumnBinding(proj_index, ProjectionIndex(i));
		for (idx_t i = 0; i < num_aggs; i++)
			remap[ColumnBinding(agg.aggregate_index, ProjectionIndex(i))] = ColumnBinding(proj_index, ProjectionIndex(num_groups + i));

		auto proj = make_uniq<LogicalProjection>(proj_index, std::move(proj_exprs));
		if (op->has_estimated_cardinality) proj->SetEstimatedCardinality(op->estimated_cardinality);
		proj->children.push_back(std::move(op));
		op = std::move(proj);
	}
	return remap;
}

// The arrow scan does not re-apply the filters it hands to the server. A filter that does not translate in
// full, or that MySQL would evaluate differently (JSON, FLOAT, casts, string ranges without binary
// collation), moves out of the Get into a LogicalFilter that DuckDB evaluates; one that goes out as a
// superset (a long IN list as [min, max]) stays on the Get and gets a copy in that LogicalFilter. Runs before
// the aggregate and top-N pushdowns, which then no longer see the Get directly below them and leave it alone.
static void KeepUnpushableFiltersInDuckDB(ClientContext &context, unique_ptr<LogicalOperator> &op) {
	for (auto &child : op->children) {
		KeepUnpushableFiltersInDuckDB(context, child);
	}
	if (op->type != LogicalOperatorType::LOGICAL_GET) return;
	auto &get = op->Cast<LogicalGet>();
	if (!IsHttpSQLScan(get)) return;
	get.bind_data->Cast<HttpSQLBindData>().filters_classified = true;
	if (!get.table_filters.HasFilters()) return;

	auto settings = HttpSQLGetFilterSettings(&context);
	auto &col_ids = get.GetColumnIds();
	vector<ProjectionIndex> moved;
	vector<unique_ptr<Expression>> kept;
	for (auto &entry : get.table_filters) {
		idx_t proj_idx = entry.GetIndex().GetIndex();
		if (proj_idx >= col_ids.size() || col_ids[proj_idx].IsRowIdColumn()) continue;
		idx_t phys = col_ids[proj_idx].GetPrimaryIndex();
		if (phys >= get.names.size()) continue;
		auto pushdown = HttpSQLClassifyFilter(WriteIdentifier(get.names[phys].GetIdentifierName()), entry.Filter(), settings);
		if (pushdown == HttpSQLFilterPushdown::EXACT) {
			continue;
		}
		BoundColumnRefExpression col(get.returned_types[phys], ColumnBinding(get.table_index, entry.GetIndex()));
		kept.push_back(entry.Filter().ToExpression(col));
		if (pushdown == HttpSQLFilterPushdown::NONE) {
			moved.push_back(entry.GetIndex());
		}
	}
	if (kept.empty()) return;
	for (auto idx : moved) {
		get.table_filters.RemoveFilterByColumnIndex(idx);
	}

	// The Get now has to output the filter columns too; the filter's projection map puts back exactly the
	// bindings the parent used.
	auto filter = make_uniq<LogicalFilter>();
	filter->expressions = std::move(kept);
	filter->projection_map = std::move(get.projection_ids);
	get.projection_ids.clear();
	if (get.has_estimated_cardinality) filter->SetEstimatedCardinality(get.estimated_cardinality);
	filter->children.push_back(std::move(op));
	op = std::move(filter);
}

// The arrow scan only sees per-column filters; one DuckDB cannot split by column (an OR across columns, or of
// IN lists) stays in a LogicalFilter above the scan, and MySQL would return the whole table. Send what
// translates of it as well: DuckDB still evaluates the filter, so MySQL only has to keep a superset. Runs
// before KeepUnpushableFiltersInDuckDB, whose filters are already on the Get's WHERE or cannot go there.
//
// DuckDB's IN clause rewriter turns an IN list of 5+ constants that it may evaluate for every row (the first
// operand of an OR, say) into a MARK join with the constants; the filter then tests the join's mark column.
static bool HasTableFilterOn(LogicalGet &get, const column_binding_set_t &columns) {
	for (auto &binding : columns) {
		for (auto &entry : get.table_filters) {
			if (binding.table_index == get.table_index && entry.GetIndex().GetIndex() == binding.column_index.GetIndex()) {
				return true;
			}
		}
	}
	return false;
}

static void PushKeptFiltersToScan(ClientContext &context, LogicalOperator &op) {
	for (auto &child : op.children) {
		PushKeptFiltersToScan(context, *child);
	}
	if (op.type != LogicalOperatorType::LOGICAL_FILTER || op.children.size() != 1) return;
	vector<std::pair<TableIndex, unique_ptr<Expression>>> in_lists; // mark column → the IN it stands for
	LogicalOperator *below = op.children[0].get();
	while (below->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &join = below->Cast<LogicalComparisonJoin>();
		if (join.join_type != JoinType::MARK || join.conditions.size() != 1 || !join.conditions[0].IsComparison() ||
		    join.conditions[0].GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
		    join.children[1]->type != LogicalOperatorType::LOGICAL_CHUNK_GET) {
			return;
		}
		auto &values = join.children[1]->Cast<LogicalColumnDataGet>();
		auto in = make_uniq<BoundOperatorExpression>(ExpressionType::COMPARE_IN, LogicalType::BOOLEAN);
		in->GetChildrenMutable().push_back(join.conditions[0].GetLHS().Copy());
		for (auto &row : values.collection->Rows()) {
			in->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(row.GetValue(0)));
		}
		in_lists.emplace_back(join.mark_index, std::move(in));
		below = join.children[0].get();
	}
	if (below->type != LogicalOperatorType::LOGICAL_GET) return;
	auto &get = below->Cast<LogicalGet>();
	if (!IsHttpSQLScan(get)) return;

	auto settings = HttpSQLGetFilterSettings(&context);
	auto &col_ids = get.GetColumnIds();
	HttpSQLColumnNameFun column_name = [&](const Expression &expr, bool exact) -> string {
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) return "";
		auto binding = expr.Cast<BoundColumnRefExpression>().Binding();
		for (auto &in_list : in_lists) {
			if (binding.table_index == in_list.first) {
				auto s = HttpSQLKeptFilterToSQL(*in_list.second, column_name, settings, exact);
				return s.empty() ? "" : "(" + s + ")";
			}
		}
		if (binding.table_index != get.table_index || binding.column_index >= col_ids.size()) return "";
		auto &ci = col_ids[binding.column_index];
		if (ci.IsRowIdColumn() || ci.GetPrimaryIndex() >= get.names.size()) return "";
		return WriteIdentifier(get.names[ci.GetPrimaryIndex()].GetIdentifierName());
	};
	vector<string> parts;
	for (auto &expr : op.expressions) {
		// A filter on one column is DuckDB's: it already went to the Get as a table filter (an OR of
		// equalities as an optional IN) or could not; sending it again only repeats it.
		// A mark column counts as the column its IN tests, so a lone long IN is DuckDB's too.
		column_binding_set_t columns;
		std::function<void(const Expression &)> collect = [&](const Expression &e) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(e, [&](const BoundColumnRefExpression &ref) {
				for (auto &in_list : in_lists) {
					if (ref.Binding().table_index == in_list.first) {
						collect(*in_list.second->Cast<BoundOperatorExpression>().GetChildren()[0]);
						return;
					}
				}
				columns.insert(ref.Binding());
			});
		};
		collect(*expr);
		if (columns.size() < 2 && (in_lists.empty() || HasTableFilterOn(get, columns))) continue;
		auto s = HttpSQLKeptFilterToSQL(*expr, column_name, settings);
		if (!s.empty()) parts.push_back(s);
	}
	get.bind_data->Cast<HttpSQLBindData>().kept_filter_where = StringUtil::Join(parts, " AND ");
}

static column_binding_map_t<ColumnBinding> OptimizePlan(OptimizerExtensionInput &input,
                                                        unique_ptr<LogicalOperator> &op) {
	// Top-down: capture parent LogicalFilter WHERE before children are processed,
	// so the column bindings are still valid (the bottom-up agg rewrite below
	// will later replace them with virtual _g0/_a0 names).
	CaptureParentFilterWhereForAgg(*op);

	column_binding_map_t<ColumnBinding> all_remaps;
	for (auto &child : op->children) {
		auto child_remaps = OptimizePlan(input, child);
		all_remaps.insert(child_remaps.begin(), child_remaps.end());
	}
	if (!all_remaps.empty()) RemapOperatorBindings(*op, all_remaps);

	auto agg_remap = TryHandleAggregate(input, op);
	all_remaps.insert(agg_remap.begin(), agg_remap.end());

	if (op->type == LogicalOperatorType::LOGICAL_LIMIT)
		HandleLimit(input.context, op->Cast<LogicalLimit>());
	else if (op->type == LogicalOperatorType::LOGICAL_TOP_N)
		HandleTopN(input.context, op->Cast<LogicalTopN>());

	return all_remaps;
}

void HttpSQLOptimizer::Optimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	PushKeptFiltersToScan(input.context, *plan);
	KeepUnpushableFiltersInDuckDB(input.context, plan);
	auto remaps = OptimizePlan(input, plan);
	if (!remaps.empty()) RemapOperatorBindings(*plan, remaps);
}

} // namespace duckdb
