#include "httpsql_schema_entry.hpp"
#include "httpsql_catalog.hpp"
#include "httpsql_table_entry.hpp"

#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "yyjson.hpp"

using namespace duckdb_yyjson;

namespace duckdb {

// DuckDBTypeToLogical parses a DuckDB type string supplied by the Go server's
// duckdb_type field (e.g. "DECIMAL(10,4)", "TIMESTAMP", "JSON") into a LogicalType.
static LogicalType DuckDBTypeToLogical(const string &type) {
	string upper = type;
	StringUtil::Trim(upper);
	StringUtil::Upper(upper);
	if (upper == "TINYINT")   return LogicalType::TINYINT;
	if (upper == "SMALLINT")  return LogicalType::SMALLINT;
	if (upper == "INTEGER")   return LogicalType::INTEGER;
	if (upper == "BIGINT")    return LogicalType::BIGINT;
	if (upper == "UTINYINT")  return LogicalType::UTINYINT;
	if (upper == "USMALLINT") return LogicalType::USMALLINT;
	if (upper == "UINTEGER")  return LogicalType::UINTEGER;
	if (upper == "UBIGINT")   return LogicalType::UBIGINT;
	if (upper == "FLOAT")     return LogicalType::FLOAT;
	if (upper == "DOUBLE")    return LogicalType::DOUBLE;
	if (upper == "DATE")      return LogicalType::DATE;
	if (upper == "TIMESTAMP") return LogicalType::TIMESTAMP;
	if (upper == "TIME")      return LogicalType::TIME;
	if (upper == "BLOB")      return LogicalType::BLOB;
	if (upper == "JSON")      return LogicalType::JSON();
	if (upper == "VARCHAR")   return LogicalType::VARCHAR;
	// DECIMAL(precision,scale)
	if (upper.substr(0, 7) == "DECIMAL") {
		auto lp = upper.find('(');
		auto cm = upper.find(',', lp);
		auto rp = upper.find(')', cm);
		if (lp != string::npos && cm != string::npos && rp != string::npos) {
			int64_t p = std::stoll(upper.substr(lp + 1, cm - lp - 1));
			int64_t s = std::stoll(upper.substr(cm + 1, rp - cm - 1));
			return LogicalType::DECIMAL(p, s);
		}
	}
	return LogicalType::VARCHAR;
}

struct TableParseResult {
	string name;
	vector<HttpSQLColumnInfo> columns;
	int64_t row_estimate = 0;
};

// Strict: a body that is not an array of {name, columns: [{name, duckdb_type, ...}]} returns false,
// so a truncated or error response cannot read as "this schema has no tables".
static bool ParseTablesJSON(const string &json, vector<TableParseResult> &result) {
	auto *doc = yyjson_read(json.c_str(), json.size(), 0);
	if (!doc) {
		return false;
	}
	auto *root = yyjson_doc_get_root(doc);
	bool ok = yyjson_is_arr(root);
	size_t tidx, tmax;
	yyjson_val *tobj;
	if (ok) {
		yyjson_arr_foreach(root, tidx, tmax, tobj) {
			auto *name = yyjson_obj_get(tobj, "name");
			auto *cols = yyjson_obj_get(tobj, "columns");
			if (!yyjson_is_obj(tobj) || !yyjson_is_str(name) || !yyjson_is_arr(cols)) {
				ok = false;
				break;
			}
			TableParseResult tbl;
			tbl.name = yyjson_get_str(name);
			size_t cidx, cmax;
			yyjson_val *cobj;
			yyjson_arr_foreach(cols, cidx, cmax, cobj) {
				auto *cname = yyjson_obj_get(cobj, "name");
				auto *nullable = yyjson_obj_get(cobj, "nullable");
				auto *duckdb_type = yyjson_obj_get(cobj, "duckdb_type");
				if (!yyjson_is_obj(cobj) || !yyjson_is_str(cname) || !yyjson_is_str(duckdb_type)) {
					ok = false;
					break;
				}
				HttpSQLColumnInfo col;
				col.name = yyjson_get_str(cname);
				col.duckdb_type = yyjson_get_str(duckdb_type);
				if (yyjson_is_bool(nullable)) {
					col.is_nullable = yyjson_get_bool(nullable);
				}
				tbl.columns.push_back(std::move(col));
			}
			if (!ok) {
				break;
			}
			auto *row_est = yyjson_obj_get(tobj, "row_estimate");
			if (row_est && yyjson_is_int(row_est)) {
				tbl.row_estimate = yyjson_get_int(row_est);
			}
			result.push_back(std::move(tbl));
		}
	}
	yyjson_doc_free(doc);
	return ok;
}

// Column names, types and nullability in order. A refresh reuses a table's entry while this is unchanged,
// so only a table whose columns changed gets a new entry (and retires the old one).
static string TableSignature(const TableParseResult &tbl) {
	string sig;
	for (auto &col : tbl.columns) {
		sig += col.name + "\x1f" + col.duckdb_type + (col.is_nullable ? "\x1fN" : "\x1fR") + "\x1e";
	}
	return sig;
}

HttpSQLSchemaEntry::HttpSQLSchemaEntry(Catalog &catalog, CreateSchemaInfo &info, int ttl_sec)
    : SchemaCatalogEntry(catalog, info), ttl_sec_(ttl_sec) {
}

// Same refresh rules as HttpSQLCatalog::EnsureSchemasLoaded: a failed refresh keeps the previous
// listing, and entries are retired rather than destroyed (bound queries may still reference them).
// An unchanged table keeps its entry. Must be called under tables_lock_.
void HttpSQLSchemaEntry::EnsureTablesLoaded(ClientContext &context) {
	auto now = std::chrono::steady_clock::now();
	if (tables_loaded_) {
		if (ttl_sec_ == 0) {
			return;
		}
		auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(now - tables_loaded_at_).count();
		if (elapsed < ttl_sec_) {
			return;
		}
	}

	auto &cat = catalog.Cast<HttpSQLCatalog>();
	auto resp = cat.http.Get("/api/schemas/" + name + "/tables");
	vector<TableParseResult> parsed;
	string error;
	if (!resp.ok()) {
		error = StringUtil::Format("GET /api/schemas/%s/tables failed (status %d): %s", name, resp.status_code,
		                           resp.error);
	} else if (!ParseTablesJSON(resp.body, parsed)) {
		error = StringUtil::Format("GET /api/schemas/%s/tables returned an invalid body: %s", name,
		                           resp.body.substr(0, 200));
	}
	if (!error.empty()) {
		if (!tables_loaded_) {
			throw IOException("httpsql: %s", error);
		}
		tables_loaded_at_ = now;
		return;
	}

	// Build every new entry first; unchanged tables are taken over from tables_ only afterwards, so a
	// bad entry (an unparsable type) leaves tables_ untouched and counts as a failed refresh.
	unordered_map<string, unique_ptr<CatalogEntry>> next;
	try {
		for (auto &tbl : parsed) {
			if (tbl.columns.empty() || next.count(tbl.name)) {
				continue;
			}
			auto signature = TableSignature(tbl);
			auto it = tables_.find(tbl.name);
			if (it != tables_.end() && it->second->Cast<HttpSQLTableEntry>().GetSignature() == signature) {
				it->second->Cast<HttpSQLTableEntry>().SetRowEstimate(static_cast<idx_t>(tbl.row_estimate));
				next[tbl.name] = nullptr; // reused below
				continue;
			}
			auto create_info = make_uniq<CreateTableInfo>((SchemaCatalogEntry &)*this, Identifier(tbl.name));
			for (auto &col : tbl.columns) {
				ColumnDefinition column(Identifier(col.name), DuckDBTypeToLogical(col.duckdb_type));
				if (!col.is_nullable) {
					auto col_idx = create_info->columns.LogicalColumnCount();
					create_info->constraints.push_back(make_uniq<NotNullConstraint>(LogicalIndex(col_idx)));
				}
				create_info->columns.AddColumn(std::move(column));
			}
			auto entry = make_uniq<HttpSQLTableEntry>(catalog, *this, *create_info);
			entry->SetRowEstimate(static_cast<idx_t>(tbl.row_estimate));
			entry->SetSignature(std::move(signature));
			next[tbl.name] = std::move(entry);
		}
	} catch (std::exception &) {
		if (!tables_loaded_) {
			throw;
		}
		tables_loaded_at_ = now;
		return;
	}
	for (auto &kv : next) {
		if (!kv.second) {
			kv.second = std::move(tables_[kv.first]);
			tables_.erase(kv.first);
		}
	}
	for (auto &kv : tables_) {
		retired_tables_.push_back(std::move(kv.second));
	}
	tables_ = std::move(next);
	tables_loaded_at_ = now;
	tables_loaded_ = true;
}

optional_ptr<CatalogEntry> HttpSQLSchemaEntry::CreateTable(CatalogTransaction, BoundCreateTableInfo &) {
	throw BinderException("httpsql catalog is read-only");
}
optional_ptr<CatalogEntry> HttpSQLSchemaEntry::CreateFunction(CatalogTransaction, CreateFunctionInfo &) {
	throw BinderException("httpsql catalog is read-only");
}
optional_ptr<CatalogEntry> HttpSQLSchemaEntry::CreateIndex(CatalogTransaction, CreateIndexInfo &,
                                                              TableCatalogEntry &) {
	throw BinderException("httpsql catalog is read-only");
}
optional_ptr<CatalogEntry> HttpSQLSchemaEntry::CreateView(CatalogTransaction, CreateViewInfo &) {
	throw BinderException("httpsql catalog is read-only");
}
optional_ptr<CatalogEntry> HttpSQLSchemaEntry::CreateSequence(CatalogTransaction, CreateSequenceInfo &) {
	throw BinderException("httpsql catalog is read-only");
}
optional_ptr<CatalogEntry> HttpSQLSchemaEntry::CreateTableFunction(CatalogTransaction, CreateTableFunctionInfo &) {
	throw BinderException("httpsql catalog is read-only");
}
optional_ptr<CatalogEntry> HttpSQLSchemaEntry::CreateCopyFunction(CatalogTransaction, CreateCopyFunctionInfo &) {
	throw BinderException("httpsql catalog is read-only");
}
optional_ptr<CatalogEntry> HttpSQLSchemaEntry::CreatePragmaFunction(CatalogTransaction, CreatePragmaFunctionInfo &) {
	throw BinderException("httpsql catalog is read-only");
}
optional_ptr<CatalogEntry> HttpSQLSchemaEntry::CreateCollation(CatalogTransaction, CreateCollationInfo &) {
	throw BinderException("httpsql catalog is read-only");
}
optional_ptr<CatalogEntry> HttpSQLSchemaEntry::CreateType(CatalogTransaction, CreateTypeInfo &) {
	throw BinderException("httpsql catalog is read-only");
}
void HttpSQLSchemaEntry::Alter(CatalogTransaction, AlterInfo &) {
	throw BinderException("httpsql catalog is read-only");
}
void HttpSQLSchemaEntry::DropEntry(ClientContext &, DropInfo &) {
	throw BinderException("httpsql catalog is read-only");
}

void HttpSQLSchemaEntry::Scan(ClientContext &context, CatalogType type,
                                 const std::function<void(CatalogEntry &)> &callback) {
	if (type != CatalogType::TABLE_ENTRY && type != CatalogType::VIEW_ENTRY) return;
	// Entries are never destroyed while the catalog lives, so the callbacks can run unlocked.
	vector<CatalogEntry *> entries;
	{
		lock_guard<mutex> l(tables_lock_);
		EnsureTablesLoaded(context);
		for (auto &kv : tables_) entries.push_back(kv.second.get());
	}
	for (auto entry : entries) callback(*entry);
}

void HttpSQLSchemaEntry::Scan(CatalogType, const std::function<void(CatalogEntry &)> &) {
	throw NotImplementedException("Scan without context not supported");
}

optional_ptr<CatalogEntry> HttpSQLSchemaEntry::LookupEntry(CatalogTransaction transaction,
                                                               const EntryLookupInfo &lookup_info) {
	auto type = lookup_info.GetCatalogType();
	if (type != CatalogType::TABLE_ENTRY && type != CatalogType::VIEW_ENTRY) return nullptr;
	lock_guard<mutex> l(tables_lock_);
	EnsureTablesLoaded(transaction.GetContext());
	auto it = tables_.find(lookup_info.GetEntryName());
	return it == tables_.end() ? nullptr : optional_ptr<CatalogEntry>(it->second.get());
}

} // namespace duckdb
