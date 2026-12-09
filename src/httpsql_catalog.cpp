#include "httpsql_catalog.hpp"
#include "httpsql_schema_entry.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/storage/database_size.hpp"
#include "yyjson.hpp"

using namespace duckdb_yyjson;

namespace duckdb {

HttpSQLCatalog::HttpSQLCatalog(AttachedDatabase &db_p, const string &server_url, int timeout_sec, int schema_ttl_sec)
    : Catalog(db_p), http(server_url, timeout_sec), server_url_(server_url), schema_ttl_sec_(schema_ttl_sec) {
}

void HttpSQLCatalog::Initialize(bool) {}

// Parses a JSON array of strings. Anything else (truncated body, an error object, a non-string item)
// returns false: an unreadable listing must not read as "the server has no schemas".
static bool ParseStringArray(const string &json, vector<string> &result) {
	auto *doc = yyjson_read(json.c_str(), json.size(), 0);
	if (!doc) {
		return false;
	}
	auto *root = yyjson_doc_get_root(doc);
	bool ok = yyjson_is_arr(root);
	if (ok) {
		size_t idx, max;
		yyjson_val *val;
		yyjson_arr_foreach(root, idx, max, val) {
			if (!yyjson_is_str(val)) {
				ok = false;
				break;
			}
			result.emplace_back(yyjson_get_str(val));
		}
	}
	yyjson_doc_free(doc);
	return ok;
}

// Fetches /api/schemas and populates schema_entries_. Must be called under schema_lock_.
// A failed refresh keeps the previous listing (the server may be restarting); only the first load
// throws. Entries are never destroyed while the catalog lives: bound queries hold references to them.
void HttpSQLCatalog::EnsureSchemasLoaded() {
	auto now = std::chrono::steady_clock::now();
	if (schemas_loaded_) {
		if (schema_ttl_sec_ == 0) {
			return;
		}
		auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(now - schemas_loaded_at_).count();
		if (elapsed < schema_ttl_sec_) {
			return;
		}
	}

	auto resp = http.Get("/api/schemas");
	vector<string> names;
	string error;
	if (!resp.ok()) {
		error = StringUtil::Format("GET /api/schemas failed (status %d): %s", resp.status_code, resp.error);
	} else if (!ParseStringArray(resp.body, names)) {
		error = "GET /api/schemas returned an invalid body: " + resp.body.substr(0, 200);
	}
	if (!error.empty()) {
		if (!schemas_loaded_) {
			throw IOException("httpsql: %s", error);
		}
		schemas_loaded_at_ = now; // retry after another TTL instead of on every lookup
		return;
	}

	unordered_map<string, unique_ptr<HttpSQLSchemaEntry>> next;
	for (auto &name : names) {
		if (next.count(name)) {
			continue;
		}
		auto it = schema_entries_.find(name);
		if (it != schema_entries_.end()) {
			next[name] = std::move(it->second);
			schema_entries_.erase(it);
			continue;
		}
		CreateSchemaInfo info;
		info.SetSchema(Identifier(name));
		next[name] = make_uniq<HttpSQLSchemaEntry>(*this, info, schema_ttl_sec_);
	}
	for (auto &kv : schema_entries_) {
		retired_schemas_.push_back(std::move(kv.second));
	}
	schema_entries_ = std::move(next);
	schemas_loaded_at_ = now;
	schemas_loaded_ = true;
}

void HttpSQLCatalog::ScanSchemas(ClientContext &, std::function<void(SchemaCatalogEntry &)> callback) {
	// Entries outlive the catalog's listing (see retired_schemas_), so the callbacks can run unlocked.
	vector<SchemaCatalogEntry *> entries;
	{
		lock_guard<mutex> l(schema_lock_);
		EnsureSchemasLoaded();
		for (auto &kv : schema_entries_) {
			entries.push_back(kv.second.get());
		}
	}
	for (auto entry : entries) {
		callback(*entry);
	}
}

optional_ptr<SchemaCatalogEntry> HttpSQLCatalog::LookupSchema(CatalogTransaction,
                                                                  const EntryLookupInfo &schema_lookup,
                                                                  OnEntryNotFound if_not_found) {
	lock_guard<mutex> l(schema_lock_);
	EnsureSchemasLoaded();

	auto schema_name = schema_lookup.GetEntryName();
	auto it = schema_entries_.find(schema_name);
	// DuckDB asks for "main" when the query names no schema. Map it only when the server has exactly one
	// schema: with several, picking one would silently read whichever table happens to share the name.
	if (it == schema_entries_.end() && schema_name == DEFAULT_SCHEMA) {
		if (schema_entries_.size() == 1) {
			return schema_entries_.begin()->second.get();
		}
		if (if_not_found != OnEntryNotFound::RETURN_NULL) {
			throw BinderException("httpsql catalog has %d schemas; qualify the table with its schema name",
			                      schema_entries_.size());
		}
		return nullptr;
	}
	if (it == schema_entries_.end()) {
		if (if_not_found != OnEntryNotFound::RETURN_NULL) {
			throw BinderException("Schema \"%s\" not found in httpsql catalog", schema_name);
		}
		return nullptr;
	}
	return it->second.get();
}

optional_ptr<CatalogEntry> HttpSQLCatalog::CreateSchema(CatalogTransaction, CreateSchemaInfo &) {
	throw BinderException("httpsql catalog is read-only");
}
void HttpSQLCatalog::DropSchema(ClientContext &, DropInfo &) {
	throw BinderException("httpsql catalog is read-only");
}
PhysicalOperator &HttpSQLCatalog::PlanCreateTableAs(ClientContext &, PhysicalPlanGenerator &,
                                                       LogicalCreateTable &, PhysicalOperator &) {
	throw NotImplementedException("httpsql catalog is read-only");
}
PhysicalOperator &HttpSQLCatalog::PlanInsert(ClientContext &, PhysicalPlanGenerator &, LogicalInsert &,
                                                optional_ptr<PhysicalOperator>) {
	throw NotImplementedException("httpsql catalog is read-only");
}
PhysicalOperator &HttpSQLCatalog::PlanDelete(ClientContext &, PhysicalPlanGenerator &, LogicalDelete &,
                                                PhysicalOperator &) {
	throw NotImplementedException("httpsql catalog is read-only");
}
PhysicalOperator &HttpSQLCatalog::PlanUpdate(ClientContext &, PhysicalPlanGenerator &, LogicalUpdate &,
                                                PhysicalOperator &) {
	throw NotImplementedException("httpsql catalog is read-only");
}
unique_ptr<LogicalOperator> HttpSQLCatalog::BindCreateIndex(Binder &, CreateStatement &,
                                                               TableCatalogEntry &,
                                                               unique_ptr<LogicalOperator>) {
	throw NotImplementedException("httpsql catalog is read-only");
}
DatabaseSize HttpSQLCatalog::GetDatabaseSize(ClientContext &) {
	DatabaseSize size;
	memset(&size, 0, sizeof(size));
	return size;
}

} // namespace duckdb
