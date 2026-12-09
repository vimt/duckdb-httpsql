#pragma once
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "httpsql_config.hpp"
#include <atomic>

namespace duckdb {

class HttpSQLTableEntry : public TableCatalogEntry {
public:
	HttpSQLTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info);

	const ColumnList &GetColumns() const override {
		return column_list_;
	}
	unique_ptr<BaseStatistics> GetStatistics(ClientContext &, column_t) override;
	TableFunction GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) override;
	TableStorageInfo GetStorageInfo(ClientContext &) override;
	void BindUpdateConstraints(Binder &, LogicalGet &, LogicalProjection &, LogicalUpdate &,
	                           ClientContext &) override;

private:
	ColumnList column_list_;
	// Written by a catalog refresh while other connections plan queries with it.
	std::atomic<idx_t> row_estimate_ {0};
	// Column names, types and nullability as the server described them; a refresh reuses this entry
	// while the signature is unchanged.
	string signature_;

public:
	void SetRowEstimate(idx_t n) { row_estimate_ = n; }
	void SetSignature(string s) { signature_ = std::move(s); }
	const string &GetSignature() const { return signature_; }
};

} // namespace duckdb
