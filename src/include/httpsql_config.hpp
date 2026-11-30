#pragma once
#include "duckdb.hpp"

namespace duckdb {

// Not "ColumnInfo": DuckDB already has duckdb::ColumnInfo (read_csv.hpp, two vectors, 48 bytes).
// Same qualified name = ODR violation; inside a host that exports DuckDB symbols (duckdb-go
// links with -rdynamic) std::vector<ColumnInfo>::_M_realloc_append bound to the host's copy,
// laid out our 72-byte elements as 48-byte ones and crashed on the first catalog lookup.
struct HttpSQLColumnInfo {
	string name;
	bool is_nullable = false;
	string duckdb_type; // DuckDB type string supplied by the server (e.g. "DECIMAL(10,4)", "JSON")
};

} // namespace duckdb
