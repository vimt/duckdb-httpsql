#include "httpsql_extension.hpp"
#include "httpsql_storage.hpp"
#include "httpsql_optimizer.hpp"
#include "httpsql_scanner.hpp"

#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"

using namespace duckdb;

static void LoadInternal(ExtensionLoader &loader) {
	auto &db = loader.GetDatabaseInstance();
	auto &config = DBConfig::GetConfig(db);

	StorageExtension::Register(config, "httpsql", make_shared_ptr<HttpSQLStorageExtension>());
	config.AddExtensionOption(HTTPSQL_MAX_IN_LIST_SIZE_SETTING,
	                          "IN lists longer than this are pushed to the server as a [min, max] range "
	                          "(numeric/temporal columns only); 0 pushes every IN list as a range",
	                          LogicalType::UBIGINT, Value::UBIGINT(HTTPSQL_DEFAULT_MAX_IN_LIST_SIZE));
	config.AddExtensionOption(HTTPSQL_ASSUME_BINARY_COLLATION_SETTING,
	                          "Treat the server's string ordering as DuckDB's (byte order, no space padding) so "
	                          "string ranges can be pushed down",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));

	OptimizerExtension opt;
	opt.optimize_function = HttpSQLOptimizer::Optimize;
	OptimizerExtension::Register(config, std::move(opt));
}

void HttpSQLExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(httpsql, loader) {
	LoadInternal(loader);
}
}
