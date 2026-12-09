#pragma once
#include "httpsql_http_client.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include <functional>
#include <memory>
#include <string>

namespace duckdb {

// Creates an ArrowArrayStreamWrapper that streams Arrow IPC record batches
// incrementally from a streaming HTTP response body.
// Takes ownership of the body stream; reads one batch at a time from the socket
// so the full response never needs to be buffered in memory.
//
// check_schema, if set, sees the stream's schema before any batch is decoded; a non-empty return
// fails the scan with that message.
using HttpSQLSchemaCheck = std::function<std::string(const ArrowSchema &)>;
unique_ptr<ArrowArrayStreamWrapper> HttpSQLMakeIPCStream(std::unique_ptr<HttpSQLBodyStream> stream,
                                                         HttpSQLSchemaCheck check_schema = nullptr);

} // namespace duckdb
