#pragma once
#include <functional>
#include <mutex>
#include <memory>
#include <string>
#include <vector>
#include <sys/socket.h>
#include <netinet/in.h>

namespace duckdb {

struct HttpResponse {
	int status_code = 0;
	std::string body;
	std::string error;
	bool ok() const { return status_code >= 200 && status_code < 300; }
};

class HttpSQLHttpClient; // forward declaration

// Returns true once the query that owns a socket read has been cancelled.
// Polled while waiting for bytes, so a cancel does not wait for the server to write.
using HttpSQLInterruptCheck = std::function<bool()>;

// ─── Streaming HTTP response body reader ──────────────────────────────────────
//
// Reads the HTTP response body incrementally from the socket.
// Transparently decodes both chunked transfer-encoding and content-length
// responses into a flat byte stream.
//
// Owns the socket fd: returns it to the client's connection pool when the body
// is read cleanly to the end; closes it on error or early destruction.
class HttpSQLBodyStream {
public:
	HttpSQLBodyStream(HttpSQLHttpClient *client, int fd,
	                  const char *buf_data, size_t buf_start, size_t buf_end,
	                  bool is_chunked, int64_t content_length,
	                  int timeout_sec, HttpSQLInterruptCheck interrupted);
	~HttpSQLBodyStream();

	HttpSQLBodyStream(const HttpSQLBodyStream &) = delete;
	HttpSQLBodyStream &operator=(const HttpSQLBodyStream &) = delete;

	// Read exactly n bytes into dst. Returns false on EOF or error.
	bool ReadExact(void *dst, size_t n);

	bool Finished() const { return finished_; }

	// Checks that the HTTP body ends here (terminating chunk / all Content-Length bytes). Returns
	// false, with LastError set, if more data follows or the connection dropped first.
	bool FinishBody();
	const std::string &LastError() const { return error_; }
	// The error the server sent in the X-Httpsql-Error trailer when the query failed after the body
	// had started; the real cause, whatever the Arrow reader made of the cut-short stream.
	const std::string &ServerError() const { return server_error_; }

private:
	HttpSQLHttpClient *client_;
	int fd_;
	int timeout_sec_;
	HttpSQLInterruptCheck interrupted_;
	char buf_[8192];
	size_t buf_start_, buf_end_;
	bool buf_eof_ = false;

	bool is_chunked_;
	int64_t chunk_remaining_ = 0;    // bytes remaining in current chunk (chunked mode)
	int64_t content_remaining_ = -1; // bytes remaining total (content-length mode; -1 = unknown)
	bool finished_ = false;
	std::string error_;
	std::string server_error_;

	bool FillBuf();
	bool ReadByte(char &c);
	bool ReadLine(std::string &line);
	bool AdvanceChunk(); // read next chunk-size line
	bool ReadRaw(void *dst, size_t n);
};

struct HttpStreamingResponse {
	int status_code = 0;
	std::unique_ptr<HttpSQLBodyStream> body;
	std::string error;
	bool interrupted = false;
	bool ok() const { return status_code >= 200 && status_code < 300; }
};

// ─── HTTP client ──────────────────────────────────────────────────────────────
//
// Synchronous HTTP/1.1 client with persistent connection pool.
//
// Supported URL formats:
//   http://host:port[/path]          — TCP connection
//   http+unix:///abs/path/to.sock    — Unix domain socket
//
// DNS is resolved once at construction. Idle connections are reused across
// requests. On failure the request is retried on a fresh connection.
class HttpSQLHttpClient {
public:
	// timeout_sec: longest wait with no bytes received (and SO_SNDTIMEO for sends). 0 = no limit.
	explicit HttpSQLHttpClient(const std::string &base_url, int timeout_sec = 30);
	~HttpSQLHttpClient();

	HttpResponse Get(const std::string &path);
	HttpResponse Post(const std::string &path, const std::string &body);

	// Like Post but returns a streaming body reader instead of buffering the
	// entire response. On non-2xx status the error body is read into
	// HttpStreamingResponse::error and body is left null.
	// interrupted is polled while waiting for the response and while reading the body; when it
	// fires the connection is closed and resp.interrupted (or the body's LastError) reports it.
	HttpStreamingResponse PostStreaming(const std::string &path, const std::string &body,
	                                    const HttpSQLInterruptCheck &interrupted = nullptr);

	// Called by HttpSQLBodyStream on destruction.
	void ReleaseConn(int fd);
	void CloseConn(int fd);

private:
	bool is_unix_ = false;
	std::string unix_path_; // used when is_unix_ == true

	std::string host_;
	int port_ = 80;
	int timeout_sec_ = 30;

	// Resolved once in constructor (TCP only)
	struct sockaddr_storage server_addr_ {};
	socklen_t server_addr_len_ = 0;
	int addr_family_ = 0;
	int sock_proto_ = 0;
	bool addr_resolved_ = false;

	// Idle connection pool
	std::mutex pool_mutex_;
	std::vector<int> idle_conns_;
	static constexpr int kMaxIdleConns = 8;

	int NewConn();
	int AcquireConn();

	HttpResponse DoRequest(const std::string &method, const std::string &path,
	                       const std::string &body);
	HttpResponse DoRequestOnFd(int fd, const std::string &method, const std::string &path,
	                           const std::string &body);
	HttpStreamingResponse DoStreamingPostOnFd(int fd, const std::string &path,
	                                          const std::string &body,
	                                          const HttpSQLInterruptCheck &interrupted);
};

} // namespace duckdb
