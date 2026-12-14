#include "httpsql_http_client.hpp"

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <cctype>
#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>

namespace duckdb {

// ─── URL parsing ──────────────────────────────────────────────────────────────

// Returns true if url is http+unix scheme, and sets unix_path.
// http+unix:///var/run/httpsql.sock  →  unix_path = "/var/run/httpsql.sock"
static bool ParseUnixURL(const std::string &url, std::string &unix_path) {
	const std::string prefix = "http+unix://";
	if (url.substr(0, prefix.size()) != prefix) return false;
	// Everything after "http+unix://" up to '?' is the socket path.
	std::string rest = url.substr(prefix.size());
	auto qpos = rest.find('?');
	unix_path = (qpos != std::string::npos) ? rest.substr(0, qpos) : rest;
	return true;
}

static void ParseURL(const std::string &url, std::string &host, int &port) {
	std::string u = url;
	if (u.substr(0, 7) == "http://") u = u.substr(7);
	auto qpos = u.find('?');
	if (qpos != std::string::npos) u = u.substr(0, qpos);
	auto slash = u.find('/');
	std::string hostport = (slash != std::string::npos) ? u.substr(0, slash) : u;
	auto colon = hostport.find(':');
	if (colon != std::string::npos) {
		host = hostport.substr(0, colon);
		port = std::stoi(hostport.substr(colon + 1));
	} else {
		host = hostport;
		port = 80;
	}
}

// ─── Interruptible receive ────────────────────────────────────────────────────
//
// DuckDB cancels a query only by setting a flag (ClientContext::Interrupt). A thread blocked in
// recv() under SO_RCVTIMEO never looks at that flag, so a query whose server is slow to send its
// first byte (a filtered full-table scan) could not be cancelled until the server wrote something
// or the timeout fired. Waiting in short poll() slices lets the flag be checked; timeout_sec keeps
// its old meaning of "longest wait with no bytes received".

static constexpr int kRecvPollSliceMs = 200;
static const char *const kInterruptedError = "query interrupted";

static ssize_t RecvInterruptible(int fd, void *buf, size_t len, int timeout_sec,
                                 const HttpSQLInterruptCheck *interrupted, std::string &error) {
	int64_t idle_ms = 0;
	while (true) {
		if (interrupted && *interrupted && (*interrupted)()) {
			error = kInterruptedError;
			return -1;
		}
		struct pollfd pfd {};
		pfd.fd = fd;
		pfd.events = POLLIN;
		int rc = poll(&pfd, 1, kRecvPollSliceMs);
		if (rc < 0) {
			if (errno == EINTR) continue;
			error = std::string("poll() failed: ") + strerror(errno);
			return -1;
		}
		if (rc == 0) {
			idle_ms += kRecvPollSliceMs;
			if (timeout_sec > 0 && idle_ms >= (int64_t)timeout_sec * 1000) {
				error = "no data received for " + std::to_string(timeout_sec) + "s";
				return -1;
			}
			continue;
		}
		ssize_t n = recv(fd, buf, len, 0);
		if (n < 0) {
			if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
			error = std::string("recv() failed: ") + strerror(errno);
		}
		return n;
	}
}

// ─── Buffered reader (avoids one-syscall-per-byte) ───────────────────────────

struct ConnReader {
	int fd;
	int timeout_sec = 0;
	const HttpSQLInterruptCheck *interrupted = nullptr;
	std::string error; // why the last Fill() failed; empty on a clean close
	char buf[8192];
	size_t start = 0, end = 0;
	bool eof = false;

	bool Fill() {
		ssize_t n = RecvInterruptible(fd, buf, sizeof(buf), timeout_sec, interrupted, error);
		if (n <= 0) { eof = true; return false; }
		start = 0;
		end = (size_t)n;
		return true;
	}

	bool ReadByte(char &c) {
		if (start >= end && !Fill()) return false;
		c = buf[start++];
		return true;
	}

	// Read until \r\n (consumes \r\n, returns line without it)
	bool ReadLine(std::string &line) {
		line.clear();
		char c;
		while (ReadByte(c)) {
			if (c == '\r') { ReadByte(c); return true; } // consume \n
			line += c;
		}
		return false;
	}

	// Read exactly n bytes into out
	bool ReadExact(std::string &out, size_t n) {
		out.reserve(out.size() + n);
		while (n > 0) {
			if (start >= end && !Fill()) return false;
			size_t avail = std::min(n, end - start);
			out.append(buf + start, avail);
			start += avail;
			n -= avail;
		}
		return true;
	}
};

// ─── Constructor / Destructor ─────────────────────────────────────────────────

HttpSQLHttpClient::HttpSQLHttpClient(const std::string &base_url, int timeout_sec)
    : timeout_sec_(timeout_sec) {
	if (ParseUnixURL(base_url, unix_path_)) {
		is_unix_ = true;
		host_ = "localhost";  // used only in HTTP Host header
	} else {
		ParseURL(base_url, host_, port_);
		struct addrinfo hints {}, *res = nullptr;
		hints.ai_family   = AF_UNSPEC;
		hints.ai_socktype = SOCK_STREAM;
		if (getaddrinfo(host_.c_str(), std::to_string(port_).c_str(), &hints, &res) == 0 && res) {
			memcpy(&server_addr_, res->ai_addr, res->ai_addrlen);
			server_addr_len_ = (socklen_t)res->ai_addrlen;
			addr_family_     = res->ai_family;
			sock_proto_      = res->ai_protocol;
			addr_resolved_   = true;
			freeaddrinfo(res);
		}
	}
}

HttpSQLHttpClient::~HttpSQLHttpClient() {
	std::lock_guard<std::mutex> l(pool_mutex_);
	for (int fd : idle_conns_) close(fd);
	idle_conns_.clear();
}

// ─── Connection pool ──────────────────────────────────────────────────────────

int HttpSQLHttpClient::NewConn() {
	int fd = -1;

	if (is_unix_) {
		fd = socket(AF_UNIX, SOCK_STREAM, 0);
		if (fd < 0) return -1;
		struct sockaddr_un addr {};
		addr.sun_family = AF_UNIX;
		strncpy(addr.sun_path, unix_path_.c_str(), sizeof(addr.sun_path) - 1);
		if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
			close(fd);
			return -1;
		}
	} else {
		if (!addr_resolved_) return -1;
		fd = socket(addr_family_, SOCK_STREAM, sock_proto_);
		if (fd < 0) return -1;
		int one = 1;
		setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
		if (connect(fd, (struct sockaddr *)&server_addr_, server_addr_len_) < 0) {
			close(fd);
			return -1;
		}
	}

	// Receives are bounded by RecvInterruptible, not SO_RCVTIMEO (see there).
	if (timeout_sec_ > 0) {
		struct timeval tv { timeout_sec_, 0 };
		setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
	}
	return fd;
}

int HttpSQLHttpClient::AcquireConn() {
	{
		std::lock_guard<std::mutex> l(pool_mutex_);
		if (!idle_conns_.empty()) {
			int fd = idle_conns_.back();
			idle_conns_.pop_back();
			return fd;
		}
	}
	return NewConn();
}

void HttpSQLHttpClient::ReleaseConn(int fd) {
	std::lock_guard<std::mutex> l(pool_mutex_);
	if ((int)idle_conns_.size() < kMaxIdleConns) {
		idle_conns_.push_back(fd);
	} else {
		close(fd);
	}
}

void HttpSQLHttpClient::CloseConn(int fd) {
	if (fd >= 0) close(fd);
}

// ─── Request / Response ───────────────────────────────────────────────────────

HttpResponse HttpSQLHttpClient::DoRequestOnFd(int fd, const std::string &method,
                                               const std::string &path,
                                               const std::string &body) {
	HttpResponse resp;

	// Build and send request
	std::string req;
	req.reserve(256 + body.size());
	req += method; req += ' '; req += path; req += " HTTP/1.1\r\n";
	req += "Host: "; req += host_; req += ':'; req += std::to_string(port_); req += "\r\n";
	req += "Connection: keep-alive\r\n";
	if (!body.empty()) {
		req += "Content-Type: application/json\r\n";
		req += "Content-Length: "; req += std::to_string(body.size()); req += "\r\n";
	}
	req += "\r\n";
	req += body;

	// Send all bytes
	size_t sent = 0;
	while (sent < req.size()) {
		ssize_t n = send(fd, req.c_str() + sent, req.size() - sent, MSG_NOSIGNAL);
		if (n <= 0) { resp.error = "send() failed"; return resp; }
		sent += n;
	}

	// Read response headers
	ConnReader reader;
	reader.fd = fd;
	reader.timeout_sec = timeout_sec_;
	std::string status_line;
	if (!reader.ReadLine(status_line)) {
		resp.error = "recv() failed on status line";
		if (!reader.error.empty()) resp.error += ": " + reader.error;
		return resp;
	}

	// Parse status code: "HTTP/1.1 200 OK"
	auto sp1 = status_line.find(' ');
	if (sp1 != std::string::npos) {
		resp.status_code = std::stoi(status_line.substr(sp1 + 1));
	}

	bool is_chunked = false;
	int64_t content_length = -1;

	std::string header_line;
	while (reader.ReadLine(header_line) && !header_line.empty()) {
		auto colon = header_line.find(':');
		if (colon == std::string::npos) continue;
		std::string key   = header_line.substr(0, colon);
		std::string value = header_line.substr(colon + 1);
		// trim whitespace
		while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) value.erase(0, 1);
		// lowercase key for comparison
		for (auto &c : key) c = (char)tolower((unsigned char)c);
		if (key == "transfer-encoding") {
			for (auto &c : value) c = (char)tolower((unsigned char)c);
			is_chunked = value.find("chunked") != std::string::npos;
		} else if (key == "content-length") {
			content_length = std::stoll(value);
		}
	}

	// Read body
	if (is_chunked) {
		std::string chunk_size_line;
		while (reader.ReadLine(chunk_size_line)) {
			auto semi = chunk_size_line.find(';');
			if (semi != std::string::npos) chunk_size_line = chunk_size_line.substr(0, semi);
			if (chunk_size_line.empty()) continue;
			size_t chunk_size = std::stoul(chunk_size_line, nullptr, 16);
			if (chunk_size == 0) {
				reader.ReadLine(chunk_size_line); // consume trailing \r\n
				break;
			}
			if (!reader.ReadExact(resp.body, chunk_size)) break;
			reader.ReadLine(chunk_size_line); // consume \r\n after chunk data
		}
	} else if (content_length >= 0) {
		reader.ReadExact(resp.body, (size_t)content_length);
	} else {
		// Fallback: read until connection close
		std::string tmp;
		while (reader.ReadExact(tmp, sizeof(reader.buf))) {}
		resp.body += tmp;
	}

	return resp;
}

HttpResponse HttpSQLHttpClient::DoRequest(const std::string &method, const std::string &path,
                                           const std::string &body) {
	// Try up to 2 attempts: first on a pooled/existing conn, then on a fresh one
	std::string last_error;
	for (int attempt = 0; attempt < 2; attempt++) {
		int fd = (attempt == 0) ? AcquireConn() : NewConn();
		if (fd < 0) {
			HttpResponse r;
			r.error = "failed to connect to " + host_ + ":" + std::to_string(port_);
			return r;
		}
		auto resp = DoRequestOnFd(fd, method, path, body);
		if (resp.status_code > 0) {
			ReleaseConn(fd);
			return resp;
		}
		// Connection was stale or broken — discard and retry with a fresh one
		CloseConn(fd);
		last_error = resp.error;
	}
	HttpResponse r;
	r.error = "connection failed after retry: " + last_error;
	return r;
}

HttpResponse HttpSQLHttpClient::Get(const std::string &path) {
	return DoRequest("GET", path, "");
}

HttpResponse HttpSQLHttpClient::Post(const std::string &path, const std::string &body) {
	return DoRequest("POST", path, body);
}

// ─── HttpSQLBodyStream ────────────────────────────────────────────────────────

HttpSQLBodyStream::HttpSQLBodyStream(HttpSQLHttpClient *client, int fd,
                                     const char *buf_data, size_t buf_start, size_t buf_end,
                                     bool is_chunked, int64_t content_length,
                                     int timeout_sec, HttpSQLInterruptCheck interrupted)
    : client_(client), fd_(fd), timeout_sec_(timeout_sec), interrupted_(std::move(interrupted)),
      buf_start_(buf_start), buf_end_(buf_end),
      is_chunked_(is_chunked), content_remaining_(content_length) {
	memcpy(buf_, buf_data, buf_end);
	if (!is_chunked_ && content_length == 0) {
		finished_ = true;
	}
}

HttpSQLBodyStream::~HttpSQLBodyStream() {
	if (fd_ >= 0) {
		if (finished_ && error_.empty()) {
			client_->ReleaseConn(fd_);
		} else {
			client_->CloseConn(fd_);
		}
	}
}

bool HttpSQLBodyStream::FillBuf() {
	if (buf_eof_) {
		return false;
	}
	std::string recv_error;
	ssize_t n = RecvInterruptible(fd_, buf_, sizeof(buf_), timeout_sec_, &interrupted_, recv_error);
	if (n <= 0) {
		buf_eof_ = true;
		if (error_.empty()) {
			error_ = recv_error;
		}
		return false;
	}
	buf_start_ = 0;
	buf_end_ = (size_t)n;
	return true;
}

bool HttpSQLBodyStream::ReadByte(char &c) {
	if (buf_start_ >= buf_end_ && !FillBuf()) {
		return false;
	}
	c = buf_[buf_start_++];
	return true;
}

bool HttpSQLBodyStream::ReadLine(std::string &line) {
	line.clear();
	char c;
	while (ReadByte(c)) {
		if (c == '\r') {
			ReadByte(c); // consume \n
			return true;
		}
		line += c;
	}
	return false;
}

// Read next chunk-size line. Returns false if stream is finished or on error.
bool HttpSQLBodyStream::AdvanceChunk() {
	std::string line;
	while (true) {
		if (!ReadLine(line)) {
			if (error_.empty()) {
				error_ = "connection closed while reading chunk header";
			}
			return false;
		}
		// Strip chunk extensions (after ';')
		auto semi = line.find(';');
		if (semi != std::string::npos) {
			line.resize(semi);
		}
		// Trim trailing whitespace
		while (!line.empty() && (line.back() == ' ' || line.back() == '\t')) {
			line.pop_back();
		}
		if (!line.empty()) {
			break;
		}
	}
	chunk_remaining_ = (int64_t)std::stoul(line, nullptr, 16);
	if (chunk_remaining_ == 0) {
		// Last chunk: consume the trailer up to the blank line, so a pooled connection starts clean.
		while (true) {
			if (!ReadLine(line)) {
				if (error_.empty()) {
					error_ = "connection closed while reading chunked trailer";
				}
				return false;
			}
			if (line.empty()) {
				break;
			}
			auto colon = line.find(':');
			if (colon != std::string::npos) {
				std::string key = line.substr(0, colon);
				for (auto &c : key) {
					c = (char)tolower((unsigned char)c);
				}
				if (key == "x-httpsql-error") {
					auto start = line.find_first_not_of(" \t", colon + 1);
					server_error_ = start == std::string::npos ? "server error" : line.substr(start);
				}
			}
		}
		finished_ = true;
		if (!server_error_.empty()) {
			error_ = server_error_;
		}
		return false;
	}
	return true;
}

bool HttpSQLBodyStream::FinishBody() {
	if (!error_.empty()) {
		return false;
	}
	if (finished_) {
		return true;
	}
	if (is_chunked_ && chunk_remaining_ == 0 && !AdvanceChunk() && finished_) {
		return error_.empty(); // the trailer may report a server error
	}
	if (!is_chunked_ && content_remaining_ <= 0) {
		return true; // all Content-Length bytes read, or the body ends when the server closes
	}
	if (error_.empty()) {
		error_ = "unexpected data after the end of the Arrow stream";
	}
	return false;
}

bool HttpSQLBodyStream::ReadRaw(void *dst, size_t n) {
	auto *out = static_cast<uint8_t *>(dst);
	while (n > 0) {
		if (buf_start_ >= buf_end_ && !FillBuf()) {
			if (error_.empty()) {
				error_ = "connection closed unexpectedly";
			}
			return false;
		}
		size_t avail = std::min(n, buf_end_ - buf_start_);
		memcpy(out, buf_ + buf_start_, avail);
		out += avail;
		buf_start_ += avail;
		n -= avail;
	}
	return true;
}

bool HttpSQLBodyStream::ReadExact(void *dst, size_t n) {
	auto *out = static_cast<uint8_t *>(dst);
	while (n > 0) {
		if (finished_) {
			error_ = "read past end of stream";
			return false;
		}
		if (is_chunked_) {
			if (chunk_remaining_ == 0) {
				if (!AdvanceChunk()) {
					return false;
				}
			}
			size_t take = std::min(n, (size_t)chunk_remaining_);
			if (!ReadRaw(out, take)) {
				return false;
			}
			out += take;
			n -= take;
			chunk_remaining_ -= take;
			if (chunk_remaining_ == 0) {
				// Consume the trailing \r\n after this chunk's data
				char crlf[2];
				ReadRaw(crlf, 2);
			}
		} else {
			// Content-length or read-until-close mode
			if (content_remaining_ == 0) {
				finished_ = true;
				error_ = "read past content-length";
				return false;
			}
			size_t take = n;
			if (content_remaining_ > 0) {
				take = std::min(n, (size_t)content_remaining_);
			}
			if (!ReadRaw(out, take)) {
				// Connection closed — treat as end of stream for unknown-length case
				if (content_remaining_ < 0 && error_.empty()) {
					finished_ = true;
					return false;
				}
				return false;
			}
			out += take;
			n -= take;
			if (content_remaining_ > 0) {
				content_remaining_ -= take;
				if (content_remaining_ == 0) {
					finished_ = true;
				}
			}
		}
	}
	return true;
}

// ─── Streaming POST ───────────────────────────────────────────────────────────

// Sends the POST request and reads response headers. On 2xx: returns a
// streaming body reader. On non-2xx: reads the error body into resp.error.
HttpStreamingResponse HttpSQLHttpClient::DoStreamingPostOnFd(int fd, const std::string &path,
                                                              const std::string &body,
                                                              const HttpSQLInterruptCheck &interrupted) {
	HttpStreamingResponse resp;

	// Build and send request (identical to DoRequestOnFd)
	std::string req;
	req.reserve(256 + body.size());
	req += "POST "; req += path; req += " HTTP/1.1\r\n";
	req += "Host: "; req += host_; req += ':'; req += std::to_string(port_); req += "\r\n";
	req += "Connection: keep-alive\r\n";
	if (!body.empty()) {
		req += "Content-Type: application/json\r\n";
		req += "Content-Length: "; req += std::to_string(body.size()); req += "\r\n";
	}
	req += "\r\n";
	req += body;

	size_t sent = 0;
	while (sent < req.size()) {
		ssize_t n = send(fd, req.c_str() + sent, req.size() - sent, MSG_NOSIGNAL);
		if (n <= 0) {
			resp.error = "send() failed";
			return resp;
		}
		sent += n;
	}

	// Read response status + headers via ConnReader. The server sends headers together with its
	// first row, so this is where a slow query waits longest.
	ConnReader reader;
	reader.fd = fd;
	reader.timeout_sec = timeout_sec_;
	reader.interrupted = &interrupted;

	std::string status_line;
	if (!reader.ReadLine(status_line)) {
		resp.error = "recv() failed on status line";
		if (!reader.error.empty()) {
			resp.error += ": " + reader.error;
		}
		resp.interrupted = reader.error == kInterruptedError;
		return resp;
	}

	auto sp1 = status_line.find(' ');
	if (sp1 != std::string::npos) {
		resp.status_code = std::stoi(status_line.substr(sp1 + 1));
	}

	bool is_chunked = false;
	int64_t content_length = -1;

	std::string header_line;
	while (reader.ReadLine(header_line) && !header_line.empty()) {
		auto colon = header_line.find(':');
		if (colon == std::string::npos) {
			continue;
		}
		std::string key = header_line.substr(0, colon);
		std::string value = header_line.substr(colon + 1);
		while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) {
			value.erase(0, 1);
		}
		for (auto &c : key) {
			c = (char)tolower((unsigned char)c);
		}
		if (key == "transfer-encoding") {
			for (auto &c : value) {
				c = (char)tolower((unsigned char)c);
			}
			is_chunked = value.find("chunked") != std::string::npos;
		} else if (key == "content-length") {
			content_length = std::stoll(value);
		}
	}

	if (resp.status_code >= 200 && resp.status_code < 300) {
		// Hand off the socket + buffered bytes to the streaming body reader.
		resp.body.reset(new HttpSQLBodyStream(this, fd,
		                                      reader.buf, reader.start, reader.end,
		                                      is_chunked, content_length,
		                                      timeout_sec_, interrupted));
	} else {
		// Non-2xx: read full error body for diagnostics, then close the fd.
		HttpResponse tmp;
		if (is_chunked) {
			std::string chunk_size_line;
			while (reader.ReadLine(chunk_size_line)) {
				auto semi = chunk_size_line.find(';');
				if (semi != std::string::npos) {
					chunk_size_line = chunk_size_line.substr(0, semi);
				}
				if (chunk_size_line.empty()) {
					continue;
				}
				size_t chunk_size = std::stoul(chunk_size_line, nullptr, 16);
				if (chunk_size == 0) {
					break;
				}
				if (!reader.ReadExact(tmp.body, chunk_size)) {
					break;
				}
				reader.ReadLine(chunk_size_line); // consume trailing \r\n
			}
		} else if (content_length >= 0) {
			reader.ReadExact(tmp.body, (size_t)content_length);
		}
		resp.error = tmp.body.empty() ? ("HTTP " + std::to_string(resp.status_code)) : tmp.body;
		CloseConn(fd);
	}
	return resp;
}

HttpStreamingResponse HttpSQLHttpClient::PostStreaming(const std::string &path,
                                                       const std::string &body,
                                                       const HttpSQLInterruptCheck &interrupted) {
	std::string last_error;
	for (int attempt = 0; attempt < 2; attempt++) {
		int fd = (attempt == 0) ? AcquireConn() : NewConn();
		if (fd < 0) {
			HttpStreamingResponse r;
			r.error = "failed to connect to " + host_ + ":" + std::to_string(port_);
			return r;
		}
		auto resp = DoStreamingPostOnFd(fd, path, body, interrupted);
		if (resp.status_code > 0) {
			// fd ownership transferred to HttpSQLBodyStream (or already closed on error)
			return resp;
		}
		if (resp.interrupted) {
			// Closing the socket is what tells the server to stop the query; do not retry.
			CloseConn(fd);
			return resp;
		}
		// status_code == 0 means send/recv failed — connection was stale
		CloseConn(fd);
		last_error = resp.error;
	}
	HttpStreamingResponse r;
	r.error = "connection failed after retry: " + last_error;
	return r;
}

} // namespace duckdb
