"""End-to-end tests for the httpsql extension against an in-process mock server.

The mock speaks just enough HTTP/1.1 for the extension's client, so each test can hand back
exactly the bytes it wants: truncated Arrow streams, wrong schemas, broken JSON.

Run: python test/python/test_httpsql.py   (DUCKDB_BIN defaults to build/release/duckdb)
Needs pyarrow.
"""

import io
import itertools
import json
import re
import os
import socket
import socketserver
import subprocess
import threading
import time
import unittest
from decimal import Decimal

import pyarrow as pa

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DUCKDB_BIN = os.environ.get("DUCKDB_BIN", os.path.join(ROOT, "build", "release", "duckdb"))
EXTENSION = os.environ.get("HTTPSQL_EXTENSION",
                           os.path.join(ROOT, "build", "release", "extension", "httpsql", "httpsql.duckdb_extension"))


def attach_sql(port, attach_opts=""):
    opts = ", " + attach_opts if attach_opts else ""
    return f"LOAD '{EXTENSION}';\nATTACH 'http://127.0.0.1:{port}' AS p (TYPE httpsql{opts});\n"


# ── HTTP responses ───────────────────────────────────────────────────────────


def json_response(obj, status=200):
    body = obj.encode() if isinstance(obj, str) else json.dumps(obj).encode()
    head = f"HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n"
    return head.encode() + body


def chunked_response(payload, terminate=True, chunk=1024, trailer=b""):
    out = io.BytesIO()
    out.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/vnd.apache.arrow.stream\r\n"
              b"Transfer-Encoding: chunked\r\n\r\n")
    for i in range(0, len(payload), chunk):
        part = payload[i:i + chunk]
        out.write(f"{len(part):x}\r\n".encode() + part + b"\r\n")
    if terminate:
        out.write(b"0\r\n" + trailer + b"\r\n")
    return out.getvalue()



def ipc_bytes(table, eos=True):
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        for batch in table.to_batches(max_chunksize=2):
            writer.write_batch(batch)
    data = sink.getvalue()
    end = b"\xff\xff\xff\xff\x00\x00\x00\x00"
    assert data.endswith(end)
    return data if eos else data[:-len(end)]


class Reply:
    """What the server writes for one request; close=True drops the connection afterwards."""

    def __init__(self, data, close=False):
        self.data, self.close = data, close


def col(name, duckdb_type, nullable=True):
    return {"name": name, "duckdb_type": duckdb_type, "nullable": nullable}


# ── Mock server ──────────────────────────────────────────────────────────────


class MockServer:
    """routes: {"GET /api/schemas": fn(body) -> bytes | Reply}. Paths match exactly."""

    def __init__(self, routes):
        self.routes = routes
        self.requests = []
        conn_ids = itertools.count()
        server = self

        class Handler(socketserver.StreamRequestHandler):
            def handle(self):
                conn = next(conn_ids)
                while True:
                    line = self.rfile.readline()
                    if not line:
                        return
                    method, path, _ = line.decode().split(" ", 2)
                    length = 0
                    while True:
                        h = self.rfile.readline().decode()
                        if h in ("\r\n", "\n", ""):
                            break
                        k, v = h.split(":", 1)
                        if k.strip().lower() == "content-length":
                            length = int(v)
                    body = self.rfile.read(length) if length else b""
                    key = f"{method} {path}"
                    server.requests.append((key, body, conn))
                    fn = server.routes.get(key)
                    reply = fn(body) if fn else json_response({"error": "no route " + key}, 404)
                    if not isinstance(reply, Reply):
                        reply = Reply(reply)
                    self.wfile.write(reply.data)
                    self.wfile.flush()
                    if reply.close:
                        self.connection.shutdown(socket.SHUT_RDWR)
                        return

        class Server(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True

        self.server = Server(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def queries(self):
        return [json.loads(b) for k, b, _ in self.requests if k == "POST /api/query"]

    def count(self, key):
        return sum(1 for k, _, _ in self.requests if k == key)

    def connections(self):
        return len({c for _, _, c in self.requests})

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def simple_routes(schemas, tables, query=None):
    """schemas: list of names; tables: {schema: [table json]}; query: fn(request) -> bytes | Reply."""
    routes = {"GET /api/schemas": lambda _: json_response(schemas)}
    for s, t in tables.items():
        routes[f"GET /api/schemas/{s}/tables"] = (lambda t: lambda _: json_response(t))(t)
    if query:
        routes["POST /api/query"] = lambda body: query(json.loads(body))
    return routes


def run_sql(port, sql, attach_opts=""):
    """Runs sql in a fresh duckdb process with the mock attached as p. Returns (ok, output)."""
    script = attach_sql(port, attach_opts) + sql
    proc = subprocess.run([DUCKDB_BIN, "-unsigned", "-csv", "-noheader", "-c", script],
                          capture_output=True, text=True, timeout=60)
    out = re.sub(r"\x1b\[[0-9;]*m", "", proc.stdout + proc.stderr).strip()
    ok = proc.returncode == 0 and "Error" not in out
    return ok, out


ORDERS = {"name": "orders", "columns": [col("id", "BIGINT", False), col("amount", "DECIMAL(10,2)")],
          "row_estimate": 3}


def projected(table):
    """Query handler returning exactly the requested columns, as the real server does."""
    return lambda req: table.select(req["columns"]) if req["columns"] else table


def orders_table(**over):
    cols = {"id": pa.array([1, 2, 3], pa.int64()),
            "amount": pa.array([Decimal("1.25"), Decimal("2.50"), None], pa.decimal128(10, 2))}
    cols.update(over)
    return pa.table(cols)


class HttpSQLTestCase(unittest.TestCase):
    def serve(self, routes):
        server = MockServer(routes)
        self.addCleanup(server.close)
        return server


# ── Tests ────────────────────────────────────────────────────────────────────


class ScanTest(HttpSQLTestCase):
    def test_scan(self):
        srv = self.serve(simple_routes(["s"], {"s": [ORDERS]},
                                       lambda req: chunked_response(ipc_bytes(orders_table()))))
        ok, out = run_sql(srv.port, "SELECT id, amount FROM p.s.orders ORDER BY id;")
        self.assertTrue(ok, out)
        self.assertEqual(out.splitlines(), ["1,1.25", "2,2.50", "3,NULL"])


class StreamEndTest(HttpSQLTestCase):
    """A response is complete only when both the Arrow EOS marker and the HTTP body end arrive.
    The mock returns exactly the requested columns, so only the stream ending can fail these."""

    def query_routes(self, make_reply):
        rows = projected(orders_table())
        return simple_routes(["s"], {"s": [ORDERS]}, lambda req: make_reply(rows(req)))

    def test_complete_stream_succeeds(self):
        srv = self.serve(self.query_routes(lambda t: chunked_response(ipc_bytes(t))))
        ok, out = run_sql(srv.port, "SELECT id FROM p.s.orders ORDER BY id;")
        self.assertTrue(ok, out)
        self.assertEqual(out, "1\n2\n3")

    def test_http_end_without_arrow_eos_fails(self):
        srv = self.serve(self.query_routes(lambda t: chunked_response(ipc_bytes(t, eos=False))))
        ok, out = run_sql(srv.port, "SELECT id FROM p.s.orders;")
        self.assertFalse(ok, out)
        self.assertIn("end-of-stream marker", out)

    def test_arrow_eos_without_http_end_fails(self):
        srv = self.serve(self.query_routes(
            lambda t: Reply(chunked_response(ipc_bytes(t), terminate=False), close=True)))
        ok, out = run_sql(srv.port, "SELECT id FROM p.s.orders;")
        self.assertFalse(ok, out)
        self.assertIn("chunk", out)

    def test_truncated_inside_batch_body_fails(self):
        # The last record batch's body is the stream's last bytes before EOS; drop its final 4.
        srv = self.serve(self.query_routes(
            lambda t: Reply(chunked_response(ipc_bytes(t, eos=False)[:-4], terminate=False), close=True)))
        ok, out = run_sql(srv.port, "SELECT id FROM p.s.orders;")
        self.assertFalse(ok, out)
        self.assertIn("truncated Arrow IPC body", out)

    def test_zero_bytes_are_not_an_eos_marker(self):
        srv = self.serve(self.query_routes(
            lambda t: chunked_response(ipc_bytes(t, eos=False) + b"\x00" * 8)))
        ok, out = run_sql(srv.port, "SELECT id FROM p.s.orders;")
        self.assertFalse(ok, out)
        self.assertIn("corrupt Arrow IPC message prefix", out)

    def test_error_in_trailer_fails_even_after_arrow_eos(self):
        srv = self.serve(self.query_routes(
            lambda t: chunked_response(ipc_bytes(t), trailer=b"X-Httpsql-Error: shard 3 failed\r\n")))
        ok, out = run_sql(srv.port, "SELECT id FROM p.s.orders;")
        self.assertFalse(ok, out)
        self.assertIn("shard 3 failed", out)

    def test_connection_reused_after_trailer(self):
        srv = self.serve(self.query_routes(
            lambda t: chunked_response(ipc_bytes(t), trailer=b"X-Checksum: abc\r\n")))
        q = "SELECT string_agg(id::VARCHAR, '-' ORDER BY id) FROM p.s.orders;\n"
        ok, out = run_sql(srv.port, q * 3)
        self.assertTrue(ok, out)
        self.assertEqual(out, "1-2-3\n1-2-3\n1-2-3")
        self.assertEqual(srv.connections(), 1)



class StreamSchemaTest(HttpSQLTestCase):
    """The stream must carry the columns and types the catalog promised, otherwise values are misread."""

    def test_decimal_scale_mismatch_fails(self):
        table = orders_table(amount=pa.array([Decimal("1.234"), None, None], pa.decimal128(10, 3)))
        srv = self.serve(simple_routes(["s"], {"s": [ORDERS]},
                                       lambda req: chunked_response(ipc_bytes(table.select(["amount"])))))
        ok, out = run_sql(srv.port, "SELECT amount FROM p.s.orders;")
        self.assertFalse(ok, out)

    def test_column_order_mismatch_fails(self):
        two = {"name": "t", "columns": [col("a", "BIGINT"), col("b", "BIGINT")]}
        table = pa.table({"b": pa.array([42], pa.int64()), "a": pa.array([7], pa.int64())})
        srv = self.serve(simple_routes(["s"], {"s": [two]}, lambda req: chunked_response(ipc_bytes(table))))
        ok, out = run_sql(srv.port, "SELECT a, b FROM p.s.t;")
        self.assertFalse(ok, out)

    def test_extra_column_fails(self):
        srv = self.serve(simple_routes(["s"], {"s": [ORDERS]},
                                       lambda req: chunked_response(ipc_bytes(orders_table()))))
        ok, out = run_sql(srv.port, "SELECT id FROM p.s.orders;")
        self.assertFalse(ok, out)

    def test_client_arrow_settings_do_not_change_decoding(self):
        t = {"name": "t", "columns": [col("v", "VARCHAR")]}
        table = pa.table({"v": pa.array(["hello"], pa.string())})
        srv = self.serve(simple_routes(["s"], {"s": [t]}, lambda req: chunked_response(ipc_bytes(table))))
        for setting in ["SET produce_arrow_string_view = true; SET arrow_output_version = '1.4';",
                        "SET arrow_large_buffer_size = true;"]:
            ok, out = run_sql(srv.port, setting + " SELECT length(v) FROM p.s.t;")
            self.assertTrue(ok, out)
            self.assertEqual(out.splitlines()[-1], "5")  # the deprecated setting prints a warning first

    def test_timestamp_with_utc_zone_is_accepted(self):
        t = {"name": "t", "columns": [col("ts", "TIMESTAMP")]}
        table = pa.table({"ts": pa.array([1_000_000], pa.timestamp("us", tz="UTC"))})
        srv = self.serve(simple_routes(["s"], {"s": [t]}, lambda req: chunked_response(ipc_bytes(table))))
        ok, out = run_sql(srv.port, "SELECT ts FROM p.s.t;")
        self.assertTrue(ok, out)
        self.assertEqual(out, "1970-01-01 00:00:01")


class CatalogResponseTest(HttpSQLTestCase):
    """Broken catalog responses must fail loudly or keep the last good snapshot, never read as empty."""

    def test_corrupt_schema_list_fails(self):
        srv = self.serve({"GET /api/schemas": lambda _: json_response('["s", ')})
        ok, out = run_sql(srv.port, "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'p';")
        self.assertFalse(ok, out)

    def test_corrupt_table_list_fails(self):
        srv = self.serve({"GET /api/schemas": lambda _: json_response(["s"]),
                          "GET /api/schemas/s/tables": lambda _: json_response('[{"name": "orders", ')})
        ok, out = run_sql(srv.port, "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'p';")
        self.assertFalse(ok, out)

    def test_refresh_failure_keeps_last_snapshot(self):
        state = {"broken": False}

        def schemas(_):
            return json_response('["s"') if state["broken"] else json_response(["s"])

        def tables(_):
            return json_response("oops", 500) if state["broken"] else json_response([ORDERS])

        srv = self.serve({"GET /api/schemas": schemas, "GET /api/schemas/s/tables": tables,
                          "POST /api/query": lambda b: chunked_response(ipc_bytes(orders_table().select(["id"])))})
        # Not an aggregate the extension pushes down: the mock ignores the request and returns raw ids.
        QUERY = "SELECT string_agg(id::VARCHAR, '-' ORDER BY id) FROM p.s.orders;\n"
        # One long-lived process: load the catalog, break the server, wait past the TTL, query again.
        proc = subprocess.Popen([DUCKDB_BIN, "-unsigned", "-csv", "-noheader"], stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        proc.stdin.write(attach_sql(srv.port, "SCHEMA_TTL 1") + QUERY)
        proc.stdin.flush()
        self.assertEqual(proc.stdout.readline().strip(), "1-2-3")
        state["broken"] = True
        time.sleep(1.5)
        proc.stdin.write(QUERY)
        proc.stdin.close()
        rest = proc.stdout.read().strip()
        proc.stdout.close()
        proc.wait(timeout=30)
        self.assertEqual(rest, "1-2-3")
        # The refresh really happened (and failed) before the snapshot was reused.
        self.assertGreaterEqual(srv.count("GET /api/schemas"), 2)
        self.assertGreaterEqual(srv.count("GET /api/schemas/s/tables"), 2)

    def test_bad_entry_in_refresh_keeps_last_snapshot(self):
        state = {"broken": False}
        good = {"name": "t", "columns": [col("id", "BIGINT")]}
        bad = {"name": "u", "columns": [col("x", "DECIMAL(x,2)")]}

        def tables(_):
            if state["broken"]:
                state["bad_served"] = state.get("bad_served", 0) + 1
                return json_response([good, bad])
            return json_response([good])

        srv = self.serve({"GET /api/schemas": lambda _: json_response(["s"]), "GET /api/schemas/s/tables": tables,
                          "POST /api/query": lambda b: chunked_response(
                              ipc_bytes(pa.table({"id": pa.array([1, 2, 3], pa.int64())})))})
        query = "SELECT string_agg(id::VARCHAR, '-' ORDER BY id) FROM p.s.t;\n"
        proc = subprocess.Popen([DUCKDB_BIN, "-unsigned", "-csv", "-noheader"], stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        proc.stdin.write(attach_sql(srv.port, "SCHEMA_TTL 1") + query)
        proc.stdin.flush()
        self.assertEqual(proc.stdout.readline().strip(), "1-2-3")
        state["broken"] = True
        time.sleep(1.5)
        proc.stdin.write(query)
        proc.stdin.close()
        rest = proc.stdout.read().strip()
        proc.stdout.close()
        proc.wait(timeout=30)
        self.assertEqual(rest, "1-2-3")
        self.assertEqual(proc.returncode, 0)
        self.assertGreaterEqual(state.get("bad_served", 0), 1)


class DefaultSchemaTest(HttpSQLTestCase):
    """main must not resolve to an arbitrary remote schema."""

    def routes(self, schemas):
        tables = {s: [{"name": "config", "columns": [col("id", "BIGINT")]}] for s in schemas}
        ids = {s: i + 1 for i, s in enumerate(schemas)}
        return simple_routes(schemas, tables, lambda req: chunked_response(
            ipc_bytes(pa.table({"id": pa.array([ids[req["schema"]]], pa.int64())}))))

    def test_remote_main_schema_is_used(self):
        srv = self.serve(self.routes(["other", "main", "zzz"]))
        for _ in range(3):
            ok, out = run_sql(srv.port, "SELECT id FROM p.main.config;")
            self.assertTrue(ok, out)
            self.assertEqual(out, "2")

    def test_single_schema_is_default(self):
        srv = self.serve(self.routes(["only"]))
        ok, out = run_sql(srv.port, "SELECT id FROM p.config;")
        self.assertTrue(ok, out)
        self.assertEqual(out, "1")

    def test_ambiguous_default_schema_fails(self):
        srv = self.serve(self.routes(["a", "b", "c"]))
        ok, out = run_sql(srv.port, "SELECT id FROM p.config;")
        self.assertFalse(ok, out)


class EqFiltersTest(HttpSQLTestCase):
    """eq_filters carries the values a column must equal, so the server can skip shards."""

    TABLE = pa.table({"user_id": pa.array([], pa.int64()), "tid": pa.array([], pa.string()),
                      "n": pa.array([], pa.int32())})

    def eq_filters(self, sql):
        def query(req):
            if req.get("aggregate"):
                return chunked_response(ipc_bytes(pa.table({"c": pa.array([0], pa.int64())})))
            return chunked_response(ipc_bytes(self.TABLE.select(req["columns"])))

        tables = {"s": [{"name": "t", "columns": [col("user_id", "BIGINT"), col("tid", "VARCHAR"),
                                                    col("n", "INTEGER")]}]}
        srv = self.serve(simple_routes(["s"], tables, query))
        ok, out = run_sql(srv.port, sql)
        self.assertTrue(ok, out)
        return [q.get("eq_filters") for q in srv.queries()]

    def test_equality_and_in(self):
        got = self.eq_filters("SELECT * FROM p.s.t WHERE user_id = 5 AND tid IN ('a', 'b') AND n > 1;")
        self.assertEqual(got, [{"user_id": ["5"], "tid": ["a", "b"]}])

    def test_or_across_columns_and_casts_are_not_sent(self):
        self.assertEqual(self.eq_filters("SELECT * FROM p.s.t WHERE user_id = 5 OR n = 1;"), [None])
        self.assertEqual(self.eq_filters("SELECT * FROM p.s.t WHERE user_id::VARCHAR = '5';"), [None])

    def test_aggregate_pushdown(self):
        self.assertEqual(self.eq_filters("SELECT count(*) FROM p.s.t WHERE tid = 'a';"), [{"tid": ["a"]}])


class AggregateTest(HttpSQLTestCase):
    T = {"name": "t", "columns": [col("k", "TINYINT"), col("n", "INTEGER")]}

    def run_agg(self, sql, result):
        srv = self.serve(simple_routes(["s"], {"s": [self.T]}, lambda req: chunked_response(ipc_bytes(result))))
        ok, out = run_sql(srv.port, sql)
        self.assertIn("aggregate", srv.queries()[0])
        return ok, out

    def test_count_without_partial_counts_is_zero(self):
        # What the server sends when the shard keys conflict: no shard was asked, so there is no row.
        empty = pa.table({"c": pa.array([], pa.int64()), "s": pa.array([], pa.int64())})
        self.assertEqual(self.run_agg("SELECT count(*), sum(n) FROM p.s.t;", empty), (True, "0,NULL"))

    def test_server_that_ignores_aggregate_fails(self):
        ok, out = self.run_agg("SELECT max(k) FROM p.s.t;", pa.table({"__row": pa.array([1, 1], pa.int8())}))
        self.assertFalse(ok, out)
        self.assertIn("does not support", out)


class WhereTest(HttpSQLTestCase):
    """The WHERE the extension sends. The mock returns no rows; only the request matters."""

    T = {"name": "t", "columns": [col("k", "INTEGER"), col("n", "INTEGER"), col("f", "DOUBLE"),
                                  col("a`b", "BIGINT")]}
    TABLE = pa.table({"k": pa.array([], pa.int32()), "n": pa.array([], pa.int32()), "f": pa.array([], pa.float64()),
                      "a`b": pa.array([], pa.int64())})

    def wheres(self, sql):
        srv = self.serve(simple_routes(["s"], {"s": [self.T]},
                                       lambda req: chunked_response(ipc_bytes(self.TABLE.select(req["columns"])))))
        ok, out = run_sql(srv.port, sql)
        self.assertTrue(ok, out)
        return [q.get("where") for q in srv.queries()]

    def test_comparison_operands_are_parenthesized(self):
        self.assertEqual(self.wheres("SELECT k FROM p.s.t WHERE (k = 1) = (n = 2);"), ["(`k` = ?) = (`n` = ?)"])

    def test_operand_is_not_widened(self):
        # f is a DOUBLE and does not translate: dropping it is fine in a plain AND, not below IS NULL.
        self.assertEqual(self.wheres("SELECT k FROM p.s.t WHERE (k = 2 AND f = 0.5) IS NULL;"), [None])
        self.assertEqual(self.wheres("SELECT k FROM p.s.t WHERE (k = 2 AND f = 0.5) OR n = 3;"),
                         ["(`n` = ? OR (`k` = ?))"])
        in_list = "SET httpsql_max_in_list_size = 3; SELECT k FROM p.s.t WHERE (k IN (1, 3, 5, 7, 9)) = FALSE OR n = 3;"
        self.assertEqual(self.wheres(in_list), [None])

    def test_filter_without_the_extension_optimizer(self):
        # Nobody moved the DOUBLE filter into DuckDB: an error, not unfiltered rows.
        srv = self.serve(simple_routes(["s"], {"s": [self.T]},
                                       lambda req: chunked_response(ipc_bytes(self.TABLE.select(req["columns"])))))
        ok, out = run_sql(srv.port, "SET disabled_optimizers = 'extension'; SELECT k FROM p.s.t WHERE k > 1 AND f > 1;")
        self.assertFalse(ok, out)
        self.assertIn("extension's optimizer", out)
        self.assertEqual(self.wheres("SET disabled_optimizers = 'extension'; SELECT k FROM p.s.t WHERE k > 1;"),
                         ["`k` > ?"])

    def test_backtick_in_column_name(self):
        self.assertEqual(self.wheres('SELECT k FROM p.s.t WHERE "a`b" = 1;'), ["`a``b` = ?"])


if __name__ == "__main__":
    unittest.main()
