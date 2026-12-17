import importlib.util
import csv
import datetime
import decimal
import base64
import io
import itertools
import json
import os
import re
import shlex
import struct
import subprocess
import time
import errno
import sys
import tempfile
import types
import unittest
from pathlib import Path
from contextlib import nullcontext
from unittest import mock

import build_usage_pdf as USAGE_PDF


FakePymssqlError = type("FakePymssqlError", (Exception,), {})
FakePyodbcError = type("FakePyodbcError", (Exception,), {})
FakePymysqlError = type("FakePymysqlError", (Exception,), {})


def load_mssql_module(module_name="mssql_under_test", **pymssql_attrs):
    fake_pymssql = types.SimpleNamespace(
        Error=FakePymssqlError,
        __version__="test",
        connect=lambda **kwargs: None,
        **pymssql_attrs,
    )
    # Distinct driver errors keep RuntimeError, OSError, etc. from being
    # accidentally swallowed as database errors by tests.
    fake_pyodbc = types.SimpleNamespace(
        Error=FakePyodbcError,
        version="test-pyodbc",
        connect=lambda *args, **kwargs: None,
    )
    fake_pymysql = types.SimpleNamespace(
        Error=FakePymysqlError,
        __version__="test-pymysql",
        cursors=types.SimpleNamespace(SSCursor=type("FakeSSCursor", (), {})),
        connect=lambda **kwargs: None,
    )

    old_module = sys.modules.get(module_name)
    old_pymssql = sys.modules.get("pymssql")
    old_pyodbc = sys.modules.get("pyodbc")
    old_pymysql = sys.modules.get("pymysql")
    try:
        sys.modules["pymssql"] = fake_pymssql
        sys.modules["pyodbc"] = fake_pyodbc
        sys.modules["pymysql"] = fake_pymysql
        spec = importlib.util.spec_from_file_location(
            module_name, Path(__file__).with_name("mssql.py")
        )
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        spec.loader.exec_module(module)
        return module
    finally:
        if old_pymssql is not None:
            sys.modules["pymssql"] = old_pymssql
        else:
            sys.modules.pop("pymssql", None)

        if old_pyodbc is not None:
            sys.modules["pyodbc"] = old_pyodbc
        else:
            sys.modules.pop("pyodbc", None)

        if old_pymysql is not None:
            sys.modules["pymysql"] = old_pymysql
        else:
            sys.modules.pop("pymysql", None)

        if old_module is not None:
            sys.modules[module_name] = old_module
        else:
            sys.modules.pop(module_name, None)


MSSQL = load_mssql_module()


def fake_piped_stdin(data):
    """Build a stdin stand-in matching real sys.stdin's shape: a text stream
    backed by a .buffer of raw bytes, so code reading via sys.stdin.buffer
    (as main() does for piped SQL) works the same as it would on a real
    pipe. `data` may be str (encoded as UTF-8) or bytes."""
    if isinstance(data, str):
        data = data.encode("utf-8")
    return io.TextIOWrapper(io.BytesIO(data), encoding="utf-8")


def quote_dot_arg(value):
    """Quote a path or value passed through a dot-command string."""
    return shlex.quote(str(value))


def export_files(directory):
    return [path for path in Path(directory).iterdir()
            if not path.name.endswith(".mssql-export.lock")]


def split_stacked_insert(sql, params):
    """Decode one stacked-INSERT import request into (row_sql, [row_params]).

    SQL Server imports send many single-row INSERTs per request inside
    BEGIN TRY ... END TRY; fakes record/execute them as the logical rows.
    Returns None for any other statement."""
    if not sql.startswith("BEGIN TRY\n"):
        return None
    statements = [line for line in sql.splitlines() if line.startswith("INSERT")]
    row_sql = statements[0].rstrip(";")
    if isinstance(params, dict):
        values = [params[f"p{i}"] for i in range(len(params))]
    else:
        values = list(params)
    width = len(values) // len(statements)
    rows = [tuple(values[i * width:(i + 1) * width]) for i in range(len(statements))]
    if isinstance(params, dict):
        rows = [{f"p{j}": v for j, v in enumerate(row)} for row in rows]
    return row_sql, rows


class FakeCursor:
    def __init__(self, states=None):
        self.states = states or []
        self.index = 0
        self.executed = []
        self.close_count = 0

    def execute(self, sql, params=()):
        self.executed.append((sql, params))

    def executemany(self, sql, params_seq):
        params_seq = list(params_seq)
        decoded = [split_stacked_insert(sql, params) for params in params_seq]
        if decoded and decoded[0]:
            self.executed.append((decoded[0][0], [row for _, rows in decoded for row in rows]))
        else:
            self.executed.append((sql, params_seq))

    @property
    def description(self):
        return self.states[self.index].get("description")

    def fetchall(self):
        return self.states[self.index].get("rows", [])

    def fetchmany(self, size):
        return []

    @property
    def rowcount(self):
        return self.states[self.index].get("rowcount", -1)

    def nextset(self):
        self.index += 1
        return self.index < len(self.states)

    def close(self):
        self.close_count += 1


class FakeConn:
    def __init__(self, cursor=None):
        self._cursor = cursor or FakeCursor()
        self.commit_count = 0
        self.rollback_count = 0
        self.closed = False
        self.autocommit_calls = []
        self.output_converters = {}

    def autocommit(self, value):
        self.autocommit_calls.append(value)

    def add_output_converter(self, sql_type, converter):
        self.output_converters[sql_type] = converter

    def cursor(self, cursor_class=None):
        return self._cursor

    def commit(self):
        self.commit_count += 1

    def rollback(self):
        self.rollback_count += 1

    def close(self):
        self.closed = True


class FreshCursorConn(FakeConn):
    def __init__(self, states_factory):
        super().__init__(cursor=None)
        self._states_factory = states_factory

    def cursor(self, cursor_class=None):
        return FakeCursor(self._states_factory())


FAKE_DRIVER = {"name": "pymssql", "version": "test", "paramstyle": "format"}


class TransactionCursor:
    """Small server model: rows become durable only at the outer COMMIT."""

    def __init__(self, conn):
        self.conn = conn
        self.description = None
        self.rowcount = -1
        self.rows = []

    def execute(self, sql, params=()):
        decoded = split_stacked_insert(sql, params)
        if decoded:  # run each row; the first failure stops the rest (THROW)
            row_sql, rows = decoded
            for row in rows:
                self.execute(row_sql, row)
            return
        self.conn.executed.append((sql, params))
        if "%(p0)s" in sql and not isinstance(params, dict):
            raise self.conn.error_type("format requires a mapping")  # as pymssql does
        if isinstance(params, dict):  # mssql.py sends pymssql named %(pN)s params
            params = tuple(params[f"p{i}"] for i in range(len(params)))
        self.description = None
        self.rows = []
        for statement in re.split(r";|\n(?=BEGIN\s)", sql, flags=re.IGNORECASE):
            upper = statement.strip().upper()
            if upper.startswith("IF 1 = 0") or upper.startswith("IF 1=0"):
                continue
            if upper.startswith(("IF @@TRANCOUNT > 0", "IF EXISTS (SELECT 1)")):
                if upper.startswith("IF @@TRANCOUNT") and not self.conn.depth:
                    continue
                upper = re.search(r"\b(COMMIT|ROLLBACK)\b.*", upper)[0]
            if upper.startswith("BEGIN"):
                self.conn.begin()
            elif upper.startswith("COMMIT"):
                self.conn.end()
            elif upper.startswith("SAVE TRAN"):
                self.conn.savepoint_rows[upper.split()[-1]] = list(self.conn.pending)
            elif upper.startswith("ROLLBACK"):
                name = upper.split()[-1]
                if name in self.conn.savepoint_rows:
                    self.conn.pending = list(self.conn.savepoint_rows[name])
                else:
                    self.conn.discard()
            elif upper.startswith("FAIL"):
                raise self.conn.error_type("bad statement")
            elif upper.startswith("INSERT"):
                value = params[0] if params else statement.split("(")[-1].rstrip(") ")
                if value == "bad":
                    raise self.conn.error_type("bad row")
                target = self.conn.pending if self.conn.depth else self.conn.durable
                target.append(int(value))
                self.rowcount = 1
            elif upper.startswith("TRUNCATE"):
                target = self.conn.pending if self.conn.depth else self.conn.durable
                target.clear()
            elif "INFORMATION_SCHEMA.COLUMNS" in upper:
                self.description = [("COLUMN_NAME",), ("DATA_TYPE",), ("IS_NULLABLE",)]
                self.rows = [("id", "int", "NO")]
            elif "FOREIGN_KEYS" in upper:
                self.description = [("count",)]
                self.rows = [(0,)]
            elif upper.startswith("SELECT XACT_STATE"):
                self.description = [("state",), ("depth",)]
                self.rows = [(int(self.conn.depth > 0), self.conn.depth)]
            elif upper.startswith("SELECT"):
                self.description = [("id",)]
                self.rows = [(v,) for v in self.conn.pending or self.conn.durable]

    def executemany(self, sql, params_seq):
        for params in params_seq:
            self.execute(sql, params)

    def fetchall(self):
        return self.rows

    def fetchmany(self, size):
        rows, self.rows = self.rows[:size], self.rows[size:]
        return rows

    def nextset(self):
        return None

    def close(self):
        pass


class PymssqlTransactionConn(FakeConn):
    """Model pymssql's eager BEGIN and the BEGIN after commit/rollback."""

    error_type = FakePymssqlError

    def __init__(self, autocommit=True):
        super().__init__()
        self.depth = 0
        self.pending = []
        self.durable = []
        self.executed = []
        self.savepoint_rows = {}
        self.autocommit_state = autocommit
        if not autocommit:
            self.begin()

    def cursor(self):
        return TransactionCursor(self)

    def begin(self):
        if self.depth == 0:
            self.pending = list(self.durable)
            self.savepoint_rows.clear()
        self.depth += 1

    def end(self):
        if self.depth == 0:
            raise self.error_type("COMMIT without BEGIN")
        self.depth -= 1
        if self.depth == 0:
            self.durable = list(self.pending)
            self.pending = []
            self.savepoint_rows.clear()

    def discard(self):
        self.depth = 0
        self.pending = []
        self.savepoint_rows.clear()

    def autocommit(self, enabled):
        self.autocommit_calls.append(enabled)
        if enabled == self.autocommit_state:
            return
        if enabled:
            self.discard()
        else:
            self.begin()
        self.autocommit_state = enabled

    def commit(self):
        self.commit_count += 1
        if not self.autocommit_state:
            self.end()
            self.begin()

    def rollback(self):
        self.rollback_count += 1
        if not self.autocommit_state:
            self.discard()
            self.begin()

    def close(self):
        self.discard()
        super().close()


class ImplicitTransactionCursor(TransactionCursor):
    """Adds SET IMPLICIT_TRANSACTIONS: INSERT/BEGIN at depth 0 open a transaction."""

    def execute(self, sql, params=()):
        upper = sql.strip().upper()
        if upper.startswith("SET IMPLICIT_TRANSACTIONS"):
            self.conn.executed.append((sql, params))
            self.conn.implicit = upper.endswith("ON")
            self.description, self.rows = None, []
            return
        if upper == "SELECT @@OPTIONS & 2":
            self.conn.executed.append((sql, params))
            self.description, self.rows = [("options",)], [(2 if self.conn.implicit else 0,)]
            return
        if self.conn.implicit and self.conn.depth == 0 and upper.startswith(("INSERT", "BEGIN")):
            self.conn.begin()
        super().execute(sql, params)


class ImplicitTransactionConn(PymssqlTransactionConn):
    """pymssql's autocommit(False) BEGIN nests inside the implicit transaction."""

    def __init__(self):
        self.implicit = False
        super().__init__()

    def cursor(self):
        return ImplicitTransactionCursor(self)

    def autocommit(self, enabled):
        if not enabled and self.autocommit_state and self.implicit and self.depth == 0:
            self.begin()
        super().autocommit(enabled)


class MidLineControlConn(PymssqlTransactionConn):
    """Runs BEGIN TRAN even mid-line after another statement, as SQL Server does."""

    def cursor(self):
        cursor = TransactionCursor(self)
        execute = cursor.execute
        cursor.execute = lambda sql, params=(): execute(
            re.sub(r"\s+(?=BEGIN\s+TRAN)", ";", sql), params)
        return cursor


class OdbcTransactionConn(PymssqlTransactionConn):
    """ODBC uses a property and starts its implicit transaction on first SQL."""

    error_type = FakePyodbcError

    def __init__(self):
        super().__init__()

    @property
    def autocommit(self):
        return self.autocommit_state

    @autocommit.setter
    def autocommit(self, enabled):
        self.autocommit_calls.append(enabled)
        self.autocommit_state = enabled

    def cursor(self):
        cursor = TransactionCursor(self)
        execute = cursor.execute
        def implicit_execute(sql, params=()):
            if not self.autocommit and self.depth == 0:
                self.begin()
            return execute(sql, params)
        cursor.execute = implicit_execute
        return cursor

    def commit(self):
        self.commit_count += 1
        if not self.autocommit and self.depth:
            while self.depth:
                self.end()

    def rollback(self):
        self.rollback_count += 1
        if not self.autocommit:
            self.discard()


class MysqlTransactionCursor(TransactionCursor):
    def execute(self, sql, params=()):
        upper = sql.strip().upper()
        if upper == "DO 0":
            self.conn.executed.append((sql, params))
            self.conn.refresh_status()
            self.description = None
            return
        if upper == "SET AUTOCOMMIT = 0":
            self.conn.autocommit(False)
            self.description = None
            return
        if upper == "DEADLOCK":
            self.conn.discard()
            # Error packets and SELECT EOF packets leave the cached status stale.
            raise FakePymysqlError(1213, "deadlock")
        if (upper.startswith("SELECT") and "FROM T" in upper
                and not self.conn.autocommit_state and not self.conn.depth):
            self.conn.begin()
        if upper.startswith("INSERT") and not self.conn.autocommit_state and not self.conn.depth:
            self.conn.begin()
        super().execute(sql, params)
        if upper.startswith("SELECT"):
            status = int(self.conn.depth > 0) | (2 if self.conn.autocommit_state else 0)
            self.conn.packets.append(types.SimpleNamespace(
                is_eof_packet=lambda: True,
                get_all_data=lambda: struct.pack("<BHH", 0xfe, 0, status),
            ))
            self.conn._read_packet()
        else:
            self.conn.refresh_status()


class MysqlTransactionConn(PymssqlTransactionConn):
    error_type = FakePymysqlError

    def __init__(self):
        super().__init__()
        self.server_status = 2
        self.packets = []

    def _read_packet(self):
        # The original driver drops EOF status. The connector's packet hook
        # must supply it, without another SQL statement changing ROW_COUNT().
        return self.packets.pop(0)

    @property
    def open(self):
        return not self.closed

    def cursor(self, cursor_class=None):
        if self.closed:
            raise FakePymysqlError(0, "connection closed")
        return MysqlTransactionCursor(self)

    def refresh_status(self):
        self.server_status = int(self.depth > 0) | (2 if self.autocommit_state else 0)

    def autocommit(self, enabled):
        self.autocommit_calls.append(enabled)
        self.autocommit_state = enabled
        self.refresh_status()

    def get_autocommit(self):
        return bool(self.server_status & 2)

    def commit(self):
        self.commit_count += 1
        if self.depth:
            self.end()
        self.refresh_status()

    def rollback(self):
        self.rollback_count += 1
        self.discard()
        self.refresh_status()

    def thread_id(self):
        return 42


class MssqlRegressionTests(unittest.TestCase):
    def test_bracket_table_supports_three_part_names(self):
        self.assertEqual(
            MSSQL._bracket_table("db.dbo.users"),
            "[db].[dbo].[users]",
        )
        self.assertEqual(
            MSSQL._bracket_table("[db.name].[dbo].users"),
            "[db.name].[dbo].[users]",
        )
        self.assertEqual(
            MSSQL._bracket_table("dbo.weird]name"),
            "[dbo].[weird]]name]",
        )

    def test_qualify_table_parts_parses_database_schema_table(self):
        self.assertEqual(
            MSSQL._qualify_table_parts("[db.name].[audit].[events]"),
            ("db.name", "audit", "events"),
        )
        self.assertEqual(
            MSSQL._qualify_table_parts("users", default_schema="dbo"),
            (None, "dbo", "users"),
        )
        self.assertEqual(
            MSSQL._split_sql_identifier("[dbo].[weird]]name]"),
            ["dbo", "weird]name"],
        )

    def test_quote_column_list_quotes_identifiers(self):
        self.assertEqual(
            MSSQL._quote_column_list("id,weird]name,[already.quoted]"),
            "[id], [weird]]name], [already.quoted]",
        )

    def test_quote_column_list_keeps_commas_inside_quoted_names(self):
        self.assertEqual(MSSQL._quote_column_list("id,[a,b],[x]],y]"), "[id], [a,b], [x]],y]")
        self.assertEqual(MSSQL._quote_column_list("`a,b`,c", "mysql"), "`a,b`, `c`")
        self.assertEqual(MSSQL._split_column_list("[a,b],c"), ["[a,b]", "c"])

    def test_pattern_commands_also_match_name_literally(self):
        # "[" opens a LIKE character class, so "t%b[" alone would never match.
        cursor = FakeCursor([{"description": [("TABLE_SCHEMA",), ("TABLE_NAME",), ("TABLE_TYPE",)],
                              "rows": [("dbo", "t%b[", "BASE TABLE")]}])
        ctx = {"conn": FakeConn(cursor), "output": io.StringIO()}
        MSSQL.run_dot_command(".tables t%b[", ctx)
        sql, params = cursor.executed[0]
        self.assertIn("CHARINDEX(%s, TABLE_NAME) > 0", sql)
        self.assertEqual(params, ("%t%b[%", "t%b["))
        self.assertIn("t%b[", ctx["output"].getvalue())

    def test_execute_sql_commits_once_after_multi_statement_batch(self):
        cursor = FakeCursor(
            [
                {"description": None, "rowcount": 1},
                {"description": None, "rowcount": 2},
            ]
        )
        conn = FakeConn(cursor)
        out = io.StringIO()

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.execute_sql("UPDATE t SET x = 1; DELETE FROM t;", {"conn": conn, "output": out})

        self.assertEqual(conn.commit_count, 1)
        self.assertEqual(conn.rollback_count, 0)
        self.assertEqual(out.getvalue(), "")
        self.assertIn("(1 row affected)", stderr.getvalue())
        self.assertIn("(2 rows affected)", stderr.getvalue())

    def test_execute_sql_commits_successful_ddl_with_negative_rowcount(self):
        cursor = FakeCursor([{"description": None, "rowcount": -1}])
        conn = FakeConn(cursor)

        MSSQL.execute_sql("CREATE TABLE t (id int)", {"conn": conn, "output": io.StringIO()})

        self.assertEqual(conn.commit_count, 1)
        self.assertEqual(conn.rollback_count, 0)

    def test_execute_sql_commits_create_procedure_with_transaction_body(self):
        cursor = FakeCursor([{"description": None, "rowcount": -1}])
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        MSSQL.execute_sql(
            "CREATE PROCEDURE dbo.p AS BEGIN TRANSACTION; COMMIT",
            ctx,
        )

        self.assertEqual(conn.commit_count, 1)
        self.assertEqual(conn.rollback_count, 0)
        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertFalse(ctx["transaction_open"])

    def test_execute_sql_commits_create_or_alter_trigger_with_transaction_body(self):
        cursor = FakeCursor([{"description": None, "rowcount": -1}])
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        MSSQL.execute_sql(
            "CREATE OR ALTER TRIGGER dbo.tr ON dbo.t AFTER INSERT AS ROLLBACK",
            ctx,
        )

        self.assertEqual(conn.commit_count, 1)
        self.assertEqual(conn.rollback_count, 0)
        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertFalse(ctx["transaction_open"])

    def test_execute_sql_commits_data_change_statement_that_returns_rows(self):
        cursor = FakeCursor(
            [
                {
                    "description": [("id",)],
                    "rows": [(1,)],
                    "rowcount": 1,
                }
            ]
        )
        conn = FakeConn(cursor)

        MSSQL.execute_sql(
            "INSERT INTO users(name) OUTPUT inserted.id VALUES ('Alice')",
            {"conn": conn, "output": io.StringIO()},
        )

        self.assertEqual(conn.commit_count, 1)
        self.assertEqual(conn.rollback_count, 0)

    def test_execute_sql_commits_owned_batch_whose_dml_results_are_hidden_by_select(self):
        # pymssql surfaces only the SELECT's result set for "DECLARE ...; INSERT ...; SELECT",
        # so nothing looks like a data change; the batch must still commit
        # before _mssql_owned_work restores autocommit (which rolls back).
        conn = PymssqlTransactionConn()
        ctx = {"conn": conn, "output": io.StringIO(), "driver_name": "pymssql"}

        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertTrue(MSSQL.execute_sql("DECLARE @v int = 7; INSERT INTO t VALUES (7); SELECT id FROM t", ctx))

        self.assertEqual(conn.durable, [7])
        self.assertEqual(conn.depth, 0)
        self.assertTrue(conn.autocommit_state)
        self.assertIn("7", ctx["output"].getvalue())

    def test_execute_sql_owned_batch_skips_redundant_rollback_after_commit(self):
        # After commit() nothing is pending; autocommit(True) ends pymssql's
        # empty follow-on transaction itself, so a rollback() would only add
        # two round trips (ROLLBACK TRAN + BEGIN TRAN) to every batch.
        for sql, durable in (("SELECT id FROM t", [1]),
                             ("DECLARE @v int = 7; INSERT INTO t VALUES (7); SELECT id FROM t", [1, 7])):
            with self.subTest(sql=sql):
                conn = PymssqlTransactionConn()
                conn.durable = [1]
                ctx = {"conn": conn, "output": io.StringIO(), "driver_name": "pymssql"}

                with mock.patch("sys.stderr", new=io.StringIO()):
                    self.assertTrue(MSSQL.execute_sql(sql, ctx))

                self.assertEqual(conn.commit_count, 1)
                self.assertEqual(conn.rollback_count, 0)
                self.assertEqual(conn.autocommit_calls, [False, True])
                self.assertEqual(conn.durable, durable)
                self.assertEqual(conn.depth, 0)
                self.assertTrue(conn.autocommit_state)
                self.assertNotIn("_owned_work_committed", ctx)

    def test_execute_sql_owned_batch_failed_commit_still_discards_work(self):
        class CommitFailsConn(PymssqlTransactionConn):
            def commit(self):
                self.commit_count += 1
                raise self.error_type("Cannot commit transaction")

        conn = CommitFailsConn()
        ctx = {"conn": conn, "output": io.StringIO(), "driver_name": "pymssql"}

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            self.assertFalse(MSSQL.execute_sql("DECLARE @v int = 7; INSERT INTO t VALUES (7); SELECT id FROM t", ctx))

        self.assertEqual(conn.commit_count, 1)
        self.assertGreaterEqual(conn.rollback_count, 1)
        self.assertEqual(conn.durable, [])
        self.assertEqual(conn.depth, 0)
        self.assertTrue(conn.autocommit_state)
        self.assertIn("Cannot commit transaction", stderr.getvalue())

    def test_mssql_owned_work_ignores_stale_commit_flag(self):
        # A commit recorded by an earlier batch (e.g. one run outside owned
        # work) must not make this batch skip discarding its pending work.
        conn = PymssqlTransactionConn()
        ctx = {"conn": conn, "driver_name": "pymssql", "_owned_work_committed": True}

        def uncommitted_insert():
            conn.cursor().execute("INSERT INTO t VALUES (9)")
            return True

        self.assertTrue(MSSQL._mssql_owned_work(ctx, uncommitted_insert))

        self.assertEqual(conn.durable, [])
        self.assertEqual(conn.rollback_count, 1)
        self.assertTrue(conn.autocommit_state)
        self.assertNotIn("_owned_work_committed", ctx)

    def test_execute_sql_owned_batch_failing_after_hidden_dml_keeps_nothing(self):
        # Failure-path counterpart of the test above: the commit must only
        # happen on success, so an error after hidden DML leaves nothing.
        conn = PymssqlTransactionConn()
        ctx = {"conn": conn, "output": io.StringIO(), "driver_name": "pymssql"}

        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertFalse(MSSQL.execute_sql("DECLARE @v int = 7; INSERT INTO t VALUES (7); FAIL", ctx))

        self.assertEqual(conn.durable, [])
        self.assertEqual(conn.commit_count, 0)
        self.assertEqual(conn.depth, 0)
        self.assertTrue(conn.autocommit_state)

    def test_execute_sql_never_commits_in_implicit_transaction_mode(self):
        # With SET IMPLICIT_TRANSACTIONS ON the user commits (as in sqlcmd);
        # the tool must not, whether or not the batch returns rows.
        for states in ([{"description": None, "rowcount": 1}],
                       [{"description": [("id",)], "rows": [(1,)], "rowcount": 1}]):
            with self.subTest(returns_rows=bool(states[0]["description"])):
                conn = FakeConn(FakeCursor(states))
                ctx = {"conn": conn, "output": io.StringIO(), "driver_name": "pymssql",
                       "implicit_transactions": True}
                with mock.patch("sys.stderr", new=io.StringIO()):
                    self.assertTrue(MSSQL._execute_sql("INSERT INTO t VALUES (1); SELECT id FROM t", ctx))
                self.assertEqual(conn.commit_count, 0)
                self.assertEqual(conn.rollback_count, 0)

    def test_execute_sql_select_only_owned_batch_leaves_data_unchanged(self):
        conn = PymssqlTransactionConn()
        conn.durable = [1, 2]
        ctx = {"conn": conn, "output": io.StringIO(), "driver_name": "pymssql"}

        self.assertTrue(MSSQL.execute_sql("SELECT id FROM t", ctx))

        self.assertEqual(conn.durable, [1, 2])
        self.assertEqual(conn.depth, 0)
        self.assertTrue(conn.autocommit_state)
        self.assertEqual(ctx["transaction_depth"], 0)

    def test_execute_sql_commits_cte_data_change_statement_that_returns_rows(self):
        cursor = FakeCursor(
            [
                {
                    "description": [("id",)],
                    "rows": [(1,)],
                    "rowcount": 1,
                }
            ]
        )
        conn = FakeConn(cursor)

        MSSQL.execute_sql(
            "WITH cte AS (SELECT 1 AS id) "
            "UPDATE dbo.users SET name = 'Alice' OUTPUT inserted.id FROM cte",
            {"conn": conn, "output": io.StringIO()},
        )

        self.assertEqual(conn.commit_count, 1)
        self.assertEqual(conn.rollback_count, 0)

    def test_execute_sql_does_not_autocommit_explicit_transaction_batch(self):
        conn = PymssqlTransactionConn()

        MSSQL.execute_sql("BEGIN TRANSACTION", {"conn": conn, "output": io.StringIO()})

        self.assertEqual(conn.commit_count, 0)
        self.assertEqual(conn.rollback_count, 0)

    def test_execute_sql_tracks_distributed_transaction_begin(self):
        conn = PymssqlTransactionConn()
        ctx = {"conn": conn, "output": io.StringIO()}

        MSSQL.execute_sql("BEGIN DISTRIBUTED TRANSACTION", ctx)

        self.assertEqual(conn.commit_count, 0)
        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])

    def test_execute_sql_tracks_line_start_begin_after_select(self):
        conn = PymssqlTransactionConn()
        conn.begin()
        ctx = {"conn": conn, "output": io.StringIO(), "transaction_depth": 1, "transaction_open": True}

        MSSQL.execute_sql("SELECT 1\nBEGIN TRANSACTION", ctx)

        self.assertEqual(ctx["transaction_depth"], 2)
        self.assertTrue(ctx["transaction_open"])

    def test_execute_sql_respects_transaction_opened_in_prior_command(self):
        conn = FakeConn(FakeCursor([{"description": None, "rowcount": 1}]))
        ctx = {"conn": conn, "output": io.StringIO(), "transaction_depth": 1, "transaction_open": True}

        MSSQL.execute_sql("UPDATE t SET x = 1", ctx)

        self.assertEqual(conn.commit_count, 0)
        self.assertTrue(ctx["transaction_open"])

    def test_execute_sql_tracks_nested_transaction_depth(self):
        conn = PymssqlTransactionConn()
        ctx = {"conn": conn, "output": io.StringIO()}

        MSSQL.execute_sql("BEGIN TRANSACTION", ctx)
        MSSQL.execute_sql("BEGIN TRANSACTION", ctx)
        MSSQL.execute_sql("COMMIT", ctx)

        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])
        self.assertEqual(conn.commit_count, 0)

    def test_execute_sql_counts_multiple_transaction_controls_in_one_batch(self):
        conn = PymssqlTransactionConn()
        ctx = {"conn": conn, "output": io.StringIO()}

        MSSQL.execute_sql("BEGIN TRANSACTION; BEGIN TRANSACTION; COMMIT;", ctx)

        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])
        self.assertEqual(conn.commit_count, 0)

    def test_execute_sql_applies_transaction_controls_in_order(self):
        conn = PymssqlTransactionConn()
        conn.begin()
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 1,
            "transaction_open": True,
        }

        MSSQL.execute_sql("ROLLBACK; BEGIN TRANSACTION", ctx)

        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])
        self.assertEqual(ctx["savepoints"], set())

    def test_execute_sql_uses_transaction_depth_from_prior_command(self):
        conn = FakeConn(FakeCursor([{"description": None, "rowcount": 1}]))
        ctx = {"conn": conn, "output": io.StringIO(), "transaction_depth": 1, "transaction_open": True}

        MSSQL.execute_sql("UPDATE t SET x = 1", ctx)

        self.assertEqual(conn.commit_count, 0)
        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])

    def test_execute_sql_clears_transaction_state_on_error(self):
        class ErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise MSSQL.pymssql.Error("boom")

        cursor = ErrorCursor()
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        ok = MSSQL.execute_sql("UPDATE t SET x = 1", ctx)

        self.assertFalse(ok)
        self.assertEqual(conn.rollback_count, 1)
        self.assertFalse(ctx["transaction_open"])
        self.assertEqual(cursor.close_count, 1)

    def test_execute_sql_returns_true_and_closes_cursor_on_success(self):
        cursor = FakeCursor([{"description": None, "rowcount": 1}])
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        ok = MSSQL.execute_sql("UPDATE t SET x = 1", ctx)

        self.assertTrue(ok)
        self.assertEqual(cursor.close_count, 1)

    def test_execute_sql_does_not_force_rollback_when_transaction_is_open(self):
        class ErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise MSSQL.pymssql.Error("boom")

        conn = FakeConn(ErrorCursor())
        ctx = {"conn": conn, "output": io.StringIO(), "transaction_depth": 1, "transaction_open": True}

        MSSQL.execute_sql("UPDATE t SET x = 1", ctx)

        self.assertEqual(conn.rollback_count, 0)
        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])

    def test_execute_sql_blocks_sql_when_connection_dies_inside_transaction(self):
        # With pymssql a --query-timeout kills the connection; the server then
        # rolls back the open transaction, so a later COMMIT can't succeed.
        class DeadCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise MSSQL.pymssql.Error("DBPROCESS is dead or not enabled")

        conn = FakeConn(DeadCursor())
        ctx = {"conn": conn, "output": io.StringIO(), "transaction_depth": 1, "transaction_open": True}
        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            self.assertFalse(MSSQL.execute_sql("WAITFOR DELAY '00:00:05'", ctx))
            self.assertFalse(MSSQL.execute_sql("COMMIT", ctx))
        self.assertFalse(ctx["connection_usable"])
        self.assertIn("rolls back an open transaction", stderr.getvalue())
        self.assertIn("Connection is unusable. Run .reconnect", stderr.getvalue())

    def test_execute_sql_error_on_live_connection_keeps_transaction_usable(self):
        ctx = self._transaction_ctx()
        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertTrue(MSSQL.execute_sql("BEGIN TRAN", ctx))
            self.assertTrue(MSSQL.execute_sql("INSERT INTO t VALUES (1)", ctx))
            self.assertFalse(MSSQL.execute_sql("FAIL", ctx))
            self.assertTrue(ctx.get("connection_usable", True))
            self.assertEqual(ctx["transaction_depth"], 1)
            self.assertTrue(MSSQL.execute_sql("COMMIT", ctx))
        self.assertEqual(ctx["conn"].durable, [1])

    def test_execute_sql_treats_savepoint_rollback_as_transaction_still_open(self):
        conn = PymssqlTransactionConn()
        conn.begin()
        ctx = {"conn": conn, "output": io.StringIO(), "transaction_depth": 1, "transaction_open": True}

        MSSQL.execute_sql("SAVE TRANSACTION sp1; ROLLBACK TRANSACTION sp1;", ctx)

        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])

    def test_execute_sql_tracks_savepoint_rollback_across_commands(self):
        conn = PymssqlTransactionConn()
        conn.begin()
        ctx = {"conn": conn, "output": io.StringIO(), "transaction_depth": 1, "transaction_open": True}

        MSSQL.execute_sql("SAVE TRANSACTION sp1", ctx)
        MSSQL.execute_sql("ROLLBACK TRANSACTION sp1", ctx)

        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])
        self.assertIn("SP1", ctx["savepoints"])

    def test_execute_sql_treats_named_transaction_rollback_as_full_rollback(self):
        conn = PymssqlTransactionConn()
        ctx = {"conn": conn, "output": io.StringIO()}

        MSSQL.execute_sql("BEGIN TRANSACTION outer_tran; ROLLBACK TRANSACTION outer_tran;", ctx)

        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertFalse(ctx["transaction_open"])

    def test_execute_sql_does_not_treat_string_literal_as_transaction_control(self):
        cursor = FakeCursor([{"description": None, "rowcount": 1}])
        conn = FakeConn(cursor)

        MSSQL.execute_sql(
            "INSERT INTO logs(msg) VALUES('COMMIT complete')",
            {"conn": conn, "output": io.StringIO()},
        )

        self.assertEqual(conn.commit_count, 1)
        self.assertEqual(conn.rollback_count, 0)

    def test_execute_sql_does_not_treat_bracketed_identifier_as_transaction_control(self):
        cursor = FakeCursor([{"description": None, "rowcount": 1}])
        conn = FakeConn(cursor)

        MSSQL.execute_sql(
            "UPDATE [commit] SET value = 1",
            {"conn": conn, "output": io.StringIO()},
        )

        self.assertEqual(conn.commit_count, 1)
        self.assertEqual(conn.rollback_count, 0)

    def test_execute_sql_does_not_treat_double_quoted_identifier_as_transaction_control(self):
        cursor = FakeCursor([{"description": None, "rowcount": 1}])
        conn = FakeConn(cursor)

        MSSQL.execute_sql(
            'UPDATE "commit" SET value = 1',
            {"conn": conn, "output": io.StringIO()},
        )

        self.assertEqual(conn.commit_count, 1)
        self.assertEqual(conn.rollback_count, 0)

    def test_execute_sql_does_not_treat_begin_transaction_alias_as_control(self):
        cursor = FakeCursor(
            [
                {
                    "description": [("BEGIN",)],
                    "rows": [(1,)],
                    "rowcount": -1,
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 1,
            "transaction_open": True,
        }

        MSSQL.execute_sql("SELECT BEGIN TRANSACTION = 1", ctx)

        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])

    def test_execute_sql_does_not_treat_save_transaction_alias_as_control(self):
        cursor = FakeCursor(
            [
                {
                    "description": [("SAVE",)],
                    "rows": [(1,)],
                    "rowcount": -1,
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 1,
            "transaction_open": True,
        }

        MSSQL.execute_sql("SELECT\nSAVE TRANSACTION = 1", ctx)

        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])
        self.assertEqual(ctx["savepoints"], set())

    def test_execute_sql_does_not_treat_line_start_alias_as_transaction_control(self):
        cursor = FakeCursor(
            [
                {
                    "description": [("COMMIT",)],
                    "rows": [(1,)],
                    "rowcount": -1,
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 1,
            "transaction_open": True,
        }

        MSSQL.execute_sql("SELECT\n  COMMIT = 1", ctx)

        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])

    def test_transaction_control_flags_match_server_for_mid_line_keywords(self):
        # Ground truth from SQL Server 2019: these words are reserved, so they
        # run as statements wherever they appear; "KEYWORD = 1" aliases are a
        # syntax error, and WITH ROLLBACK is an ALTER DATABASE option.
        cases = {
            "SELECT 1 AS x BEGIN TRAN": [("begin", None)],
            "SELECT 1 AS x COMMIT": [("commit", None)],
            "SELECT 1 commit": [("commit", None)],
            "SELECT * FROM t WHERE 1 = 0 ROLLBACK": [("rollback", None)],
            "SELECT 1 x ROLLBACK TRAN": [("rollback", None)],
            "SELECT 1 AS x SAVE TRAN s": [("save", "S")],
            "SELECT 1 AS [commit] COMMIT": [("commit", None)],
            "UPDATE t SET v = 1 COMMIT": [("commit", None)],
            "BEGIN TRAN COMMIT": [("begin", None), ("commit", None)],
            "SELECT 1 AS a,\nCOMMIT = 1": [],
            "SELECT BEGIN TRANSACTION = 1": [],
            "ALTER DATABASE d SET SINGLE_USER WITH ROLLBACK IMMEDIATE": [],
            "SELECT 'COMMIT' AS s": [],
        }
        for sql, ops in cases.items():
            with self.subTest(sql=sql):
                self.assertEqual(MSSQL._transaction_control_flags(sql)["ops"], ops)

    def test_prefixed_identifiers_do_not_disable_batch_atomicity(self):
        prefixes = (
            "DECLARE @commit int = 0", "DECLARE @rollback int = 0",
            "DECLARE @backup int = 0", "DECLARE @implicit_transactions int = 0",
            "DECLARE @ansi_defaults int = 0", "CREATE TABLE #commit (id int)",
            "CREATE TABLE ##rollback (id int)", "SELECT account$commit FROM t",
            "SELECT account#rollback FROM t", "SELECT trancount FROM t",
        )
        for driver in ("pymssql", "pyodbc"):
            for prefix in prefixes:
                with self.subTest(driver=driver, prefix=prefix):
                    conn = PymssqlTransactionConn() if driver == "pymssql" else OdbcTransactionConn()
                    ctx = self._transaction_ctx(conn=conn)
                    ctx["driver_name"] = driver
                    sql = prefix + "; INSERT INTO t VALUES (1); FAIL"
                    self.assertFalse(MSSQL._transaction_control_flags(sql)["has_control"])
                    self.assertFalse(MSSQL._requires_autocommit(sql))
                    with mock.patch("sys.stderr", new=io.StringIO()):
                        self.assertFalse(MSSQL.execute_sql(sql, ctx))
                    self.assertEqual(conn.durable, [])
                    self.assertEqual(conn.pending, [])
                    self.assertEqual(conn.autocommit_calls, [False, True])

    def test_execute_sql_mid_line_begin_tran_keeps_later_work_uncommitted(self):
        ctx = self._transaction_ctx(conn=MidLineControlConn())
        conn = ctx["conn"]
        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertTrue(MSSQL.execute_sql("SELECT 1 AS x BEGIN TRAN", ctx))
            self.assertEqual(ctx["transaction_depth"], 1)
            self.assertTrue(MSSQL.execute_sql("INSERT INTO t VALUES (1)", ctx))
            self.assertEqual(conn.durable, [])
            self.assertTrue(MSSQL.execute_sql("ROLLBACK", ctx))
        self.assertEqual(conn.durable, [])
        self.assertEqual(ctx["transaction_depth"], 0)

    def test_requires_autocommit_for_statements_sql_server_rejects_in_transactions(self):
        for sql in (
            "CREATE DATABASE x", "IF DB_ID('x') IS NULL CREATE DATABASE x", "DROP DATABASE x",
            "ALTER DATABASE x SET RECOVERY SIMPLE", "ALTER DATABASE SCOPED CONFIGURATION SET MAXDOP = 0",
            "BACKUP DATABASE x TO DISK = 'f'", "RESTORE DATABASE x FROM DISK = 'f'", "RECONFIGURE",
            "CREATE FULLTEXT CATALOG c", "DBCC SHRINKFILE (1)", "SELECT @@TRANCOUNT", "SELECT XACT_STATE()",
            "SET IMPLICIT_TRANSACTIONS ON", "SET ANSI_DEFAULTS ON",
        ):
            with self.subTest(sql=sql):
                self.assertTrue(MSSQL._requires_autocommit(sql))
        for sql in ("SELECT 1", "INSERT INTO t VALUES (1)", "SELECT 'CREATE DATABASE x'",
                    "SELECT [backup] FROM t", "-- RECONFIGURE\nSELECT 1", "DBCC CHECKDB"):
            with self.subTest(sql=sql):
                self.assertFalse(MSSQL._requires_autocommit(sql))

    def test_execute_sql_runs_database_ddl_without_owned_transaction(self):
        for sql in ("CREATE DATABASE x", "SELECT @@TRANCOUNT"):
            with self.subTest(sql=sql):
                ctx = self._transaction_ctx()
                with mock.patch("sys.stderr", new=io.StringIO()):
                    self.assertTrue(MSSQL.execute_sql(sql, ctx))
                self.assertEqual(ctx["conn"].autocommit_calls, [])

    def test_execute_sql_refuses_raw_nul_on_pymssql(self):
        # pymssql truncates SQL text at NUL: this would run "DELETE FROM t".
        ctx = self._transaction_ctx()
        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            self.assertFalse(MSSQL.execute_sql("DELETE FROM t\x00 WHERE id = 1", ctx))
        self.assertEqual(ctx["conn"].executed, [])
        self.assertIn("NUL", stderr.getvalue())

    def test_pymssql_message_handler_prints_info_messages_only(self):
        handlers = []
        conn = types.SimpleNamespace(_conn=types.SimpleNamespace(set_msghandler=handlers.append))
        MSSQL._install_pymssql_message_handler(conn)
        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            handlers[0](1, 0, b"srv", b"", 1, "progress é😀".encode("utf-8"))
            handlers[0](1, 16, b"srv", b"", 1, b"an error, reported via the exception")
        self.assertEqual(stderr.getvalue(), "progress é😀\n")
        MSSQL._install_pymssql_message_handler(types.SimpleNamespace())  # no _conn: no-op

    def test_execute_sql_prints_pyodbc_messages_for_each_result_set(self):
        class MessageCursor(FakeCursor):
            per_set = [[("[01000] (0)", "[Microsoft][ODBC Driver 18 for SQL Server][SQL Server]before")],
                       [("[01000] (0)", "[Microsoft][ODBC Driver 18 for SQL Server][SQL Server]after")]]

            @property
            def messages(self):
                return self.per_set[min(self.index, len(self.per_set) - 1)]

        cursor = MessageCursor([{"description": [("a",)], "rows": [(1,)]}, {"description": None, "rowcount": -1}])
        ctx = {"conn": OdbcTransactionConn(), "driver_name": "pyodbc", "output": io.StringIO(),
               "transaction_depth": 1}
        ctx["conn"].cursor = lambda: cursor
        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.execute_sql("SELECT 1 AS a; PRINT 'after'", ctx)
        self.assertEqual([l for l in stderr.getvalue().splitlines() if l in ("before", "after")],
                         ["before", "after"])
        self.assertNotIn("[Microsoft]", stderr.getvalue())

    def test_old_pymssql_warns_about_temporal_corruption(self):
        for version, warns in (("2.2.11", True), ("2.3.13", True), ("2.4.4", False), ("test", False)):
            with self.subTest(version=version), mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL._warn_old_pymssql(version)
            self.assertEqual("datetimeoffset" in stderr.getvalue(), warns)

    def test_db_error_includes_pymssql_low_level_exception(self):
        low_level = type("MSSQLException", (Exception,), {})
        module = load_mssql_module(
            "mssql_low_level_under_test", _mssql=types.SimpleNamespace(MSSQLException=low_level))
        self.assertIn(low_level, module.DBError)
        self.assertNotIn(None, MSSQL.DBError)

        class LowLevelRollbackConn(FakeConn):
            def rollback(self):
                raise low_level("pending results")

        ctx = {"conn": LowLevelRollbackConn(), "driver_name": "pymssql"}
        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            self.assertFalse(module._restore_autocommit(ctx["conn"], ctx, "test"))
        self.assertFalse(ctx["connection_usable"])
        self.assertIn("pending results", stderr.getvalue())

    def test_execute_sql_tracks_same_line_if_commit(self):
        conn = PymssqlTransactionConn()
        conn.begin()
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 1,
            "transaction_open": True,
        }

        MSSQL.execute_sql("IF @@TRANCOUNT > 0 COMMIT", ctx)

        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertFalse(ctx["transaction_open"])

    def test_execute_sql_tracks_same_line_if_rollback(self):
        conn = PymssqlTransactionConn()
        conn.begin()
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 1,
            "transaction_open": True,
        }

        MSSQL.execute_sql("IF @@TRANCOUNT > 0 ROLLBACK", ctx)

        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertFalse(ctx["transaction_open"])

    def test_execute_sql_tracks_if_exists_commit(self):
        conn = PymssqlTransactionConn()
        conn.begin()
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 1,
            "transaction_open": True,
        }

        MSSQL.execute_sql("IF EXISTS (SELECT 1) COMMIT", ctx)

        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertFalse(ctx["transaction_open"])

    def test_execute_sql_tracks_if_exists_rollback(self):
        conn = PymssqlTransactionConn()
        conn.begin()
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 1,
            "transaction_open": True,
        }

        MSSQL.execute_sql("IF EXISTS (SELECT 1) ROLLBACK", ctx)

        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertFalse(ctx["transaction_open"])

    def test_execute_sql_does_not_treat_if_select_commit_alias_as_control(self):
        cursor = FakeCursor(
            [
                {
                    "description": [("COMMIT",)],
                    "rows": [(1,)],
                    "rowcount": -1,
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 1,
            "transaction_open": True,
        }

        MSSQL.execute_sql("IF 1 = 1 SELECT COMMIT = 1", ctx)

        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])

    def test_execute_sql_does_not_treat_if_select_rollback_alias_as_control(self):
        cursor = FakeCursor(
            [
                {
                    "description": [("ROLLBACK",)],
                    "rows": [(1,)],
                    "rowcount": -1,
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 1,
            "transaction_open": True,
        }

        MSSQL.execute_sql("IF 1 = 1 SELECT ROLLBACK = 1", ctx)

        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])

    def test_run_dot_command_rejects_ambiguous_schema_lookup(self):
        rows = [
            ("audit", "users", "id", "int", None, "NO", None, 1),
            ("dbo", "users", "id", "int", None, "NO", None, 1),
        ]
        headers = [
            "TABLE_SCHEMA",
            "TABLE_NAME",
            "COLUMN_NAME",
            "DATA_TYPE",
            "CHARACTER_MAXIMUM_LENGTH",
            "IS_NULLABLE",
            "COLUMN_DEFAULT",
            "ORDINAL_POSITION",
        ]
        cursor = FakeCursor([{"description": [(h,) for h in headers], "rows": rows}])
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with mock.patch.object(MSSQL, "print_results") as print_results:
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                handled = MSSQL.run_dot_command(".schema users", ctx)

        self.assertTrue(handled)
        print_results.assert_not_called()
        self.assertIn("ambiguous across schemas", stderr.getvalue())

    def test_run_dot_command_exact_schema_lookup_strips_prefix_columns(self):
        rows = [
            ("dbo", "users", "id", "int", None, "NO", None, 1),
            ("dbo", "users", "name", "nvarchar", 100, "YES", None, 2),
        ]
        headers = [
            "TABLE_SCHEMA",
            "TABLE_NAME",
            "COLUMN_NAME",
            "DATA_TYPE",
            "CHARACTER_MAXIMUM_LENGTH",
            "IS_NULLABLE",
            "COLUMN_DEFAULT",
            "ORDINAL_POSITION",
        ]
        cursor = FakeCursor([{"description": [(h,) for h in headers], "rows": rows}])
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with mock.patch.object(MSSQL, "print_results") as print_results:
            handled = MSSQL.run_dot_command(".schema dbo.users", ctx)

        self.assertTrue(handled)
        print_results.assert_called_once()
        args = print_results.call_args.args
        self.assertEqual(
            args[0],
            [
                ("id", "int", None, "NO", None, 1),
                ("name", "nvarchar", 100, "YES", None, 2),
            ],
        )
        self.assertEqual(
            args[1],
            [
                "COLUMN_NAME",
                "DATA_TYPE",
                "CHARACTER_MAXIMUM_LENGTH",
                "IS_NULLABLE",
                "COLUMN_DEFAULT",
                "ORDINAL_POSITION",
            ],
        )

    def test_dot_command_usage_and_not_found_errors_go_to_stderr(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.run_dot_command(".export", ctx)
        self.assertIn("Usage: .export TABLE FILE", stderr.getvalue())

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.run_dot_command(".import", ctx)
        self.assertIn("Usage: .import FILE TABLE", stderr.getvalue())

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.run_dot_command(".schema", ctx)
        self.assertIn("Usage: .schema TABLE", stderr.getvalue())

        cursor = FakeCursor([{"description": [("TABLE_SCHEMA",), ("TABLE_NAME",)], "rows": []}])
        not_found_ctx = {"conn": FakeConn(cursor), "output": io.StringIO()}
        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.run_dot_command(".schema missing_table", not_found_ctx)
        self.assertIn("Table 'missing_table' not found.", stderr.getvalue())

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.run_dot_command(".read", ctx)
        self.assertIn("Usage: .read FILE", stderr.getvalue())

    def test_read_dot_command_accepts_quoted_file_path(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}

        with mock.patch.object(MSSQL, "execute_file") as execute_file:
            handled = MSSQL.run_dot_command('.read "dir/query file.sql"', ctx)

        self.assertTrue(handled)
        execute_file.assert_called_once_with("dir/query file.sql", ctx)

    def test_execute_file_reports_decode_errors_cleanly(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            sql_path = Path(tmpdir) / "bad.sql"
            sql_path.write_bytes(b"\xff")
            with mock.patch.object(MSSQL, "execute_sql") as execute_sql:
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    ok = MSSQL.execute_file(sql_path, ctx)

        self.assertFalse(ok)
        execute_sql.assert_not_called()
        self.assertIn("Error reading", stderr.getvalue())
        self.assertIn("invalid UTF-8", stderr.getvalue())

    def test_execute_file_expands_user_script_path(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            sql_path = Path(tmpdir) / "query.sql"
            sql_path.write_text("SELECT 1", encoding="utf-8")
            with mock.patch.dict(os.environ, {"HOME": tmpdir}, clear=False):
                with mock.patch.object(MSSQL, "execute_sql") as execute_sql:
                    ok = MSSQL.execute_file("~/query.sql", ctx)

        self.assertTrue(ok)
        execute_sql.assert_called_once_with("SELECT 1", ctx)

    def test_execute_file_returns_false_when_any_batch_fails(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            sql_path = Path(tmpdir) / "query.sql"
            sql_path.write_text("SELECT 1\nGO\nSELECT 2", encoding="utf-8")
            with mock.patch.object(MSSQL, "execute_sql", side_effect=[True, False]) as execute_sql:
                ok = MSSQL.execute_file(sql_path, ctx)

        self.assertFalse(ok)
        self.assertEqual(execute_sql.call_count, 2)

    def test_dot_command_status_messages_go_to_stderr(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO(), "mode": "table", "headers": True}

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.run_dot_command(".mode csv", ctx)
        self.assertIn("Output mode: csv", stderr.getvalue())

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.run_dot_command(".headers off", ctx)
        self.assertIn("Headers: off", stderr.getvalue())

        with tempfile.TemporaryDirectory() as tmpdir:
            out_path = Path(tmpdir) / "redir.txt"
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.run_dot_command(f".output {quote_dot_arg(out_path)}", ctx)
            self.assertIn(f"Output: {out_path}", stderr.getvalue())
            if ctx["output"] is not sys.stdout:
                ctx["output"].close()

    def test_main_closes_final_output_file_after_interactive_output_redirect(self):
        conn = FakeConn()

        class FakeInteractiveFile(io.StringIO):
            def __init__(self):
                super().__init__()
                self.was_closed = False

            def close(self):
                self.was_closed = True
                super().close()

        redirected = FakeInteractiveFile()

        def fake_interactive_loop(ctx):
            ctx["output"] = redirected

        with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)):
            with mock.patch.object(MSSQL, "interactive_loop", side_effect=fake_interactive_loop):
                with mock.patch("sys.argv", ["mssql.py", "-U", "sa"]):
                    with mock.patch("sys.stdin.isatty", return_value=True):
                        MSSQL.main()

        self.assertTrue(conn.closed)
        self.assertTrue(redirected.was_closed)

    def test_import_uses_database_qualified_metadata_lookup_and_insert(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                        ("name", "nvarchar", "YES"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "users.csv"
            csv_path.write_text("id,name\n1,Alice\n", encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(csv_path)} otherdb.dbo.users", ctx)

        self.assertIn("[otherdb].INFORMATION_SCHEMA.COLUMNS", cursor.executed[0][0])
        self.assertIn("INSERT INTO [otherdb].[dbo].[users]", cursor.executed[1][0])

    def test_import_escapes_database_table_and_column_identifiers(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("weird]col", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("weird]col\n1\n", encoding="utf-8")
            MSSQL.import_data(
                f"{quote_dot_arg(csv_path)} [odd]]db].[strange]]schema].[bad]]table]",
                ctx,
            )

        self.assertIn("[odd]]db].INFORMATION_SCHEMA.COLUMNS", cursor.executed[0][0])
        self.assertIn(
            "INSERT INTO [odd]]db].[strange]]schema].[bad]]table] ([weird]]col]) VALUES (%s)",
            cursor.executed[1][0],
        )

    def test_import_rejects_invalid_batch_and_delimiter_before_metadata_query(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --batch 0", ctx)
            self.assertIn("--batch must be greater than 0", stderr.getvalue())

            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --delimiter ::", ctx)
            self.assertIn("--delimiter must be exactly one character", stderr.getvalue())

        self.assertEqual(ctx["conn"].cursor().executed, [])

    def test_import_does_not_commit_when_transaction_is_open(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 1,
            "transaction_open": True,
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users", ctx)

        self.assertEqual(conn.commit_count, 0)
        self.assertIn(
            ("INSERT INTO [dbo].[users] ([id]) VALUES (%s)", [("1",)]),
            cursor.executed,
        )

    def test_import_truncate_happens_after_input_validation(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            bad_path = Path(tmpdir) / "missing.json"
            MSSQL.import_data(f"{quote_dot_arg(bad_path)} dbo.users --truncate", ctx)

        self.assertEqual(len(cursor.executed), 1)
        self.assertEqual(conn.commit_count, 0)

    def test_import_truncate_executes_for_header_only_csv(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        out = io.StringIO()
        ctx = {"conn": conn, "output": out}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --truncate", ctx)

        executed_sql = [sql for sql, _ in cursor.executed]
        self.assertIn("TRUNCATE TABLE [dbo].[users]", executed_sql)
        self.assertEqual(conn.commit_count, 1)
        self.assertIn("Truncated [dbo].[users]", stderr.getvalue())
        self.assertEqual(out.getvalue(), "")

    def test_import_truncate_abort_does_not_issue_truncate_before_failed_batch(self):
        class ImportCursor(FakeCursor):
            def executemany(self, sql, params_seq):
                self.executed.append((sql, list(params_seq)))
                raise MSSQL.pymssql.Error("bad row")

        cursor = ImportCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --truncate", ctx)

        executed_sql = [sql for sql, _ in cursor.executed]
        self.assertIn("TRUNCATE TABLE [dbo].[users]", executed_sql)
        self.assertEqual(conn.commit_count, 0)
        self.assertEqual(conn.rollback_count, 1)

    def test_import_truncate_skip_truncates_before_row_retry(self):
        class ImportCursor(FakeCursor):
            def __init__(self, states=None):
                super().__init__(states)
                self._executemany_calls = 0

            def executemany(self, sql, params_seq):
                self.executed.append((sql, list(params_seq)))
                self._executemany_calls += 1
                raise MSSQL.pymssql.Error("batch fail")

        cursor = ImportCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id\n1\n2\n", encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --truncate --on-error skip", ctx)

        executed_sql = [sql for sql, _ in cursor.executed]
        truncate_idx = executed_sql.index("TRUNCATE TABLE [dbo].[users]")
        first_insert_idx = executed_sql.index("INSERT INTO [dbo].[users] ([id]) VALUES (%s)")
        self.assertLess(truncate_idx, first_insert_idx)

    def test_import_truncate_skip_all_invalid_rows_still_truncates(self):
        # Every data row has more fields than the CSV header, so --on-error
        # skip discards all of them via per-row validation (never reaching
        # _flush_batch). --truncate must still run: row_num > 0 here, unlike
        # the row_num == 0 (empty-source) case already covered above.
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id\n1,extra\n2,extra\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --truncate --on-error skip", ctx)

        executed_sql = [sql for sql, _ in cursor.executed]
        self.assertIn("TRUNCATE TABLE [dbo].[users]", executed_sql)
        self.assertEqual(conn.commit_count, 1)
        self.assertIn("Truncated [dbo].[users]", stderr.getvalue())
        self.assertIn("2 row(s) skipped due to errors", stderr.getvalue())

    def test_import_truncate_skip_reports_retry_truncate_failure_cleanly(self):
        class ImportCursor(FakeCursor):
            def execute(self, sql, params=()):
                self.executed.append((sql, params))
                if sql.startswith("TRUNCATE TABLE"):
                    raise MSSQL.pymssql.Error("truncate boom")

            def executemany(self, sql, params_seq):
                self.executed.append((sql, list(params_seq)))
                raise MSSQL.pymssql.Error("batch fail")

        cursor = ImportCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --truncate --on-error skip", ctx)

        self.assertIn("Aborted: Truncate failed: truncate boom", stderr.getvalue())
        self.assertEqual(conn.rollback_count, 2)

    def test_import_skip_rolls_back_failed_single_row_retry(self):
        class ImportCursor(FakeCursor):
            def executemany(self, sql, params_seq):
                self.executed.append((sql, list(params_seq)))
                raise MSSQL.pymssql.Error("batch fail")

            def execute(self, sql, params=()):
                self.executed.append((sql, params))
                if sql.startswith("INSERT") and params == ("bad",):
                    raise MSSQL.pymssql.Error("row fail")

        cursor = ImportCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id\nbad\n2\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --on-error skip", ctx)

        self.assertEqual(conn.rollback_count, 2)
        self.assertIn("Skipped row 1: row fail", stderr.getvalue())
        self.assertIn(("INSERT INTO [dbo].[users] ([id]) VALUES (%s)", ("2",)), cursor.executed)

    # ── error-io-paths: cleanup/rollback on interrupt and reopen failure ────

    def test_import_reports_clean_error_when_cursor_reopen_fails_after_batch_error(self):
        # After a batch error with --on-error skip, import_data recreates the
        # cursor to retry row-by-row. If that reopen itself fails (e.g. the
        # connection dropped), it must surface as a clean "Aborted: ..."
        # message via RuntimeError, not an unhandled pymssql.Error escaping
        # past import_data's own exception handling.
        class BatchErrorCursor(FakeCursor):
            def executemany(self, sql, params_seq):
                raise MSSQL.pymssql.Error("batch boom")

        class FlakyConn(FakeConn):
            def __init__(self, cursor):
                super().__init__(cursor)
                self.cursor_calls = 0

            def cursor(self):
                self.cursor_calls += 1
                if self.cursor_calls == 1:
                    return self._cursor
                raise MSSQL.pymssql.Error("connection dropped")

        cursor = BatchErrorCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FlakyConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "users.csv"
            csv_path.write_text("id\n1\n2\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --batch 10 --on-error skip", ctx)

        self.assertIn(
            "Aborted: Could not reopen cursor after batch error", stderr.getvalue()
        )

    def test_import_keyboard_interrupt_mid_batch_rolls_back(self):
        # A batch's executemany/commit is not wrapped in autocommit (pymssql
        # runs with autocommit off), so an interrupt between the two can
        # leave the batch inserted-but-uncommitted on the connection unless
        # it's explicitly rolled back before the interrupt propagates.
        class InterruptingCursor(FakeCursor):
            def executemany(self, sql, params_seq):
                raise KeyboardInterrupt()

        cursor = InterruptingCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "users.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()):
                with self.assertRaises(KeyboardInterrupt):
                    MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users", ctx)

        self.assertEqual(conn.rollback_count, 1)
        self.assertFalse(ctx["transaction_open"])

    def test_import_keyboard_interrupt_mid_row_retry_rolls_back(self):
        # After a whole-batch executemany fails, --on-error skip retries the
        # batch row-by-row. Each row's execute()/commit() pair has the same
        # autocommit-off hazard as the whole-batch attempt above, so an
        # interrupt partway through the retry loop must roll back too instead
        # of leaving that row's INSERT dangling on the connection.
        class RetryInterruptCursor(FakeCursor):
            def __init__(self, states):
                super().__init__(states)
                self.insert_calls = 0

            def executemany(self, sql, params_seq):
                raise MSSQL.pymssql.Error("batch boom")

            def execute(self, sql, params=()):
                super().execute(sql, params)
                if sql.strip().upper().startswith("INSERT"):
                    self.insert_calls += 1
                    if self.insert_calls == 2:
                        raise KeyboardInterrupt()

        cursor = RetryInterruptCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "users.csv"
            csv_path.write_text("id\n1\n2\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()):
                with self.assertRaises(KeyboardInterrupt):
                    MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --batch 2 --on-error skip", ctx)

        # rollback #1: the failed whole-batch executemany.
        # rollback #2: the interrupted row (id=2) mid-retry.
        self.assertEqual(conn.rollback_count, 2)
        self.assertEqual(conn.commit_count, 1)  # only row id=1 committed
        self.assertFalse(ctx["transaction_open"])
        self.assertEqual(ctx["transaction_depth"], 0)

    def test_import_json_columns_remap_by_key(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                        ("name", "nvarchar", "YES"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = Path(tmpdir) / "users.json"
            json_path.write_text('[{"name":"Alice","id":1}]', encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(json_path)} dbo.users --columns id,name", ctx)

        self.assertEqual(cursor.executed[1][1], [(1, "Alice")])

    def test_import_json_rejects_missing_required_keys(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                        ("name", "nvarchar", "YES"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = Path(tmpdir) / "users.json"
            json_path.write_text('[{"id":1,"name":"Alice"},{"id":2}]', encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(json_path)} dbo.users --format json", ctx)

        self.assertEqual(len(cursor.executed), 1)
        self.assertIn("missing key(s) in JSON record", stderr.getvalue())

    def test_import_csv_columns_remap_by_header_name(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                        ("name", "nvarchar", "YES"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "users.csv"
            csv_path.write_text("name,id\nAlice,1\n", encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --columns id,name", ctx)

        self.assertEqual(
            cursor.executed[1],
            ("INSERT INTO [dbo].[users] ([id], [name]) VALUES (%s, %s)", [("1", "Alice")]),
        )

    def test_import_csv_columns_accepts_subset_of_wider_header(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                        ("name", "nvarchar", "YES"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "users.csv"
            csv_path.write_text("name,id,ignored\nAlice,1,x\n", encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --columns id,name", ctx)

        self.assertEqual(cursor.executed[1][1], [("1", "Alice")])

    def test_import_csv_columns_reports_missing_header_column(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                        ("name", "nvarchar", "YES"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "users.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --columns id,name", ctx)

        self.assertEqual(len(cursor.executed), 1)
        self.assertEqual(conn.commit_count, 0)
        self.assertIn("column(s) not found in CSV header", stderr.getvalue())

    def test_import_csv_rejects_extra_fields_beyond_header(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                        ("name", "nvarchar", "YES"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "users.csv"
            csv_path.write_text("id,name\n1,Alice,extra\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users", ctx)

        self.assertEqual(len(cursor.executed), 1)
        self.assertEqual(conn.commit_count, 0)
        self.assertIn("expected 2 columns from CSV header, got 3", stderr.getvalue())

    def test_import_csv_rejects_short_rows_against_header(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                        ("name", "nvarchar", "YES"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "users.csv"
            csv_path.write_text("id,name\n1\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users", ctx)

        self.assertEqual(len(cursor.executed), 1)
        self.assertEqual(conn.commit_count, 0)
        self.assertIn("expected 2 columns from CSV header, got 1", stderr.getvalue())

    def test_import_csv_rejects_duplicate_header_columns(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                        ("name", "nvarchar", "YES"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "users.csv"
            csv_path.write_text("id,name,id\n1,Alice,2\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users", ctx)

        self.assertEqual(len(cursor.executed), 1)
        self.assertEqual(conn.commit_count, 0)
        self.assertIn("CSV header contains duplicate column(s)", stderr.getvalue())

    def test_import_reports_input_validation_errors_as_read_errors(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "empty.csv"
            csv_path.write_text("", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users", ctx)

        self.assertIn("Error reading", stderr.getvalue())
        self.assertIn("CSV file is empty", stderr.getvalue())
        self.assertNotIn("Error opening", stderr.getvalue())

    def test_import_closes_streaming_input_on_validation_error(self):
        class ClosableRows:
            def __init__(self):
                self.closed = False

            def __iter__(self):
                return self

            def __next__(self):
                raise AssertionError("validation should fail before reading rows")

            def close(self):
                self.closed = True

        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}
        rows = ClosableRows()

        with mock.patch.object(MSSQL, "read_csv_data", return_value=(rows, ["name"])):
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data("rows.csv dbo.users --columns id --format csv", ctx)

        self.assertTrue(rows.closed)
        self.assertIn("column(s) not found in CSV header", stderr.getvalue())
        self.assertEqual(len(cursor.executed), 1)

    def test_import_metadata_query_error_is_reported_cleanly(self):
        class MetadataErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                self.executed.append((sql, params))
                raise MSSQL.pymssql.Error("metadata boom")

        cursor = MetadataErrorCursor()
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "users.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users", ctx)

        self.assertIn("Error reading table metadata: metadata boom", stderr.getvalue())

    def test_import_jsonl_format_override_ignores_file_suffix(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                        ("name", "nvarchar", "YES"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = Path(tmpdir) / "users.data"
            json_path.write_text('{"id":1,"name":"Alice"}\n', encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(json_path)} dbo.users --format jsonl", ctx)

        self.assertEqual(cursor.executed[1][1], [(1, "Alice")])

    def test_import_jsonl_skip_uses_first_imported_row_for_columns(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            jsonl_path = Path(tmpdir) / "users.jsonl"
            jsonl_path.write_text('{"bad":0}\n{"id":1}\n', encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(jsonl_path)} dbo.users --format jsonl --skip 1", ctx)

        self.assertEqual(cursor.executed[1][1], [(1,)])
        self.assertEqual(conn.commit_count, 1)

    def test_import_json_skip_uses_first_imported_row_for_columns(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = Path(tmpdir) / "users.json"
            json_path.write_text('[{"bad":0},{"id":1}]', encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(json_path)} dbo.users --format json --skip 1", ctx)

        self.assertEqual(cursor.executed[1][1], [(1,)])
        self.assertEqual(conn.commit_count, 1)

    def test_import_jsonl_skip_all_rows_still_truncates(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            jsonl_path = Path(tmpdir) / "users.jsonl"
            jsonl_path.write_text('{"id":1}\n', encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(jsonl_path)} dbo.users --format jsonl --skip 1 --truncate", ctx)

        self.assertIn("TRUNCATE TABLE [dbo].[users]", cursor.executed[1][0])
        self.assertEqual(conn.commit_count, 1)

    def test_import_json_skip_all_rows_still_truncates(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = Path(tmpdir) / "users.json"
            json_path.write_text('[{"id":1}]', encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(json_path)} dbo.users --format json --skip 1 --truncate", ctx)

        self.assertIn("TRUNCATE TABLE [dbo].[users]", cursor.executed[1][0])
        self.assertEqual(conn.commit_count, 1)

    def test_import_jsonl_reports_invalid_record_cleanly(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                        ("name", "nvarchar", "YES"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            jsonl_path = Path(tmpdir) / "users.jsonl"
            jsonl_path.write_text('{"id":1,"name":"Alice"}\n{"id":\n', encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(jsonl_path)} dbo.users --format jsonl", ctx)

        self.assertEqual(conn.rollback_count, 1)
        self.assertIn("invalid JSON", stderr.getvalue())

    def test_import_jsonl_reports_invalid_first_record_as_read_error(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            jsonl_path = Path(tmpdir) / "users.jsonl"
            jsonl_path.write_text('{"id":\n', encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(jsonl_path)} dbo.users --format jsonl", ctx)

        self.assertEqual(len(cursor.executed), 1)
        self.assertIn("Error reading", stderr.getvalue())
        self.assertIn("invalid JSON", stderr.getvalue())
        self.assertNotIn("Error opening", stderr.getvalue())

    def test_import_json_format_override_ignores_jsonl_suffix(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                        ("name", "nvarchar", "YES"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = Path(tmpdir) / "users.jsonl"
            json_path.write_text('[{"id":1,"name":"Alice"}]', encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(json_path)} dbo.users --format json", ctx)

        self.assertEqual(cursor.executed[1][1], [(1, "Alice")])

    def test_run_dot_command_reports_query_errors_cleanly(self):
        class QueryErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise MSSQL.pymssql.Error("dot boom")

        cursor = QueryErrorCursor()
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with mock.patch.object(MSSQL, "print_results") as print_results:
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                handled = MSSQL.run_dot_command(".databases", ctx)

        self.assertTrue(handled)
        print_results.assert_not_called()
        self.assertIn("Query error: dot boom", stderr.getvalue())
        self.assertEqual(cursor.close_count, 1)

    def test_export_csv_append_skips_duplicate_header_on_nonempty_file(self):
        class ExportCursor(FakeCursor):
            def __init__(self):
                super().__init__([{"description": [("id",), ("name",)], "rows": []}])
                self.fetchmany_calls = 0

            def fetchmany(self, size):
                self.fetchmany_calls += 1
                if self.fetchmany_calls == 1:
                    return [(1, "Alice")]
                return []

        conn = FakeConn(ExportCursor())
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "out.csv"
            csv_path.write_text("id,name\n0,Bob\n", encoding="utf-8")
            MSSQL.export_data(f"dbo.users {quote_dot_arg(csv_path)} --append --format csv", ctx)
            self.assertEqual(csv_path.read_text(encoding="utf-8"), "id,name\n0,Bob\n1,Alice\n")

    def test_concurrent_append_waits_for_failed_export_rollback(self):
        child_code = r'''
import errno, sys, time
from pathlib import Path
import test_mssql as t
m = t.MSSQL
role, directory = sys.argv[1:]
root = Path(directory)
original_lock = m._try_file_lock
def attempt(handle):
    try:
        original_lock(handle)
    except OSError as error:
        if error.errno in (errno.EACCES, errno.EAGAIN, errno.EBUSY):
            (root / 'blocked').touch()
        raise
if role == 'ok':
    m._try_file_lock = attempt
class Cursor(t.FakeCursor):
    def __init__(self):
        super().__init__([{'description': [('id',)]}])
        self.sent = False
    def execute(self, sql, params=()):
        (root / (role + '-queried')).touch()
    def fetchmany(self, size):
        if role == 'fail':
            deadline = time.monotonic() + 10
            while not (root / 'release').exists():
                if time.monotonic() >= deadline:
                    raise RuntimeError('test release timed out')
                time.sleep(0.01)
            raise t.FakePymssqlError('read failed')
        if self.sent:
            return []
        self.sent = True
        return [(42,)]
m.export_data('t ' + t.quote_dot_arg(root / 'out.csv') + ' --append', {'conn': t.FakeConn(Cursor())})
'''
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            target = root / "out.csv"
            target.write_text("id\n0\n", encoding="utf-8")
            children = []
            def launch(role):
                child = subprocess.Popen([sys.executable, "-c", child_code, role, tmpdir],
                                         cwd=Path(__file__).parent, stdout=subprocess.PIPE,
                                         stderr=subprocess.PIPE, text=True)
                children.append(child)
                return child
            def wait_for(name, child):
                deadline = time.monotonic() + 5
                while not (root / name).exists():
                    if child.poll() is not None or time.monotonic() >= deadline:
                        self.fail(f"Child failed to reach {name}; exit={child.poll()}")
                    time.sleep(0.01)
            try:
                failing = launch("fail")
                wait_for("fail-queried", failing)
                succeeding = launch("ok")
                wait_for("blocked", succeeding)
                self.assertFalse((root / "ok-queried").exists())
                (root / "release").touch()
                for child in children:
                    _, stderr = child.communicate(timeout=5)
                    self.assertEqual(child.returncode, 0, stderr)
                self.assertEqual(target.read_text(encoding="utf-8"), "id\n0\n42\n")
            finally:
                for child in children:
                    if child.poll() is None:
                        child.kill()
                    child.wait(timeout=5)
                    child.stdout.close()
                    child.stderr.close()

    def test_export_lock_timeout_and_interrupt_release_handles(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "out.csv"
            with mock.patch.object(MSSQL, "EXPORT_LOCK_TIMEOUT", 0), \
                 mock.patch.object(MSSQL, "_try_file_lock", side_effect=OSError(errno.EAGAIN, "busy")):
                with self.assertRaisesRegex(OSError, "Export target is locked"):
                    with MSSQL._export_file_lock(path):
                        self.fail("busy lock was acquired")
            with self.assertRaises(KeyboardInterrupt):
                with MSSQL._export_file_lock(path):
                    raise KeyboardInterrupt()
            with MSSQL._export_file_lock(path):
                pass

    def test_export_lock_windows_backend_locks_first_byte(self):
        handle = mock.Mock()
        native = types.SimpleNamespace(LK_NBLCK=99, locking=mock.Mock())
        with mock.patch.object(sys, "platform", "win32"), mock.patch.dict(sys.modules, {"msvcrt": native}):
            MSSQL._try_file_lock(handle)
        handle.seek.assert_called_once_with(0)
        native.locking.assert_called_once_with(handle.fileno.return_value, 99, 1)

    def test_spreadsheet_safe_csv_preserves_numbers_and_escapes_text_and_headers(self):
        values = ["=1+1", "+1+1", "-1+1", "@SUM(1)", "\t=1", " \r\n+1", "\ufeff \t=1", "plain", -7, decimal.Decimal("-1.2"), None]
        headers = ["=header"] + [f"c{i}" for i in range(len(values) - 1)]
        expected = ["'=1+1", "'+1+1", "'-1+1", "'@SUM(1)", "'\t=1", "' \r\n+1", "'\ufeff \t=1", "plain", "-7", "-1.2", ""]
        for streamed in (False, True):
            with self.subTest(streamed=streamed):
                out = io.StringIO(newline="")
                ctx = {"output": out, "mode": "csv", "rowcount": False, "spreadsheet_safe": True}
                if streamed:
                    cursor = FakeCursor()
                    cursor.fetchmany = mock.Mock(side_effect=[[values], []])
                    MSSQL.print_results_stream(cursor, headers, ctx)
                else:
                    MSSQL.print_results([values], headers, ctx)
                parsed = list(csv.reader(io.StringIO(out.getvalue(), newline="")))
                self.assertEqual(parsed, [["'=header"] + headers[1:], expected])
        raw = list(csv.reader(io.StringIO(MSSQL.format_csv([values], headers), newline="")))
        self.assertEqual(raw[0], headers)
        self.assertEqual(raw[1][:4], values[:4])

    def test_export_spreadsheet_safe_option_and_global_setting(self):
        for global_setting in (False, True):
            with self.subTest(global_setting=global_setting), tempfile.TemporaryDirectory() as tmpdir:
                cursor = FakeCursor([{"description": [("+label",)]}])
                cursor.fetchmany = mock.Mock(side_effect=[[(None,), ("=1+1",), (-1,)], []])
                path = Path(tmpdir) / "out.csv"
                ctx = {"conn": FakeConn(cursor), "spreadsheet_safe": global_setting}
                option = "" if global_setting else " --spreadsheet-safe"
                with mock.patch("sys.stderr", new=io.StringIO()):
                    MSSQL.export_data(f"t {quote_dot_arg(path)} --null-as '=null'" + option, ctx)
                with path.open(newline="", encoding="utf-8") as source:
                    self.assertEqual(list(csv.reader(source)), [["'+label"], ["'=null"], ["'=1+1"], ["-1"]])
        cursor = FakeCursor()
        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.export_data("t out.json --spreadsheet-safe", {"conn": FakeConn(cursor)})
        self.assertIn("requires CSV output", stderr.getvalue())
        self.assertEqual(cursor.executed, [])

    def test_main_records_spreadsheet_safe_setting(self):
        with mock.patch("sys.argv", ["mssql.py", "-c", "SELECT 1", "--mode", "csv", "--spreadsheet-safe"]), \
             mock.patch.object(MSSQL, "build_connection", return_value=(FakeConn(), "test", FAKE_DRIVER)), \
             mock.patch.object(MSSQL, "execute_sql", return_value=True) as execute:
            MSSQL.main()
        self.assertTrue(execute.call_args.args[1]["spreadsheet_safe"])

    def test_export_append_restores_original_bytes_after_final_flush_error(self):
        class FailingRawFile(io.FileIO):
            def write(self, data):
                super().write(data[:max(1, len(data) // 2)])
                raise OSError("disk full during final flush")

        class ExportCursor(FakeCursor):
            def __init__(self):
                super().__init__([{"description": [("name",)]}])
                self.chunks = [[("new row",)]]

            def fetchmany(self, size):
                return self.chunks.pop(0) if self.chunks else []

        real_open = open
        for fmt in ("csv", "jsonl"):
            for restore_fails in (False, True):
                with self.subTest(fmt=fmt, restore_fails=restore_fails), \
                     tempfile.TemporaryDirectory() as tmpdir:
                    path = Path(tmpdir) / ("rows." + fmt)
                    original = ("name\r\né雪\r\n" if fmt == "csv" else
                                '{"name":"é雪"}\n').encode("utf-8")
                    path.write_bytes(original)
                    writers = []

                    def open_export(file, mode="r", **kwargs):
                        if file == str(path) and mode == "a":
                            writer = io.TextIOWrapper(
                                io.BufferedWriter(FailingRawFile(file, "ab")),
                                **kwargs,
                            )
                            writers.append(writer)
                            return writer
                        return real_open(file, mode, **kwargs)

                    cursor = ExportCursor()
                    truncate = OSError("cannot restore file") if restore_fails else os.truncate
                    with mock.patch("builtins.open", side_effect=open_export), \
                         mock.patch.object(MSSQL.os, "truncate", side_effect=truncate), \
                         mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                        MSSQL.export_data(f"t {quote_dot_arg(path)} --append",
                                          {"conn": FakeConn(cursor)})

                    self.assertTrue(all(writer.closed for writer in writers))
                    self.assertEqual(cursor.close_count, 1)
                    self.assertIn("Export error closing", stderr.getvalue())
                    self.assertNotIn("Exported", stderr.getvalue())
                    if restore_fails:
                        self.assertIn("cannot restore file", stderr.getvalue())
                    else:
                        self.assertEqual(path.read_bytes(), original)

    def test_format_csv_preserves_trailing_spaces_in_last_field(self):
        self.assertEqual(MSSQL.format_csv([("Alice ",)], ["name"]), "name\r\nAlice ")

    def test_format_csv_hex_encodes_bytes(self):
        # Bytes must not fall back to Python's repr() (e.g. "b'\x01\x02'"),
        # which is not valid CSV data and cannot be re-imported.
        self.assertEqual(
            MSSQL.format_csv([(b"\x01\x02",)], ["data"]),
            "data\r\n0x0102",
        )

    def test_format_json_hex_encodes_bytes_and_maps_nonfinite_floats_to_null(self):
        result = MSSQL.json.loads(
            MSSQL.format_json(
                [(b"\x01\x02", float("nan"), float("inf"))],
                ["data", "n", "i"],
            )
        )
        self.assertEqual(result, [{"data": "0x0102", "n": None, "i": None}])

    def test_export_rejects_invalid_chunk_and_delimiter_before_query(self):
        conn = FakeConn()
        ctx = {"conn": conn}

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.export_data("dbo.users out.csv --chunk 0 --format csv", ctx)
        self.assertIn("--chunk must be greater than 0", stderr.getvalue())

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.export_data("dbo.users out.csv --delimiter :: --format csv", ctx)
        self.assertIn("--delimiter must be exactly one character", stderr.getvalue())

        self.assertEqual(conn.cursor().executed, [])

    def test_export_opens_output_before_executing_query(self):
        cursor = FakeCursor([{"description": [("id",)], "rows": [(1,)]}])
        conn = FakeConn(cursor)
        ctx = {"conn": conn}

        with mock.patch("builtins.open", side_effect=OSError("nope")):
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.export_data("dbo.users /bad/path.csv --format csv", ctx)

        self.assertEqual(cursor.executed, [])
        self.assertIn("Error opening '/bad/path.csv':", stderr.getvalue())

    def test_export_rejects_dash_table_without_query(self):
        conn = FakeConn()
        ctx = {"conn": conn}

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.export_data("- out.csv --format csv", ctx)

        self.assertIn("use - only with --query SQL", stderr.getvalue())

    def test_export_table_mode_quotes_columns(self):
        cursor = FakeCursor([{"description": [("id",), ("weird]name",)], "rows": []}])
        conn = FakeConn(cursor)
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "out.csv"
            MSSQL.export_data(
                f"dbo.users {quote_dot_arg(csv_path)} --format csv "
                "--columns id,weird]name --where \"id > 0\" --order-by id",
                ctx,
            )

        self.assertEqual(
            cursor.executed[0][0],
            "SELECT [id], [weird]]name] FROM [dbo].[users] WHERE id > 0 ORDER BY id",
        )

    def test_export_rejects_stacked_table_fragments_before_query(self):
        cursor = FakeCursor([{"description": [("id",)], "rows": []}])
        conn = FakeConn(cursor)
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "out.csv"
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.export_data(
                    f"dbo.users {quote_dot_arg(csv_path)} --format csv --where \"1=1; DROP TABLE users\"",
                    ctx,
                )

            self.assertFalse(csv_path.exists())

        self.assertEqual(cursor.executed, [])
        self.assertIn("--where must not contain statement separators", stderr.getvalue())

    def test_export_rejects_non_select_and_stacked_query_before_execution(self):
        cursor = FakeCursor([{"description": [("id",)], "rows": []}])
        conn = FakeConn(cursor)
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "out.csv"
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.export_data(
                    f"- {quote_dot_arg(csv_path)} --format csv --query \"DELETE FROM dbo.users\"",
                    ctx,
                )
            self.assertFalse(csv_path.exists())
            self.assertIn("--query must be a read-only SELECT statement", stderr.getvalue())

            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.export_data(
                    f"- {quote_dot_arg(csv_path)} --format csv --query \"SELECT * FROM dbo.users; DROP TABLE dbo.users\"",
                    ctx,
                )
            self.assertFalse(csv_path.exists())
            self.assertIn("--query must contain a single SELECT statement", stderr.getvalue())

        self.assertEqual(cursor.executed, [])

    def test_export_rejects_select_into_query_before_execution(self):
        cursor = FakeCursor([{"description": [("id",)], "rows": []}])
        conn = FakeConn(cursor)
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "out.csv"
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.export_data(
                    f"- {quote_dot_arg(csv_path)} --format csv --query "
                    "\"WITH c AS (SELECT id FROM dbo.users) SELECT id INTO dbo.copy FROM c\"",
                    ctx,
                )

            self.assertFalse(csv_path.exists())

        self.assertEqual(cursor.executed, [])
        self.assertIn("--query must be a read-only SELECT statement", stderr.getvalue())

    def test_export_json_failure_truncates_partial_file(self):
        class ExportCursor(FakeCursor):
            def __init__(self):
                super().__init__([{"description": [("id",)], "rows": []}])
                self.fetchmany_calls = 0

            def fetchmany(self, size):
                self.fetchmany_calls += 1
                if self.fetchmany_calls == 1:
                    return [(1,)]
                raise MSSQL.pymssql.Error("stream boom")

        conn = FakeConn(ExportCursor())
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = Path(tmpdir) / "out.json"
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.export_data(f"dbo.users {quote_dot_arg(json_path)} --format json", ctx)

            self.assertFalse(json_path.exists())
            self.assertIn("Export error after 1 rows: stream boom", stderr.getvalue())

    def test_export_csv_hex_encodes_bytes_column(self):
        class ExportCursor(FakeCursor):
            def __init__(self):
                super().__init__([{"description": [("data",)], "rows": []}])
                self.fetchmany_calls = 0

            def fetchmany(self, size):
                self.fetchmany_calls += 1
                if self.fetchmany_calls == 1:
                    return [(b"\x01\x02",)]
                return []

        conn = FakeConn(ExportCursor())
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "out.csv"
            MSSQL.export_data(f"dbo.users {quote_dot_arg(csv_path)} --format csv", ctx)
            self.assertEqual(csv_path.read_text(encoding="utf-8"), "data\n0x0102\n")

    def test_export_json_hex_encodes_bytes_and_maps_nonfinite_floats_to_null(self):
        class ExportCursor(FakeCursor):
            def __init__(self):
                super().__init__([{"description": [("data",), ("n",)], "rows": []}])
                self.fetchmany_calls = 0

            def fetchmany(self, size):
                self.fetchmany_calls += 1
                if self.fetchmany_calls == 1:
                    return [(b"\x01\x02", float("nan"))]
                return []

        conn = FakeConn(ExportCursor())
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = Path(tmpdir) / "out.json"
            MSSQL.export_data(f"dbo.users {quote_dot_arg(json_path)} --format json", ctx)
            rows = MSSQL.json.loads(json_path.read_text(encoding="utf-8"))

        self.assertEqual(rows, [{"data": "0x0102", "n": None}])

    def test_export_jsonl_hex_encodes_bytes_and_maps_nonfinite_floats_to_null(self):
        class ExportCursor(FakeCursor):
            def __init__(self):
                super().__init__([{"description": [("data",), ("n",)], "rows": []}])
                self.fetchmany_calls = 0

            def fetchmany(self, size):
                self.fetchmany_calls += 1
                if self.fetchmany_calls == 1:
                    return [(b"\x01\x02", float("inf"))]
                return []

        conn = FakeConn(ExportCursor())
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            jsonl_path = Path(tmpdir) / "out.jsonl"
            MSSQL.export_data(f"dbo.users {quote_dot_arg(jsonl_path)} --format jsonl", ctx)
            lines = jsonl_path.read_text(encoding="utf-8").splitlines()

        self.assertEqual(len(lines), 1)
        self.assertEqual(MSSQL.json.loads(lines[0]), {"data": "0x0102", "n": None})

    def test_export_overwrite_query_error_preserves_existing_file(self):
        class QueryErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                self.executed.append((sql, params))
                raise MSSQL.pymssql.Error("query boom")

        conn = FakeConn(QueryErrorCursor())
        cursor = conn.cursor()
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "out.csv"
            csv_path.write_text("old\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.export_data(f"dbo.users {quote_dot_arg(csv_path)} --format csv", ctx)

            self.assertEqual(csv_path.read_text(encoding="utf-8"), "old\n")
            self.assertIn("Query error: query boom", stderr.getvalue())
            self.assertEqual(cursor.close_count, 1)

    # ── error-io-paths: cleanup on interrupt (not just pymssql.Error) ───────

    def test_export_keyboard_interrupt_during_query_cleans_up_temp_file(self):
        # Interrupted while the query is still running server-side, before
        # any row has been fetched. The overwrite-mode temp file (already
        # opened before the query runs) must not be left orphaned on disk.
        class InterruptCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise KeyboardInterrupt()

        conn = FakeConn(InterruptCursor())
        cursor = conn.cursor()
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "out.csv"
            with self.assertRaises(KeyboardInterrupt):
                MSSQL.export_data(f"dbo.users {quote_dot_arg(csv_path)} --format csv", ctx)

            self.assertEqual(export_files(tmpdir), [])
        self.assertEqual(cursor.close_count, 1)

    def test_export_keyboard_interrupt_during_query_preserves_append_target(self):
        class InterruptCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise KeyboardInterrupt()

        conn = FakeConn(InterruptCursor())
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "out.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            with self.assertRaises(KeyboardInterrupt):
                MSSQL.export_data(f"dbo.users {quote_dot_arg(csv_path)} --format csv --append", ctx)

            self.assertEqual(csv_path.read_text(encoding="utf-8"), "id\n1\n")

    def test_export_append_keyboard_interrupt_mid_stream_truncates_partial_write(self):
        # A --append export interrupted mid-stream must not leave a partial
        # record appended to the existing file (only pymssql.Error/OSError
        # were rolled back here before; KeyboardInterrupt was not).
        class InterruptingCursor(FakeCursor):
            def __init__(self):
                super().__init__([{"description": [("id",)], "rows": []}])
                self.calls = 0

            def fetchmany(self, size):
                self.calls += 1
                if self.calls == 1:
                    return [(1,)]
                raise KeyboardInterrupt()

        conn = FakeConn(InterruptingCursor())
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "out.csv"
            csv_path.write_text("id\n0\n", encoding="utf-8")
            with self.assertRaises(KeyboardInterrupt):
                MSSQL.export_data(f"dbo.users {quote_dot_arg(csv_path)} --format csv --append", ctx)

            self.assertEqual(csv_path.read_text(encoding="utf-8"), "id\n0\n")

    def test_output_open_failure_preserves_existing_output_handle(self):
        existing = io.StringIO()
        ctx = {"conn": FakeConn(), "output": existing}

        with mock.patch("builtins.open", side_effect=OSError("nope")):
            handled = MSSQL.run_dot_command(".output /bad/path.txt", ctx)

        self.assertTrue(handled)
        self.assertIs(ctx["output"], existing)
        existing.write("still open")
        self.assertEqual(existing.getvalue(), "still open")

    def test_output_switch_to_file_reports_previous_close_error(self):
        # close() is where a buffered writer's final flush surfaces failures
        # (disk full, dropped network share). Silently swallowing it would
        # leave the user believing the previous output file is complete.
        class FailCloseFile(io.StringIO):
            def close(self):
                raise OSError("disk full")

        prev = FailCloseFile()
        ctx = {"conn": FakeConn(), "output": prev}

        with tempfile.TemporaryDirectory() as tmpdir:
            new_path = Path(tmpdir) / "out.csv"
            try:
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    handled = MSSQL.run_dot_command(f".output {quote_dot_arg(new_path)}", ctx)
                self.assertIsNot(ctx["output"], prev)
            finally:
                if ctx["output"] is not prev:
                    ctx["output"].close()

        self.assertTrue(handled)
        self.assertIn(
            "Warning: error closing previous output: disk full", stderr.getvalue()
        )
        # The switch itself still succeeds despite the close() failure.
        self.assertIsNot(ctx["output"], prev)
        self.assertTrue(ctx["output"].closed)

    def test_output_switch_to_stdout_reports_previous_close_error(self):
        class FailCloseFile(io.StringIO):
            def close(self):
                raise OSError("disk full")

        prev = FailCloseFile()
        ctx = {"conn": FakeConn(), "output": prev}

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            handled = MSSQL.run_dot_command(".output -", ctx)

        self.assertTrue(handled)
        self.assertIn(
            "Warning: error closing previous output: disk full", stderr.getvalue()
        )
        self.assertIs(ctx["output"], sys.stdout)

    def test_output_parse_and_open_errors_go_to_stderr(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.run_dot_command('.output "unterminated', ctx)
        self.assertIn(".output parse error", stderr.getvalue())

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            with mock.patch("builtins.open", side_effect=OSError("nope")):
                MSSQL.run_dot_command(".output /bad/path.txt", ctx)
        self.assertIn("Error opening '/bad/path.txt': nope", stderr.getvalue())

    def test_split_batches_ignores_go_inside_string_literal(self):
        sql = "PRINT 'first line\nGO\nlast line';\nGO\nSELECT 1;"
        self.assertEqual(
            MSSQL.split_batches(sql),
            ["PRINT 'first line\nGO\nlast line';", "SELECT 1;"],
        )

    def test_split_batches_ignores_go_inside_double_quotes(self):
        sql = 'SELECT "first line\nGO\nlast line";\nGO\nSELECT 1;'
        self.assertEqual(
            MSSQL.split_batches(sql),
            ['SELECT "first line\nGO\nlast line";', "SELECT 1;"],
        )

    def test_split_batches_ignores_go_inside_block_comment(self):
        sql = "/* comment\nGO\n*/\nSELECT 1;\nGO\nSELECT 2;"
        self.assertEqual(
            MSSQL.split_batches(sql),
            ["/* comment\nGO\n*/\nSELECT 1;", "SELECT 2;"],
        )

    def test_split_batches_ignores_go_inside_nested_block_comment(self):
        sql = "/* outer\n/* inner */\nGO\n*/\nSELECT 1;\nGO\nSELECT 2;"
        self.assertEqual(
            MSSQL.split_batches(sql),
            ["/* outer\n/* inner */\nGO\n*/\nSELECT 1;", "SELECT 2;"],
        )

    def test_split_batches_preserves_line_breaks_inside_literals(self):
        # str.splitlines() would turn CR, CRLF, U+2028, VT, FF, NEL and \x1c
        # inside the literal into LF and silently change stored data.
        text = "a\r\nb\rc\u2028d\x0be\x0cf\x85g\x1ch"
        sql = f"INSERT t VALUES (N'{text}')\r\nGO\r\nSELECT 1\rGO\rSELECT 2"
        self.assertEqual(
            MSSQL.split_batches(sql),
            [f"INSERT t VALUES (N'{text}')", "SELECT 1", "SELECT 2"],
        )

    def test_split_batches_keeps_original_line_endings_between_lines(self):
        self.assertEqual(MSSQL.split_batches("SELECT 1,\r\n2\nGO\n"), ["SELECT 1,\r\n2"])
        self.assertEqual(MSSQL._sql_lines("a\u2028b\r\nc\rd"), ["a\u2028b", "c", "d"])

    def test_sql_literal_preserves_backslash_before_line_break(self):
        # T-SQL drops "\"+LF and "\"+CRLF (and the "\" of "\"+CR) as a line
        # continuation; doubling leaves exactly the original characters.
        self.assertEqual(MSSQL.sql_literal("C:\\dir\\\nx"), "N'C:\\dir\\\\\n\nx'")
        self.assertEqual(MSSQL.sql_literal("a\\\r\nb"), "N'a\\\\\r\n\r\nb'")
        self.assertEqual(MSSQL.sql_literal("a\\\rb"), "N'a\\\\\rb'")
        self.assertEqual(MSSQL.sql_literal("a\\b\n"), "N'a\\b\n'")
        self.assertEqual(MSSQL.sql_literal("a\\\nb", "mysql"), "'a\\\\\nb'")

    def test_sql_literal_replaces_nul_without_raw_nul_in_sql(self):
        literal = MSSQL.sql_literal("a\x00b\ue000\x00")
        self.assertNotIn("\x00", literal)
        self.assertEqual(
            literal,
            "REPLACE(CAST(N'a\ue001b\ue000\ue001' AS nvarchar(max)) COLLATE Latin1_General_BIN2, "
            "NCHAR(57345), NCHAR(0))",
        )

    def test_sql_literal_zero_pads_years_before_1000(self):
        # strftime("%Y") gives "1" on glibc and SQL Server reads '1-01-01' as 2001.
        self.assertEqual(
            MSSQL.sql_literal(datetime.datetime(1, 1, 1, 0, 0, 0, 123000)),
            "'0001-01-01 00:00:00.123'",
        )
        self.assertEqual(MSSQL.sql_literal(datetime.datetime(99, 12, 19, 1, 2, 3)), "'0099-12-19 01:02:03.000'")
        self.assertEqual(
            MSSQL.sql_literal(datetime.datetime(2020, 5, 6, 7, 8, 9, 10000), "mysql"),
            "'2020-05-06 07:08:09.010'",
        )
        offset = datetime.timezone(datetime.timedelta(hours=-8))
        self.assertEqual(
            MSSQL.sql_literal(datetime.datetime(1, 1, 1, 0, 0, 0, 123000, tzinfo=offset)),
            "'0001-01-01T00:00:00.123-08:00'",
        )

    def test_sql_literal_microseconds_keeps_sub_millisecond_digits(self):
        value = datetime.datetime(2020, 5, 6, 7, 8, 9, 123456)
        offset = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
        self.assertEqual(MSSQL.sql_literal(value), "'2020-05-06 07:08:09.123'")
        self.assertEqual(MSSQL.sql_literal(value, "mssql", "microseconds"), "'2020-05-06 07:08:09.123456'")
        self.assertEqual(MSSQL.sql_literal(value, "mysql", "microseconds"), "'2020-05-06 07:08:09.123456'")
        self.assertEqual(
            MSSQL.sql_literal(value.replace(tzinfo=offset), "mssql", "microseconds"),
            "'2020-05-06T07:08:09.123456+05:30'",
        )
        # Millisecond-aligned values (all legacy datetime values) stay at 3
        # digits: SQL Server's datetime rejects '...00.003000'.
        self.assertEqual(
            MSSQL.sql_literal(datetime.datetime(1, 1, 1, 0, 0, 0, 3000), "mssql", "microseconds"),
            "'0001-01-01 00:00:00.003'",
        )

    def test_insert_microseconds_ctx_applies_to_buffered_and_streamed_output(self):
        value = datetime.datetime(2020, 5, 6, 7, 8, 9, 123456)
        for flag, expected in ((False, "'2020-05-06 07:08:09.123'"), (True, "'2020-05-06 07:08:09.123456'")):
            with self.subTest(insert_microseconds=flag):
                ctx = {"mode": "insert", "insert_table": "[t]", "rowcount": False,
                       "output": io.StringIO(), "insert_microseconds": flag}
                MSSQL.print_results([(value,)], ["d"], ctx)
                cursor = FakeCursor([{"description": [("d",)]}])
                cursor.fetchmany = lambda size, _rows=[[(value,)], []]: _rows.pop(0)
                MSSQL.print_results_stream(cursor, ["d"], ctx)
                self.assertEqual(ctx["output"].getvalue(), f"INSERT INTO [t] ([d]) VALUES ({expected});\n" * 2)

    def test_main_insert_microseconds_flag(self):
        value = datetime.datetime(2020, 5, 6, 7, 8, 9, 123456)
        for extra, expected in (([], "'2020-05-06 07:08:09.123'"),
                                (["--insert-microseconds"], "'2020-05-06 07:08:09.123456'")):
            with self.subTest(extra=extra):
                cursor = FakeCursor([{"description": [("d",)]}])
                cursor.fetchmany = lambda size, _rows=[[(value,)], []]: _rows.pop(0)
                argv = ["mssql.py", "-U", "sa", "-c", "SELECT d", "--mode", "insert",
                        "--insert-table", "dbo.t", *extra]
                with mock.patch.object(MSSQL.pymssql, "connect", return_value=FakeConn(cursor)), \
                     mock.patch("sys.argv", argv), \
                     mock.patch("sys.stdout", new=io.StringIO()) as stdout, \
                     mock.patch("sys.stderr", new=io.StringIO()):
                    MSSQL.main()
                self.assertIn(f"VALUES ({expected});", stdout.getvalue())

    def test_interactive_loop_ignores_go_inside_string_literal(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}
        lines = iter(["PRINT 'first line", "GO", "last line';"])

        with mock.patch("builtins.input", side_effect=lambda prompt: next(lines)):
            with mock.patch.object(MSSQL, "execute_sql") as execute_sql:
                with self.assertRaises(StopIteration):
                    MSSQL.interactive_loop(ctx)

        execute_sql.assert_called_once_with("PRINT 'first line\nGO\nlast line';", ctx)

    def test_interactive_loop_does_not_terminate_on_semicolon_inside_string(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}
        lines = iter(["PRINT 'value;","still string';"])

        with mock.patch("builtins.input", side_effect=lambda prompt: next(lines)):
            with mock.patch.object(MSSQL, "execute_sql") as execute_sql:
                with self.assertRaises(StopIteration):
                    MSSQL.interactive_loop(ctx)

        execute_sql.assert_called_once_with("PRINT 'value;\nstill string';", ctx)

    def test_interactive_loop_keyboard_interrupt_resets_lexer_state(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}
        inputs = iter([KeyboardInterrupt(), "GO", EOFError()])

        def fake_input(prompt):
            value = next(inputs)
            if isinstance(value, BaseException):
                raise value
            return value

        with mock.patch("builtins.input", side_effect=fake_input):
            with mock.patch.object(MSSQL, "execute_sql") as execute_sql:
                MSSQL.interactive_loop(ctx)

        execute_sql.assert_not_called()

    def test_repl_large_statements_assemble_input_only_when_ready(self):
        for terminator in (";", "GO 2"):
            with self.subTest(terminator=terminator):
                body = ["SELECT 'first", "   ", "last' AS value"] + ["-- " + "x" * 97] * 1000
                lines = body + [terminator]
                ctx = {"conn": FakeConn(), "output": io.StringIO()}
                joins = 0
                def count_joins(frame, event, arg):
                    nonlocal joins
                    if (event == "c_call" and getattr(arg, "__name__", None) == "join"
                            and getattr(arg, "__self__", None) == "\n"):
                        joins += 1
                with mock.patch("builtins.input", side_effect=[" ", "\t"] + lines + [".mode csv", EOFError()]), \
                     mock.patch.object(MSSQL, "setup_readline"), \
                     mock.patch.object(MSSQL, "split_batches", side_effect=lambda sql, dialect: [sql]), \
                     mock.patch.object(MSSQL, "execute_sql", return_value=True) as execute_sql, \
                     mock.patch("sys.stdout", new=io.StringIO()), \
                     mock.patch("sys.stderr", new=io.StringIO()):
                    previous_profile = sys.getprofile()
                    try:
                        sys.setprofile(count_joins)
                        MSSQL.interactive_loop(ctx)
                    finally:
                        sys.setprofile(previous_profile)
                expected = "\n".join(lines if terminator == ";" else body)
                self.assertEqual(execute_sql.call_count, 1 if terminator == ";" else 2)
                self.assertTrue(all(call.args == (expected, ctx) for call in execute_sql.call_args_list))
                self.assertEqual(ctx["mode"], "csv")
                # Bound full-buffer assembly work without a machine-dependent time limit.
                self.assertLessEqual(joins, 2)

    def test_interactive_loop_unknown_dot_command_goes_to_stderr(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}
        inputs = iter([".wat", EOFError()])

        def fake_input(prompt):
            value = next(inputs)
            if isinstance(value, BaseException):
                raise value
            return value

        with mock.patch("builtins.input", side_effect=fake_input):
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.interactive_loop(ctx)

        self.assertIn("Unknown command '.wat'. Try .help", stderr.getvalue())
        self.assertEqual(ctx["output"].getvalue(), "")

    def _macro_env(self):
        """Point MACRO_FILE at a temp file for the duration of the test."""
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / ".mssql_macros"
        patcher = mock.patch.object(MSSQL, "MACRO_FILE", path)
        patcher.start()
        self.addCleanup(patcher.stop)
        return path

    def _macro_ctx(self, database="CallsDb", **extra):
        return {"conn": FakeConn(), "output": io.StringIO(), "database": database, **extra}

    def _macro(self, line, ctx=None):
        ctx = ctx if ctx is not None else self._macro_ctx()
        with mock.patch("sys.stdout", new=io.StringIO()) as stdout, \
             mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            handled = MSSQL.run_dot_command(line, ctx)
        self.assertTrue(handled)
        return stdout.getvalue(), stderr.getvalue()

    def test_macro_add_saves_unquoted_text_as_json(self):
        path = self._macro_env()
        self._macro(""".macro add getcalls "select * from Calls where call_id='%1' order by call_time desc;" """)
        self._macro(".macro add sessions select SessionId, RunDate from CallSession;")
        self.assertEqual(
            json.loads(path.read_text(encoding="utf-8")),
            {"callsdb": {
                "getcalls": "select * from Calls where call_id='%1' order by call_time desc;",
                "sessions": "select SessionId, RunDate from CallSession;",
            }},
        )

    def test_macro_add_keeps_text_that_is_not_one_quoted_argument(self):
        path = self._macro_env()
        self._macro(".macro add lit 'a' + '%1'")
        self.assertEqual(json.loads(path.read_text(encoding="utf-8")), {"callsdb": {"lit": "'a' + '%1'"}})

    def test_macro_add_refuses_existing_name_and_edit_replaces(self):
        path = self._macro_env()
        self._macro('.macro add callwork "select * from W order by ModifyDate"')
        _, err = self._macro('.macro add callwork "select 1"')
        self.assertIn("already exists", err)
        self._macro('.macro edit callwork "select ContactId from W"')
        self.assertEqual(json.loads(path.read_text(encoding="utf-8")),
                         {"callsdb": {"callwork": "select ContactId from W"}})

    def test_macro_edit_and_delete_require_existing_macro(self):
        path = self._macro_env()
        _, err = self._macro('.macro edit nope "select 1"')
        self.assertIn("No macro named 'nope'", err)
        _, err = self._macro(".macro delete nope")
        self.assertIn("No macro named 'nope'", err)
        self.assertFalse(path.exists())

    def test_macro_delete_removes_macro(self):
        path = self._macro_env()
        self._macro('.macro add a "select 1"')
        self._macro('.macro add b "select 2"')
        _, err = self._macro(".macro delete a")
        self.assertIn("Macro 'a' deleted.", err)
        self.assertEqual(json.loads(path.read_text(encoding="utf-8")),
                         {"callsdb": {"b": "select 2"}})

    def test_macro_rejects_invalid_name_and_missing_text(self):
        path = self._macro_env()
        _, err = self._macro('.macro add "bad name" "select 1"')
        self.assertIn("Invalid macro name", err)
        _, err = self._macro(".macro add good")
        self.assertIn("Usage: .macro add NAME", err)
        self.assertFalse(path.exists())

    def test_macro_list_shows_name_and_first_60_chars(self):
        self._macro_env()
        long_sql = "select " + ", ".join(f"col{i}" for i in range(30)) + " from t"
        self._macro(f'.macro add zlong "{long_sql}"')
        self._macro('.macro add a "select\n  1"'.replace("\n", " "))
        out, _ = self._macro(".macro list")
        lines = out.splitlines()
        self.assertEqual(lines[0], "a      select 1")
        self.assertEqual(lines[1], "zlong  " + long_sql[:60] + "...")

    def test_macro_list_when_empty_goes_to_stderr(self):
        self._macro_env()
        out, err = self._macro(".macro list")
        self.assertEqual(out, "")
        self.assertIn("No macros defined", err)

    def test_macro_refuses_to_overwrite_malformed_file(self):
        path = self._macro_env()
        path.write_text("{not json", encoding="utf-8")
        _, err = self._macro('.macro add a "select 1"')
        self.assertIn("not valid JSON", err)
        self.assertEqual(path.read_text(encoding="utf-8"), "{not json")

    def test_macro_exec_substitutes_args_in_order(self):
        self._macro_env()
        self._macro(""".macro add getcalls "select * from Calls where call_time='%1' and id=%2 and x='%1';" """)
        ctx = self._macro_ctx()
        with mock.patch.object(MSSQL, "execute_sql", return_value=True) as execute_sql:
            self._macro(".macro exec getcalls '2026-11-15' 42", ctx)
        execute_sql.assert_called_once_with(
            "select * from Calls where call_time='2026-11-15' and id=42 and x='2026-11-15';", ctx
        )

    def test_macro_exec_handles_double_digit_params_and_percent_escape(self):
        self._macro_env()
        params = " ".join(f"%{i}" for i in range(1, 11))
        self._macro(f".macro add many \"select '{params}' where n like '%%x%%'\"")
        ctx = self._macro_ctx()
        with mock.patch.object(MSSQL, "execute_sql", return_value=True) as execute_sql:
            self._macro(".macro exec many a b c d e f g h i j", ctx)
        execute_sql.assert_called_once_with(
            "select 'a b c d e f g h i j' where n like '%x%'", ctx
        )

    def test_macro_exec_args_are_not_re_expanded(self):
        self._macro_env()
        self._macro(".macro add m select '%1', '%2'")
        ctx = self._macro_ctx()
        with mock.patch.object(MSSQL, "execute_sql", return_value=True) as execute_sql:
            self._macro(".macro exec m %2 b", ctx)
        execute_sql.assert_called_once_with("select '%2', 'b'", ctx)

    def test_macro_exec_missing_argument_does_not_run(self):
        self._macro_env()
        self._macro(".macro add m select '%1', '%3'")
        ctx = self._macro_ctx()
        with mock.patch.object(MSSQL, "execute_sql") as execute_sql:
            _, err = self._macro(".macro exec m only", ctx)
        execute_sql.assert_not_called()
        self.assertIn("missing argument(s) for %3", err)

    def test_macro_exec_warns_about_extra_arguments(self):
        self._macro_env()
        self._macro(".macro add m select 1")
        ctx = self._macro_ctx()
        with mock.patch.object(MSSQL, "execute_sql", return_value=True) as execute_sql:
            _, err = self._macro(".macro exec m extra", ctx)
        execute_sql.assert_called_once_with("select 1", ctx)
        self.assertIn("ignored 1 extra argument(s)", err)

    def test_macro_exec_splits_on_go(self):
        path = self._macro_env()
        path.write_text(json.dumps({"callsdb": {"two": "select 1\nGO\nselect 2"}}), encoding="utf-8")
        ctx = self._macro_ctx()
        with mock.patch.object(MSSQL, "execute_sql", return_value=True) as execute_sql:
            self._macro(".macro exec two", ctx)
        self.assertEqual([c.args[0].strip() for c in execute_sql.call_args_list],
                         ["select 1", "select 2"])

    def test_macro_exec_unknown_name(self):
        self._macro_env()
        _, err = self._macro(".macro exec nope")
        self.assertIn("No macro named 'nope'", err)

    def test_macro_unknown_subcommand_shows_usage(self):
        self._macro_env()
        _, err = self._macro(".macro frob x")
        self.assertIn("Unknown .macro subcommand 'frob'", err)
        self.assertIn("Usage: .macro add", err)

    def test_macro_use_prefills_next_repl_line(self):
        self._macro_env()
        self._macro(""".macro add getcalls "select * from Calls where id='%1';" """)
        ctx = self._macro_ctx()
        inputs = iter([".macro use getcalls 7", "select * from Calls where id='7';", EOFError()])
        prefills = []

        def fake_input(prompt):
            value = next(inputs)
            if isinstance(value, BaseException):
                raise value
            return value

        def fake_prefill(prompt, text):
            prefills.append(text)
            return fake_input(prompt)

        with mock.patch("builtins.input", side_effect=fake_input), \
             mock.patch.object(MSSQL, "_prefill_supported", return_value=True), \
             mock.patch.object(MSSQL, "_input_with_prefill", side_effect=fake_prefill), \
             mock.patch.object(MSSQL, "execute_sql", return_value=True) as execute_sql, \
             mock.patch("sys.stderr", new=io.StringIO()):
            MSSQL.interactive_loop(ctx)

        self.assertEqual(prefills, ["select * from Calls where id='7';"])
        execute_sql.assert_called_once_with("select * from Calls where id='7';", ctx)

    def test_macro_use_without_args_keeps_placeholders(self):
        self._macro_env()
        self._macro(".macro add m select '%1'")
        ctx = self._macro_ctx(interactive=True)
        with mock.patch.object(MSSQL, "_prefill_supported", return_value=True):
            self._macro(".macro use m", ctx)
        self.assertEqual(ctx["pending_input"], "select '%1'")

    def test_macro_use_falls_back_to_printing_text(self):
        self._macro_env()
        self._macro(".macro add m select 1")
        ctx = self._macro_ctx(interactive=True)
        with mock.patch.object(MSSQL, "_prefill_supported", return_value=False):
            _, err = self._macro(".macro use m", ctx)
        self.assertNotIn("pending_input", ctx)
        self.assertIn("select 1", err)

    def test_macro_keyed_by_database_and_isolated_between_databases(self):
        path = self._macro_env()
        self._macro('.macro add q "select 1"', self._macro_ctx("CallsDb"))
        self._macro('.macro add q "select 2"', self._macro_ctx("reporting"))
        self.assertEqual(
            json.loads(path.read_text(encoding="utf-8")),
            {"callsdb": {"q": "select 1"}, "reporting": {"q": "select 2"}},
        )
        out, err = self._macro(".macro list", self._macro_ctx("REPORTING"))
        self.assertEqual(out, "q  select 2\n")
        self.assertIn("Macros for database 'reporting'", err)
        _, err = self._macro(".macro exec q", self._macro_ctx("other"))
        self.assertIn("No macro named 'q' for database 'other'", err)

    def test_macro_without_database_uses_default_key(self):
        path = self._macro_env()
        self._macro('.macro add q "select 1"', self._macro_ctx(None))
        self._macro('.macro add r "select 2"', self._macro_ctx(""))
        self.assertEqual(json.loads(path.read_text(encoding="utf-8")),
                         {"(default)": {"q": "select 1", "r": "select 2"}})

    def test_macro_delete_last_macro_drops_database_entry(self):
        path = self._macro_env()
        self._macro('.macro add a "select 1"', self._macro_ctx("one"))
        self._macro('.macro add b "select 2"', self._macro_ctx("two"))
        self._macro(".macro delete a", self._macro_ctx("one"))
        self.assertEqual(json.loads(path.read_text(encoding="utf-8")), {"two": {"b": "select 2"}})

    def test_macro_rejects_malformed_file_layout(self):
        path = self._macro_env()
        for bad in ({"db1": {"a": "select 1"}, "db2": ["nope"]}, {"flat": "select 1"}, ["x"]):
            path.write_text(json.dumps(bad), encoding="utf-8")
            _, err = self._macro('.macro add b "select 2"')
            self.assertIn("must be a JSON object mapping database names", err)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8")), bad)

    def test_macro_surrogates_report_error_and_preserve_pending_work(self):
        path = self._macro_env()
        ctx = self._transaction_ctx()
        MSSQL.execute_sql("BEGIN TRAN", ctx)
        MSSQL.execute_sql("INSERT INTO t VALUES (7)", ctx)
        for data in ({"db": {"bad": "\ud800"}}, {"\udfff": {"good": "SELECT 1"}},
                     {"db": {"\ud800": "SELECT 1"}}):
            with self.subTest(data=repr(data)):
                original = json.dumps(data).encode("ascii")
                path.write_bytes(original)
                _, stderr = self._macro(".macro add good SELECT 1", ctx)
                self.assertIn("unpaired Unicode surrogate", stderr)
                self.assertEqual(path.read_bytes(), original)
                self.assertEqual(ctx["conn"].pending, [7])
                self.assertEqual(ctx["conn"].depth, 1)

    def test_macro_file_read_and_write_limits_preserve_previous_file(self):
        path = self._macro_env()
        data = {"callsdb": {"q": "SELECT '雪'"}}
        encoded = (json.dumps(data, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")
        with mock.patch.object(MSSQL, "MAX_MACRO_FILE_BYTES", len(encoded)):
            MSSQL._save_macros(data)
            self.assertEqual(path.read_bytes(), encoded)
            self.assertEqual(MSSQL._load_macro_file(), data)
            _, stderr = self._macro(".macro add huge " + "x" * len(encoded))
            self.assertIn("macro-file limit", stderr)
            self.assertEqual(path.read_bytes(), encoded)
        with mock.patch.object(MSSQL, "MAX_MACRO_FILE_BYTES", len(encoded) - 1):
            _, stderr = self._macro(".macro list")
            self.assertIn("macro-file limit", stderr)
            self.assertEqual(path.read_bytes(), encoded)
        self.assertEqual(set(path.parent.iterdir()), {path, path.with_name(f".{path.name}.lock")})

    def test_macro_file_size_is_bounded_during_read(self):
        source = io.BytesIO(b" " * 1000000)
        read = source.read
        sizes = []
        def bounded_read(size=-1):
            sizes.append(size)
            self.assertEqual(size, 17)
            return read(size)
        source.read = bounded_read
        with mock.patch.object(Path, "open", return_value=source), \
             mock.patch.object(MSSQL, "MAX_MACRO_FILE_BYTES", 16):
            with self.assertRaisesRegex(ValueError, "macro-file limit"):
                MSSQL._load_macro_file()
        self.assertEqual(sizes, [17])
        self.assertTrue(source.closed)

    def test_concurrent_macro_commands_reload_after_acquiring_lock(self):
        child_code = r'''
import errno, sys, time
from pathlib import Path
import test_mssql as t
m = t.MSSQL
role, directory, scenario = sys.argv[1:]
root = Path(directory)
m.MACRO_FILE = root / 'macros.json'
original_lock = m._try_file_lock
def attempt(handle):
    try:
        original_lock(handle)
    except OSError as error:
        if error.errno in (errno.EACCES, errno.EAGAIN, errno.EBUSY):
            (root / 'blocked').touch()
        raise
if role == 'second':
    m._try_file_lock = attempt
original_load = m._load_macros
def load(ctx):
    result = original_load(ctx)
    (root / (role + '-loaded')).touch()
    if role == 'first':
        deadline = time.monotonic() + 10
        while not (root / 'release').exists():
            if time.monotonic() >= deadline:
                raise RuntimeError('test release timed out')
            time.sleep(0.01)
    return result
m._load_macros = load
database = role if scenario == 'different_databases' else 'same'
name = role if scenario == 'different_names' else 'q'
m.run_macro_command('add ' + name + ' SELECT ' + ('1' if role == 'first' else '2'),
                    {'database': database})
'''
        for scenario in ("different_names", "different_databases", "same_name"):
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as tmpdir:
                root = Path(tmpdir)
                children = []

                def launch(role):
                    child = subprocess.Popen(
                        [sys.executable, "-c", child_code, role, tmpdir, scenario],
                        cwd=Path(__file__).parent, stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE, text=True)
                    children.append(child)
                    return child

                def wait_for(name, child):
                    deadline = time.monotonic() + 5
                    while not (root / name).exists():
                        if child.poll() is not None or time.monotonic() >= deadline:
                            self.fail(f"Child failed to reach {name}; exit={child.poll()}")
                        time.sleep(0.01)

                try:
                    first = launch("first")
                    wait_for("first-loaded", first)
                    second = launch("second")
                    wait_for("blocked", second)
                    self.assertFalse((root / "second-loaded").exists())
                    (root / "release").touch()
                    errors = []
                    for child in children:
                        _, stderr = child.communicate(timeout=5)
                        self.assertEqual(child.returncode, 0, stderr)
                        errors.append(stderr)
                    data = json.loads((root / "macros.json").read_text(encoding="utf-8"))
                    if scenario == "different_names":
                        self.assertEqual(data, {"same": {"first": "SELECT 1", "second": "SELECT 2"}})
                    elif scenario == "different_databases":
                        self.assertEqual(data, {"first": {"q": "SELECT 1"}, "second": {"q": "SELECT 2"}})
                    else:
                        self.assertEqual(data, {"same": {"q": "SELECT 1"}})
                        self.assertIn("already exists", errors[1])
                finally:
                    for child in children:
                        if child.poll() is None:
                            child.kill()
                        child.wait(timeout=5)
                        child.stdout.close()
                        child.stderr.close()

    def test_macro_lock_failures_preserve_file_and_release_handles(self):
        path = self._macro_env()
        original = b'{"callsdb":{"q":"SELECT 1"}}'
        path.write_bytes(original)
        for command in ("add new SELECT 2", "edit q SELECT 2", "delete q"):
            for failure in ("timeout", "open", "interrupt", "save"):
                with self.subTest(command=command, failure=failure):
                    with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                        with mock.patch.object(MSSQL, "MACRO_LOCK_TIMEOUT", 0):
                            if failure == "save":
                                patcher = mock.patch.object(MSSQL, "_save_macros", side_effect=OSError("disk full"))
                            else:
                                error = (KeyboardInterrupt() if failure == "interrupt" else
                                         OSError(errno.EAGAIN if failure == "timeout" else errno.EIO, "lock failed"))
                                patcher = mock.patch.object(MSSQL, "_try_file_lock", side_effect=error)
                            with patcher:
                                if failure == "interrupt":
                                    with self.assertRaises(KeyboardInterrupt):
                                        MSSQL.run_macro_command(command, self._macro_ctx())
                                else:
                                    MSSQL.run_macro_command(command, self._macro_ctx())
                        if failure != "interrupt":
                            self.assertIn("Error", stderr.getvalue())
                        self.assertEqual(path.read_bytes(), original)
                        with MSSQL._macro_file_lock():
                            pass

    def test_macro_atomic_save_preserves_original_on_write_sync_or_replace_failure(self):
        path = self._macro_env()
        original = b'{"callsdb":{"old":"SELECT 1"}}'
        real_dump = json.dump
        real_replace = os.replace
        for failure in ("write", "sync", "replace", None):
            with self.subTest(failure=failure):
                path.write_bytes(original)
                events = []
                def dump(data, stream, **kwargs):
                    self.assertEqual(path.read_bytes(), original)
                    events.append("write")
                    if failure == "write":
                        stream.write('{"partial":')
                        raise OSError("write failed")
                    return real_dump(data, stream, **kwargs)
                def sync(fd):
                    events.append("sync")
                    self.assertEqual(path.read_bytes(), original)
                    if failure == "sync":
                        raise OSError("sync failed")
                def replace(source, target):
                    events.append("replace")
                    self.assertEqual(path.read_bytes(), original)
                    self.assertEqual(json.loads(Path(source).read_text()), {"callsdb": {"new": "SELECT 2"}})
                    if failure == "replace":
                        raise OSError("replace failed")
                    return real_replace(source, target)
                with mock.patch.object(MSSQL.json, "dump", side_effect=dump), \
                     mock.patch.object(MSSQL.os, "fsync", side_effect=sync), \
                     mock.patch.object(MSSQL.os, "replace", side_effect=replace):
                    if failure:
                        with self.assertRaisesRegex(OSError, failure + " failed"):
                            MSSQL._save_macros({"callsdb": {"new": "SELECT 2"}})
                        self.assertEqual(path.read_bytes(), original)
                    else:
                        MSSQL._save_macros({"callsdb": {"new": "SELECT 2"}})
                        self.assertEqual(json.loads(path.read_text()), {"callsdb": {"new": "SELECT 2"}})
                        self.assertEqual(events, ["write", "sync", "replace"])
                self.assertEqual(list(path.parent.iterdir()), [path])

    def test_reconnect_updates_macro_database(self):
        ctx = self._macro_ctx("old", conn_args=object())
        new_driver = {"name": "pymssql", "version": "x", "paramstyle": "format",
                      "dialect": "mssql", "database": "newdb"}
        with mock.patch.object(MSSQL, "_connect", return_value=(FakeConn(), "u@h:1433/newdb", new_driver)), \
             mock.patch("sys.stderr", new=io.StringIO()):
            MSSQL.run_dot_command(".reconnect", ctx)
        self.assertEqual(ctx["database"], "newdb")

    def test_input_with_prefill_inserts_text_and_clears_hook(self):
        fake_rl = types.SimpleNamespace(
            inserted=[], hooks=[],
            insert_text=lambda t: fake_rl.inserted.append(t),
            redisplay=lambda: None,
        )
        fake_rl.set_pre_input_hook = lambda h: fake_rl.hooks.append(h)

        def fake_input(prompt):
            fake_rl.hooks[-1]()
            return "edited"

        with mock.patch.object(MSSQL, "readline", fake_rl), \
             mock.patch("builtins.input", side_effect=fake_input):
            self.assertEqual(MSSQL._input_with_prefill("mssql> ", "select 1"), "edited")
        self.assertEqual(fake_rl.inserted, ["select 1"])
        self.assertIsNone(fake_rl.hooks[-1])

    def test_format_insert_escapes_closing_bracket_in_column_names(self):
        sql = MSSQL.format_insert([(1,)], ["weird]name"], "[dbo].[t]")
        self.assertIn("[weird]]name]", sql)

    def test_statement_terminator_ignores_nested_block_comment_semicolon(self):
        lines = ["/* outer", "/* inner */", ";", "*/", "SELECT 1;"]
        for source in (lines, lines[:-1]):
            with self.subTest(source=source):
                ctx = {"conn": FakeConn()}
                with mock.patch("builtins.input", side_effect=source + [EOFError()]), \
                     mock.patch.object(MSSQL, "setup_readline"), \
                     mock.patch.object(MSSQL, "execute_sql", return_value=True) as execute, \
                     mock.patch("sys.stdout", new=io.StringIO()):
                    MSSQL.interactive_loop(ctx)
                if source == lines:
                    execute.assert_called_once_with("\n".join(lines), ctx)
                else:
                    execute.assert_not_called()

    def test_setup_readline_ignores_history_io_errors(self):
        fake_readline = types.SimpleNamespace(
            __doc__="",
            read_history_file=mock.Mock(side_effect=OSError("ro")),
            write_history_file=mock.Mock(side_effect=OSError("ro")),
            set_history_length=mock.Mock(),
            set_completer=mock.Mock(),
            parse_and_bind=mock.Mock(),
        )

        with mock.patch.object(MSSQL, "readline", fake_readline):
            with mock.patch.object(MSSQL.atexit, "register") as register:
                MSSQL.setup_readline()

        register.assert_called_once()
        write_cb = register.call_args.args[0]
        write_cb()

    def test_setup_readline_completes_macro_subcommands_and_names(self):
        self._macro_env()
        self._macro('.macro add getcalls "select 1"')
        self._macro('.macro add getsessions "select 2"')
        line = [""]
        fake_readline = types.SimpleNamespace(
            __doc__="",
            set_completer=mock.Mock(),
            parse_and_bind=mock.Mock(),
            get_line_buffer=lambda: line[0],
            get_begidx=lambda: len(line[0]) - len(line[0].split(" ")[-1]),
        )
        with mock.patch.object(MSSQL, "readline", fake_readline):
            MSSQL.setup_readline(self._macro_ctx())
        completer = fake_readline.set_completer.call_args.args[0]

        def complete(buf):
            line[0] = buf
            text = buf.split(" ")[-1]
            out, state = [], 0
            while (m := completer(text, state)) is not None:
                out.append(m)
                state += 1
            return out

        self.assertIn(".macro", complete(".ma"))
        self.assertEqual(complete(".macro e"), ["edit", "exec"])
        self.assertEqual(complete(".macro exec get"), ["getcalls", "getsessions"])
        self.assertEqual(complete(".macro add get"), [])
        self.assertIn("SELECT", complete("SEL"))

    class _CompletionMetadataCursor:
        """Answers the completer's INFORMATION_SCHEMA lookups from fixed data."""

        def __init__(self, owner, tables, columns, schema_tables=None):
            self.owner = owner
            self.tables = tables
            self.columns = columns
            self.schema_tables = schema_tables or {}
            self.description = [("x",)]

        def execute(self, sql, params=()):
            self.owner.queries.append((sql, params))
            self.sql = sql
            values = list(params.values()) if isinstance(params, dict) else list(params)
            if self.owner.fail:
                raise MSSQL.DBError[0]("metadata unavailable")
            if "COLUMNS" in sql:
                self.rows = [(c,) for c in self.columns.get(values[0], [])]
            elif values:
                self.rows = [(t,) for t in self.schema_tables.get(values[0], [])]
            else:
                self.rows = list(self.tables)

        def fetchall(self):
            return self.rows

        def close(self):
            pass

    def _completion_ctx(self, dialect="mssql", fail=False):
        owner = types.SimpleNamespace(queries=[], fail=fail)
        if dialect == "mysql":
            tables = [("shop", "Orders", "shop"), ("shop", "Customers", "shop")]
        else:
            tables = [
                ("dbo", "Orders", "dbo"), ("dbo", "Customers", "dbo"),
                ("dbo", "Order Lines", "dbo"), ("sales", "Leads", "dbo"),
            ]
        cursor = self._CompletionMetadataCursor(
            owner, tables,
            {"Orders": ["OrderId", "CustomerId", "Order Date"],
             "Customers": ["CustomerId", "Name"],
             "Leads": ["LeadId"]},
            {"archive": ["OldOrders"]},
        )
        conn = types.SimpleNamespace(cursor=lambda *a: cursor)
        ctx = {"conn": conn, "dialect": dialect,
               "driver_name": "pymysql" if dialect == "mysql" else "pymssql",
               "paramstyle": "pyformat"}
        return ctx, owner

    @staticmethod
    def _complete_sql(ctx, line, prior=(), keywords=("SELECT", "select", "WHERE", "where")):
        """Complete at "|" in LINE (default: end), using readline's default delimiters."""
        if "|" not in line:
            line += "|"
        endidx = line.index("|")
        line = line.replace("|", "", 1)
        word = re.search(r"[^\s`~!@#$%^&*()\-=+\[{\]}\\;:'\",<>/?]*\Z", line[:endidx]).group()
        begidx = endidx - len(word)
        return MSSQL.sql_completion_candidates(ctx, line, begidx, endidx, list(prior), list(keywords))

    def test_sql_completion_offers_tables_after_table_keywords(self):
        ctx, _ = self._completion_ctx()
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM Or"), ["Orders", "[Order Lines]"])
        self.assertEqual(self._complete_sql(ctx, "select * from or"), ["Orders", "[Order Lines]"])
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM Orders o JOIN Cu"), ["Customers"])
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM Orders o, Cu"), ["Customers"])
        self.assertEqual(self._complete_sql(ctx, "INSERT INTO Cu"), ["Customers"])
        self.assertEqual(self._complete_sql(ctx, "UPDATE Cu"), ["Customers"])
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM sa"), ["sales."])
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM sales.L"), ["sales.Leads"])
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM [Or"), ["Orders]", "Order Lines]"])

    def test_sql_completion_offers_columns_of_referenced_tables(self):
        ctx, owner = self._completion_ctx()
        self.assertEqual(
            self._complete_sql(ctx, "SELECT * FROM Orders o JOIN Customers c ON o.Cu"),
            ["o.CustomerId"],
        )
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM Orders o WHERE Or"),
                         ["OrderId", "[Order Date]"])
        # Columns of a FROM that comes after the cursor, and across continuation lines.
        self.assertEqual(self._complete_sql(ctx, "SELECT Na| FROM Customers"), ["Name"])
        self.assertEqual(self._complete_sql(ctx, "WHERE Na", ["SELECT *", "FROM Customers"]), ["Name"])
        self.assertEqual(self._complete_sql(ctx, "UPDATE Customers SET Na"), ["Name"])
        self.assertEqual(self._complete_sql(ctx, "INSERT INTO Customers (CustomerId, Na"), ["Name"])
        # A comma in a SELECT list is a column position, not a table one.
        self.assertEqual(self._complete_sql(ctx, "SELECT CustomerId, Na| FROM Customers"), ["Name"])
        # Keywords still complete, after the columns.
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM Customers WH"), ["WHERE"])
        # Only the statement holding the cursor counts.
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM Orders; SELECT * FROM Customers WHERE Or"), [])
        # Column lists are cached per table.
        column_queries = [q for q, _ in owner.queries if "COLUMNS" in q]
        self.assertEqual(len(column_queries), 2)

    def test_sql_completion_skips_strings_and_comments(self):
        ctx, owner = self._completion_ctx()
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM Orders WHERE x = 'Or"), [])
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM Orders -- Or"), [])
        self.assertEqual(self._complete_sql(ctx, "Or", ["SELECT * FROM Orders /* note"]), [])
        self.assertEqual(owner.queries, [])

    def test_sql_completion_mysql_quotes_with_backticks_and_qualifies_by_database(self):
        ctx, owner = self._completion_ctx("mysql")
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM Or"), ["Orders"])
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM `Or"), ["Orders`"])
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM archive.Ol"), ["archive.OldOrders"])
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM Orders WHERE `Order D"), [])
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM Orders WHERE Order"),
                         ["OrderId", "`Order Date`"])
        self.assertTrue(any("DATABASE()" in q for q, _ in owner.queries))
        self.assertFalse(any("SCHEMA_NAME()" in q for q, _ in owner.queries))

    def test_sql_completion_metadata_failure_is_quiet_and_retried(self):
        ctx, owner = self._completion_ctx(fail=True)
        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            self.assertEqual(self._complete_sql(ctx, "SELECT * FROM Or"), [])
        self.assertEqual(stderr.getvalue(), "")
        owner.fail = False
        self.assertEqual(self._complete_sql(ctx, "SELECT * FROM Or"), ["Orders", "[Order Lines]"])

    def test_completion_cache_is_invalidated_by_ddl_and_use(self):
        ctx, _ = self._completion_ctx()
        ctx["driver_name"] = "pymysql"
        with mock.patch.object(MSSQL, "_execute_sql", return_value=True):
            for sql, invalidates in (
                ("SELECT * FROM Orders", False),
                ("CREATE TABLE t (id INT)", True),
                ("use otherdb", True),
                ("drop view v", True),
            ):
                self._complete_sql(ctx, "SELECT * FROM Or")
                self.assertIn("completion_cache", ctx)
                MSSQL.execute_sql(sql, ctx)
                self.assertEqual("completion_cache" not in ctx, invalidates, sql)

    def test_reconnect_invalidates_completion_cache(self):
        ctx, _ = self._completion_ctx()
        self._complete_sql(ctx, "SELECT * FROM Or")
        ctx["conn_args"] = object()
        new_conn = FakeConn()
        driver = {"name": "pymssql", "version": "1", "paramstyle": "pyformat", "dialect": "mssql"}
        with mock.patch.object(MSSQL, "_connect", return_value=(new_conn, "srv", driver)), \
             mock.patch("sys.stderr", new=io.StringIO()):
            MSSQL.run_dot_command(".reconnect", ctx)
        self.assertNotIn("completion_cache", ctx)

    def test_setup_readline_completes_table_names_for_sql_and_dot_commands(self):
        ctx, _ = self._completion_ctx()
        line = [""]
        fake_readline = types.SimpleNamespace(
            __doc__="",
            set_completer=mock.Mock(),
            parse_and_bind=mock.Mock(),
            get_line_buffer=lambda: line[0].replace("|", ""),
            get_begidx=lambda: len(line[0].split("|")[0]) - len(line[0].split("|")[0].split(" ")[-1]),
            get_endidx=lambda: len(line[0].split("|")[0]),
        )
        with mock.patch.object(MSSQL, "readline", fake_readline):
            MSSQL.setup_readline(ctx)
        completer = fake_readline.set_completer.call_args.args[0]
        fake_readline.parse_and_bind.assert_any_call("set completion-ignore-case on")

        def complete(buf):
            line[0] = buf if "|" in buf else buf + "|"
            text = line[0].split("|")[0].split(" ")[-1]
            out, state = [], 0
            while (m := completer(text, state)) is not None:
                out.append(m)
                state += 1
            return out

        self.assertEqual(complete("select * from Cu"), ["Customers"])
        self.assertEqual(complete("select Na| from Customers"), ["Name"])
        self.assertEqual(complete(".schema Cu"), ["Customers"])
        self.assertEqual(complete(".import data.csv Cu"), ["Customers"])
        self.assertEqual(complete(".import Cu"), [])
        self.assertIn(".schema", complete(".sch"))
        self.assertIn("SELECT", complete("SEL"))
        ctx["repl_buffer"] = ["SELECT *", "FROM Customers"]
        self.assertEqual(complete("WHERE Na"), ["Name"])

    def test_load_readline_falls_back_to_pyreadline3(self):
        fallback = object()

        def fake_import_module(module_name):
            if module_name == "readline":
                raise ImportError("missing readline")
            if module_name == "pyreadline3":
                return fallback
            raise AssertionError(f"unexpected import: {module_name}")

        with mock.patch.object(MSSQL.importlib, "import_module", side_effect=fake_import_module):
            self.assertIs(MSSQL._load_readline(), fallback)

    def test_setup_readline_noops_without_compatible_module(self):
        with mock.patch.object(MSSQL, "readline", None):
            with mock.patch.object(MSSQL.atexit, "register") as register:
                MSSQL.setup_readline()

        register.assert_not_called()

    def test_build_connection_rejects_invalid_env_port(self):
        args = types.SimpleNamespace(
            host="",
            port=0,
            user="sa",
            password="",
            database="",
            timeout=30,
        )

        with mock.patch.dict(os.environ, {"MSSQL_PORT": "abc"}, clear=False):
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                with self.assertRaises(SystemExit) as exc:
                    MSSQL.build_connection(args)

        self.assertEqual(exc.exception.code, 1)
        self.assertIn("Error: invalid MSSQL_PORT 'abc'", stderr.getvalue())

    def test_connect_passes_separate_query_timeout(self):
        args = types.SimpleNamespace(
            host="db.example", port=1433, user="sa", password="secret",
            database="app", timeout=5, query_timeout=17,
        )
        conn = object()

        with mock.patch.object(MSSQL.pymssql, "connect", return_value=conn) as connect:
            result, _, _ = MSSQL._connect(args)

        self.assertIs(result, conn)
        self.assertEqual(connect.call_args.kwargs["login_timeout"], 5)
        self.assertEqual(connect.call_args.kwargs["timeout"], 17)
        self.assertTrue(connect.call_args.kwargs["autocommit"])

    # ── Trusted connection (-E, Windows Integrated Auth via pyodbc) ────────

    def test_connect_trusted_builds_expected_connection_string_and_metadata(self):
        args = types.SimpleNamespace(
            host="db.example", port=1433, database="app",
            timeout=5, query_timeout=17, user="", password="",
            trusted_connection=True, odbc_driver="", trust_server_certificate=False,
        )
        conn = mock.Mock()

        with mock.patch.object(MSSQL.pyodbc, "connect", return_value=conn) as connect:
            result, conn_info, driver = MSSQL._connect(args)

        self.assertIs(result, conn)
        conn_str = connect.call_args.args[0]
        self.assertIn(f"DRIVER={{{MSSQL.DEFAULT_ODBC_DRIVER}}}", conn_str)
        self.assertIn("SERVER={db.example,1433}", conn_str)
        self.assertIn("Trusted_Connection=yes", conn_str)
        self.assertIn("DATABASE={app}", conn_str)
        self.assertNotIn("TrustServerCertificate", conn_str)
        self.assertEqual(connect.call_args.kwargs["timeout"], 5)
        self.assertEqual(connect.call_args.kwargs["autocommit"], True)
        self.assertEqual(conn.timeout, 17)
        conn.add_output_converter.assert_called_once_with(-155, MSSQL._decode_datetimeoffset)
        self.assertEqual(conn_info, "(trusted)@db.example:1433/app")
        self.assertEqual(
            driver,
            {"name": "pyodbc", "version": "test-pyodbc", "paramstyle": "qmark", "dialect": "mssql",
             "database": "app"},
        )

    def test_connect_trusted_odbc_driver_precedence(self):
        base = dict(
            host="localhost", port=0, database="", timeout=30, query_timeout=30,
            user="", password="", trusted_connection=True, trust_server_certificate=False,
        )

        args = types.SimpleNamespace(odbc_driver="", **base)
        with mock.patch.dict(os.environ, {"MSSQL_ODBC_DRIVER": ""}, clear=False):
            with mock.patch.object(MSSQL.pyodbc, "connect", return_value=mock.Mock()) as connect:
                MSSQL._connect(args)
        self.assertIn(f"DRIVER={{{MSSQL.DEFAULT_ODBC_DRIVER}}}", connect.call_args.args[0])

        with mock.patch.dict(os.environ, {"MSSQL_ODBC_DRIVER": "ODBC Driver 17 for SQL Server"}, clear=False):
            with mock.patch.object(MSSQL.pyodbc, "connect", return_value=mock.Mock()) as connect:
                MSSQL._connect(args)
        self.assertIn("DRIVER={ODBC Driver 17 for SQL Server}", connect.call_args.args[0])

        args_with_flag = types.SimpleNamespace(odbc_driver="Custom Driver", **base)
        with mock.patch.dict(os.environ, {"MSSQL_ODBC_DRIVER": "ODBC Driver 17 for SQL Server"}, clear=False):
            with mock.patch.object(MSSQL.pyodbc, "connect", return_value=mock.Mock()) as connect:
                MSSQL._connect(args_with_flag)
        self.assertIn("DRIVER={Custom Driver}", connect.call_args.args[0])

    def test_connect_trusted_trust_server_certificate_flag(self):
        args = types.SimpleNamespace(
            host="localhost", port=0, database="", timeout=30, query_timeout=30,
            user="", password="", trusted_connection=True, odbc_driver="",
            trust_server_certificate=True,
        )
        with mock.patch.object(MSSQL.pyodbc, "connect", return_value=mock.Mock()) as connect:
            MSSQL._connect(args)
        self.assertIn("TrustServerCertificate=yes", connect.call_args.args[0])

    def test_connect_trusted_braces_semicolon_in_database_so_it_cannot_inject_keys(self):
        # A database name containing ';' must not be able to append extra
        # connection-string keys (e.g. downgrading TLS via Encrypt=no).
        args = types.SimpleNamespace(
            host="localhost", port=0, database="mydb;Encrypt=no;TrustServerCertificate=yes",
            timeout=30, query_timeout=30, user="", password="",
            trusted_connection=True, odbc_driver="", trust_server_certificate=False,
        )
        with mock.patch.object(MSSQL.pyodbc, "connect", return_value=mock.Mock()) as connect:
            MSSQL._connect(args)

        conn_str = connect.call_args.args[0]
        # The injected-looking keys must stay inside the braced DATABASE
        # value — the whole thing is the last, and only, DATABASE field.
        self.assertTrue(
            conn_str.endswith(";DATABASE={mydb;Encrypt=no;TrustServerCertificate=yes}")
        )
        self.assertEqual(conn_str.count("DATABASE="), 1)

    def test_connect_trusted_escapes_closing_brace_in_driver_name(self):
        # A driver name containing '}' must not be able to close the DRIVER
        # field early and inject a second key afterward.
        args = types.SimpleNamespace(
            host="localhost", port=0, database="", timeout=30, query_timeout=30,
            user="", password="", trusted_connection=True,
            odbc_driver="Evil}; UID=sa; PWD=x; DRIVER={ODBC Driver 18 for SQL Server",
            trust_server_certificate=False,
        )
        with mock.patch.object(MSSQL.pyodbc, "connect", return_value=mock.Mock()) as connect:
            MSSQL._connect(args)

        conn_str = connect.call_args.args[0]
        # '}' doubled inside the braces keeps the whole malicious string one
        # opaque DRIVER value; SERVER must be the very next field, not an
        # injected UID/PWD pair from inside the driver name.
        expected_driver_field = (
            "DRIVER={Evil}}; UID=sa; PWD=x; DRIVER={ODBC Driver 18 for SQL Server}"
        )
        self.assertEqual(
            conn_str,
            f"{expected_driver_field};SERVER={{localhost,1433}};Trusted_Connection=yes",
        )

    def test_connect_trusted_requires_pyodbc_installed(self):
        args = types.SimpleNamespace(
            host="localhost", port=0, database="", timeout=30, query_timeout=30,
            user="", password="", trusted_connection=True, odbc_driver="",
            trust_server_certificate=False,
        )
        with mock.patch.object(MSSQL, "pyodbc", None):
            with self.assertRaisesRegex(ValueError, "pyodbc is not installed"):
                MSSQL._connect(args)

    def test_main_rejects_trusted_connection_combined_with_user(self):
        with mock.patch.object(MSSQL, "build_connection") as build_connection:
            with mock.patch("sys.argv", ["mssql.py", "-E", "-U", "sa"]):
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    with self.assertRaises(SystemExit) as exc:
                        MSSQL.main()

        self.assertEqual(exc.exception.code, 2)
        build_connection.assert_not_called()
        self.assertIn("--trusted-connection cannot be combined", stderr.getvalue())

    def test_main_rejects_trusted_connection_combined_with_password(self):
        with mock.patch.object(MSSQL, "build_connection") as build_connection:
            with mock.patch("sys.argv", ["mssql.py", "-E", "-W", "secret"]):
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    with self.assertRaises(SystemExit) as exc:
                        MSSQL.main()

        self.assertEqual(exc.exception.code, 2)
        build_connection.assert_not_called()
        self.assertIn("--trusted-connection cannot be combined", stderr.getvalue())

    def test_main_trusted_connection_does_not_require_user(self):
        cursor = FakeCursor([{"description": None, "rowcount": 1}])
        conn = FakeConn(cursor)

        with mock.patch.object(MSSQL.pyodbc, "connect", return_value=conn):
            with mock.patch("sys.argv", ["mssql.py", "-H", "myserver", "-E", "-d", "mydb", "-c", "SELECT 1"]):
                with mock.patch("sys.stdout", new=io.StringIO()):
                    with mock.patch("sys.stderr", new=io.StringIO()):
                        MSSQL.main()

        self.assertEqual(conn.commit_count, 1)

    def test_interactive_loop_banner_shows_active_driver(self):
        ctx = {
            "conn": FakeConn(),
            "conn_info": "(trusted)@host:1433/db",
            "driver_name": "pyodbc",
            "driver_version": "5.3.0",
            "output": io.StringIO(),
        }
        with mock.patch("builtins.input", side_effect=EOFError):
            with mock.patch("sys.stdout", new=io.StringIO()) as stdout:
                MSSQL.interactive_loop(ctx)

        self.assertIn("MSSQL Query Tool  (pyodbc 5.3.0)", stdout.getvalue())

    def test_run_dot_command_catches_pyodbc_error_under_trusted_connection(self):
        # fake_pymssql.Error is the builtin Exception, so this specifically
        # proves DBError catches a *pyodbc*-raised error, not just that
        # Exception happens to catch everything.
        class PyodbcErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise MSSQL.pyodbc.Error("odbc boom")

        conn = FakeConn(PyodbcErrorCursor())
        ctx = {"conn": conn, "output": io.StringIO(), "paramstyle": "qmark"}

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            handled = MSSQL.run_dot_command(".databases", ctx)

        self.assertTrue(handled)
        self.assertIn("Query error: odbc boom", stderr.getvalue())

    def test_run_dot_command_adapts_placeholders_for_qmark_paramstyle(self):
        cursor = FakeCursor(
            [{"description": [("TABLE_SCHEMA",), ("TABLE_NAME",), ("TABLE_TYPE",)], "rows": []}]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO(), "paramstyle": "qmark"}

        MSSQL.run_dot_command(".tables foo", ctx)

        sql, params = cursor.executed[0]
        self.assertNotIn("%s", sql)
        self.assertIn("?", sql)
        self.assertEqual(params, ("%foo%", "foo"))

    def test_import_adapts_placeholders_for_qmark_paramstyle(self):
        metadata = FakeCursor(
            [{"description": [("COLUMN_NAME",)], "rows": [("id", "int", "NO")]}]
        )
        conn = FakeConn(metadata)
        ctx = {"conn": conn, "output": io.StringIO(), "paramstyle": "qmark"}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users", ctx)

        metadata_sql = metadata.executed[0][0]
        insert_sql = [sql for sql, _ in metadata.executed if sql.startswith("INSERT")][0]
        self.assertNotIn("%s", metadata_sql)
        self.assertIn("?", metadata_sql)
        self.assertNotIn("%s", insert_sql)
        self.assertIn("?", insert_sql)

    def test_import_metadata_query_preserves_literal_percent_s_in_database_name(self):
        # "%s" is legal text inside a T-SQL bracket-quoted identifier (e.g. a
        # database literally named [my%sdb]). Placeholder adaptation must not
        # mistake that embedded text for one of its own %s/? markers — it
        # should leave the identifier untouched and still bind exactly the
        # two real parameters (table_name, schema_name).
        metadata = FakeCursor(
            [{"description": [("COLUMN_NAME",)], "rows": [("id", "int", "NO")]}]
        )
        conn = FakeConn(metadata)
        ctx = {"conn": conn, "output": io.StringIO(), "paramstyle": "qmark"}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            MSSQL.import_data(f"{quote_dot_arg(csv_path)} [my%sdb].dbo.users", ctx)

        metadata_sql, metadata_params = metadata.executed[0]
        self.assertIn("[my%sdb].INFORMATION_SCHEMA.COLUMNS", metadata_sql)
        self.assertEqual(metadata_sql.count("?"), 2)
        self.assertEqual(metadata_params, ("users", "dbo"))

    def test_run_dot_command_schema_preserves_literal_percent_s_in_database_name(self):
        cursor = FakeCursor(
            [{
                "description": [
                    ("TABLE_SCHEMA",), ("TABLE_NAME",), ("COLUMN_NAME",), ("DATA_TYPE",),
                    ("CHARACTER_MAXIMUM_LENGTH",), ("IS_NULLABLE",), ("COLUMN_DEFAULT",),
                    ("ORDINAL_POSITION",),
                ],
                "rows": [],
            }]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO(), "paramstyle": "qmark"}

        MSSQL.run_dot_command(".schema [my%sdb].dbo.users", ctx)

        sql, params = cursor.executed[0]
        self.assertIn("[my%sdb].INFORMATION_SCHEMA.COLUMNS", sql)
        self.assertEqual(sql.count("?"), 2)
        self.assertEqual(params, ("users", "dbo"))

    def test_main_validates_insert_mode_before_connecting(self):
        with mock.patch.object(MSSQL, "build_connection") as build_connection:
            with mock.patch("sys.argv", ["mssql.py", "-U", "sa", "--mode", "insert"]):
                with self.assertRaises(SystemExit) as exc:
                    MSSQL.main()

        self.assertEqual(exc.exception.code, 2)
        build_connection.assert_not_called()

    def test_main_rejects_multiple_explicit_execution_sources_before_connecting(self):
        with mock.patch.object(MSSQL, "build_connection") as build_connection:
            with mock.patch("sys.argv", ["mssql.py", "-U", "sa", "-c", "SELECT 1", "-f", "query.sql"]):
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    with self.assertRaises(SystemExit) as exc:
                        MSSQL.main()

        self.assertEqual(exc.exception.code, 2)
        build_connection.assert_not_called()
        self.assertIn("choose only one execution source", stderr.getvalue())

    def test_main_rejects_extra_positionals_when_database_flag_is_used(self):
        with mock.patch.object(MSSQL, "build_connection") as build_connection:
            with mock.patch("sys.argv", ["mssql.py", "-U", "sa", "-d", "mydb", "otherdb", "query.sql"]):
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    with self.assertRaises(SystemExit) as exc:
                        MSSQL.main()

        self.assertEqual(exc.exception.code, 2)
        build_connection.assert_not_called()
        self.assertIn("when --database is used", stderr.getvalue())

    def test_main_command_exits_nonzero_on_sql_error(self):
        class ErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise MSSQL.pymssql.Error("boom")

        conn = FakeConn(ErrorCursor())

        with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)):
            with mock.patch("sys.argv", ["mssql.py", "-U", "sa", "-c", "UPDATE t SET x = 1"]):
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    with self.assertRaises(SystemExit) as exc:
                        MSSQL.main()

        self.assertEqual(exc.exception.code, 1)
        self.assertTrue(conn.closed)
        self.assertIn("Error: boom", stderr.getvalue())

    def test_main_stdin_exits_nonzero_on_sql_error(self):
        class ErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise MSSQL.pymssql.Error("boom")

        conn = FakeConn(ErrorCursor())

        with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)):
            with mock.patch("sys.argv", ["mssql.py", "-U", "sa"]):
                with mock.patch("sys.stdin", new=fake_piped_stdin("UPDATE t SET x = 1")):
                    with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                        with self.assertRaises(SystemExit) as exc:
                            MSSQL.main()

        self.assertEqual(exc.exception.code, 1)
        self.assertTrue(conn.closed)
        self.assertIn("Error: boom", stderr.getvalue())

    def test_main_stdin_decodes_non_ascii_utf8(self):
        # A UTF-8-encoded accented identifier/value piped on stdin must
        # decode correctly regardless of the platform's console/locale
        # encoding, since main() now reads sys.stdin.buffer directly.
        cursor = FakeCursor([{"description": None, "rowcount": 1}])
        conn = FakeConn(cursor)

        with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)):
            with mock.patch("sys.argv", ["mssql.py", "-U", "sa"]):
                with mock.patch("sys.stdin", new=fake_piped_stdin("INSERT INTO t VALUES (N'café')")):
                    with mock.patch("sys.stderr", new=io.StringIO()):
                        MSSQL.main()

        self.assertTrue(conn.closed)
        self.assertEqual(cursor.executed[0][0], "INSERT INTO t VALUES (N'café')")

    def test_main_stdin_rejects_invalid_utf8_with_friendly_error(self):
        conn = FakeConn()
        bad_bytes = b"SELECT '\xff\xfe'"  # not valid UTF-8

        with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)):
            with mock.patch("sys.argv", ["mssql.py", "-U", "sa"]):
                with mock.patch("sys.stdin", new=fake_piped_stdin(bad_bytes)):
                    with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                        with self.assertRaises(SystemExit) as exc:
                            MSSQL.main()

        self.assertEqual(exc.exception.code, 1)
        self.assertTrue(conn.closed)
        self.assertIn("Error reading stdin: invalid UTF-8", stderr.getvalue())

    def test_main_stdin_rejects_oversized_input_before_execution(self):
        conn = FakeConn()

        with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)):
            with mock.patch.object(MSSQL, "MAX_SQL_INPUT_BYTES", 5):
                with mock.patch.object(MSSQL, "execute_sql") as execute_sql:
                    with mock.patch("sys.argv", ["mssql.py", "-U", "sa"]):
                        with mock.patch("sys.stdin", new=fake_piped_stdin("SELECT 1")):
                            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                                with self.assertRaises(SystemExit) as exc:
                                    MSSQL.main()

        self.assertEqual(exc.exception.code, 1)
        execute_sql.assert_not_called()
        self.assertIn("exceeds the", stderr.getvalue())

    def test_main_positional_database_connects_interactively(self):
        conn = FakeConn()

        def fake_build_connection(args):
            self.assertEqual(args.database, "mydb")
            self.assertEqual(args.sql_file, None)
            return conn, "test", FAKE_DRIVER

        with mock.patch.object(MSSQL, "build_connection", side_effect=fake_build_connection):
            with mock.patch.object(MSSQL, "interactive_loop") as interactive_loop:
                with mock.patch("sys.argv", ["mssql.py", "-U", "sa", "mydb"]):
                    with mock.patch("sys.stdin.isatty", return_value=True):
                        MSSQL.main()

        interactive_loop.assert_called_once()
        self.assertTrue(conn.closed)

    def test_main_database_flag_keeps_single_positional_as_sql_file(self):
        conn = FakeConn()

        with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)):
            with mock.patch.object(MSSQL, "execute_file") as execute_file:
                with mock.patch("sys.argv", ["mssql.py", "-U", "sa", "-d", "mydb", "query.sql"]):
                    MSSQL.main()

        execute_file.assert_called_once()
        self.assertEqual(execute_file.call_args.args[0], "query.sql")
        self.assertTrue(conn.closed)

    def test_main_exits_nonzero_when_flag_script_path_cannot_be_read(self):
        conn = FakeConn()

        with tempfile.TemporaryDirectory() as tmpdir:
            missing = Path(tmpdir) / "missing.sql"
            with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)):
                with mock.patch("sys.argv", ["mssql.py", "-U", "sa", "-f", str(missing)]):
                    with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                        with self.assertRaises(SystemExit) as exc:
                            MSSQL.main()

        self.assertEqual(exc.exception.code, 1)
        self.assertTrue(conn.closed)
        self.assertIn("Error reading", stderr.getvalue())

    def test_main_file_exits_nonzero_on_sql_error(self):
        class ErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise MSSQL.pymssql.Error("boom")

        conn = FakeConn(ErrorCursor())

        with tempfile.TemporaryDirectory() as tmpdir:
            sql_path = Path(tmpdir) / "query.sql"
            sql_path.write_text("UPDATE t SET x = 1", encoding="utf-8")
            with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)):
                with mock.patch("sys.argv", ["mssql.py", "-U", "sa", "-f", str(sql_path)]):
                    with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                        with self.assertRaises(SystemExit) as exc:
                            MSSQL.main()

        self.assertEqual(exc.exception.code, 1)
        self.assertTrue(conn.closed)
        self.assertIn("Error: boom", stderr.getvalue())

    def test_main_exits_nonzero_when_positional_script_path_cannot_be_read(self):
        conn = FakeConn()

        with tempfile.TemporaryDirectory() as tmpdir:
            missing = Path(tmpdir) / "missing.sql"
            with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)):
                with mock.patch("sys.argv", ["mssql.py", "-U", "sa", "-d", "mydb", str(missing)]):
                    with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                        with self.assertRaises(SystemExit) as exc:
                            MSSQL.main()

        self.assertEqual(exc.exception.code, 1)
        self.assertTrue(conn.closed)
        self.assertIn("Error reading", stderr.getvalue())

    def test_main_two_positionals_are_database_and_sql_file(self):
        conn = FakeConn()

        def fake_build_connection(args):
            self.assertEqual(args.database, "mydb")
            self.assertEqual(args.sql_file, "query.sql")
            return conn, "test", FAKE_DRIVER

        with mock.patch.object(MSSQL, "build_connection", side_effect=fake_build_connection):
            with mock.patch.object(MSSQL, "execute_file") as execute_file:
                with mock.patch("sys.argv", ["mssql.py", "-U", "sa", "mydb", "query.sql"]):
                    MSSQL.main()

        execute_file.assert_called_once()
        self.assertEqual(execute_file.call_args.args[0], "query.sql")
        self.assertTrue(conn.closed)

    def test_main_single_sql_suffix_positional_is_database(self):
        conn = FakeConn()

        def fake_build_connection(args):
            self.assertEqual(args.database, "reporting.sql")
            self.assertEqual(args.sql_file, None)
            return conn, "test", FAKE_DRIVER

        with mock.patch.object(MSSQL, "build_connection", side_effect=fake_build_connection):
            with mock.patch.object(MSSQL, "execute_sql") as execute_sql:
                with mock.patch("sys.argv", ["mssql.py", "-U", "sa", "reporting.sql", "-c", "SELECT 1"]):
                    MSSQL.main()

        execute_sql.assert_called_once()
        self.assertTrue(conn.closed)

    def test_main_single_positional_matching_local_file_is_database(self):
        conn = FakeConn()

        def fake_build_connection(args):
            self.assertEqual(args.database, "prod")
            self.assertEqual(args.sql_file, None)
            return conn, "test", FAKE_DRIVER

        old_cwd = os.getcwd()
        with tempfile.TemporaryDirectory() as tmpdir:
            Path(tmpdir, "prod").write_text("SELECT 1", encoding="utf-8")
            try:
                os.chdir(tmpdir)
                with mock.patch.object(MSSQL, "build_connection", side_effect=fake_build_connection):
                    with mock.patch.object(MSSQL, "execute_sql") as execute_sql:
                        with mock.patch("sys.argv", ["mssql.py", "-U", "sa", "prod", "-c", "SELECT 1"]):
                            MSSQL.main()
            finally:
                os.chdir(old_cwd)

        execute_sql.assert_called_once()
        self.assertTrue(conn.closed)

    def test_main_help_examples_prefer_password_environment_variable(self):
        with mock.patch.object(MSSQL, "build_connection") as build_connection:
            with mock.patch("sys.argv", ["mssql.py", "--help"]):
                with mock.patch("sys.stdout", new=io.StringIO()) as stdout:
                    with self.assertRaises(SystemExit) as exc:
                        MSSQL.main()

        self.assertEqual(exc.exception.code, 0)
        build_connection.assert_not_called()
        help_text = stdout.getvalue()
        normalized_help = " ".join(help_text.split())
        self.assertIn("Set MSSQL_PASSWORD in your environment", help_text)
        self.assertIn("avoid putting secrets on command lines", normalized_help)
        self.assertNotIn("MSSQL_PASSWORD=secret", help_text)
        self.assertNotIn("-W secret", help_text)
        self.assertNotIn("-P secret", help_text)

    def test_main_closes_connection_when_output_open_fails(self):
        conn = FakeConn()

        with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)):
            with mock.patch("builtins.open", side_effect=OSError("nope")):
                with mock.patch("sys.argv", ["mssql.py", "-U", "sa", "-o", "/bad/path.txt"]):
                    with self.assertRaises(SystemExit) as exc:
                        MSSQL.main()

        self.assertEqual(exc.exception.code, 1)
        self.assertTrue(conn.closed)

    def test_dot_help_mentions_jsonl_import_format(self):
        self.assertIn("--format csv|json|jsonl", MSSQL.DOT_HELP)
        self.assertIn("--format csv|json|jsonl", MSSQL.import_data.__doc__)

    # ── transaction_depth resync after mid-batch error ─────────────────────

    def test_execute_sql_resyncs_transaction_depth_after_mid_batch_error(self):
        class ErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise MSSQL.pymssql.Error("boom")

        class TwoCursorConn(FakeConn):
            """First cursor() call (the batch itself) errors; the second
            (the @@TRANCOUNT resync) succeeds and reports a deeper nesting
            than ctx currently knows about."""

            def __init__(self, trancount):
                super().__init__(cursor=None)
                self._trancount = trancount
                self._calls = 0

            def cursor(self):
                self._calls += 1
                if self._calls == 1:
                    return ErrorCursor()
                return FakeCursor(
                    [{"description": [("x",)], "rows": [(self._trancount,)], "rowcount": 1}]
                )

        conn = TwoCursorConn(trancount=2)
        ctx = {"conn": conn, "output": io.StringIO(), "transaction_depth": 1, "transaction_open": True}

        ok = MSSQL.execute_sql("BEGIN TRANSACTION; UPDATE t SET x = 1", ctx)

        self.assertFalse(ok)
        self.assertEqual(conn.rollback_count, 0)
        self.assertEqual(ctx["transaction_depth"], 2)
        self.assertTrue(ctx["transaction_open"])

    def test_execute_sql_leaves_depth_unchanged_when_resync_query_fails(self):
        # Same cursor instance is reused for both the failing batch and the
        # resync attempt (simulating a fully dead connection) — resync
        # should fail silently and leave the previously-known depth alone.
        class ErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise MSSQL.pymssql.Error("boom")

        conn = FakeConn(ErrorCursor())
        ctx = {"conn": conn, "output": io.StringIO(), "transaction_depth": 1, "transaction_open": True}

        ok = MSSQL.execute_sql("UPDATE t SET x = 1", ctx)

        self.assertFalse(ok)
        self.assertEqual(conn.rollback_count, 0)
        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])

    # ── .reconnect ───────────────────────────────────────────────────────

    def test_run_dot_command_reconnect_replaces_connection_and_resets_transaction_state(self):
        old_conn = FakeConn()
        new_conn = FakeConn()
        conn_args = types.SimpleNamespace(
            host="", port=0, user="sa", password="", database="", timeout=30,
        )
        ctx = {
            "conn": old_conn,
            "conn_args": conn_args,
            "output": io.StringIO(),
            "transaction_depth": 2,
            "transaction_open": True,
            "savepoints": {"SP1"},
            "connection_usable": False,
        }

        with mock.patch.object(MSSQL, "_connect", return_value=(new_conn, "sa@host:1433", FAKE_DRIVER)):
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                handled = MSSQL.run_dot_command(".reconnect", ctx)

        self.assertTrue(handled)
        self.assertTrue(old_conn.closed)
        self.assertIs(ctx["conn"], new_conn)
        self.assertEqual(ctx["conn_info"], "sa@host:1433")
        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertFalse(ctx["transaction_open"])
        self.assertEqual(ctx["savepoints"], set())
        self.assertTrue(ctx["connection_usable"])
        self.assertIn("Reconnected to: sa@host:1433", stderr.getvalue())

    def test_run_dot_command_reconnect_keeps_old_connection_on_failure(self):
        old_conn = FakeConn()
        conn_args = types.SimpleNamespace(
            host="", port=0, user="sa", password="", database="", timeout=30,
        )
        ctx = {
            "conn": old_conn,
            "conn_args": conn_args,
            "output": io.StringIO(),
            "transaction_depth": 0,
        }

        with mock.patch.object(MSSQL, "_connect", side_effect=MSSQL.pymssql.Error("down")):
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                handled = MSSQL.run_dot_command(".reconnect", ctx)

        self.assertTrue(handled)
        self.assertFalse(old_conn.closed)
        self.assertIs(ctx["conn"], old_conn)
        self.assertIn("Reconnect failed: down", stderr.getvalue())

    def test_run_dot_command_reconnect_without_conn_args_reports_error(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            handled = MSSQL.run_dot_command(".reconnect", ctx)

        self.assertTrue(handled)
        self.assertIn("not available", stderr.getvalue())

    def test_reconnect_is_in_dot_help_and_completer(self):
        self.assertIn(".reconnect", MSSQL.DOT_HELP)

    def test_main_records_conn_args_for_reconnect(self):
        conn = FakeConn()

        def fake_build_connection(args):
            return conn, "test", FAKE_DRIVER

        with mock.patch.object(MSSQL, "build_connection", side_effect=fake_build_connection):
            with mock.patch.object(MSSQL, "interactive_loop") as interactive_loop:
                with mock.patch("sys.argv", ["mssql.py", "-U", "sa"]):
                    with mock.patch("sys.stdin.isatty", return_value=True):
                        MSSQL.main()

        ctx_arg = interactive_loop.call_args[0][0]
        self.assertIsInstance(ctx_arg["conn_args"], object)
        self.assertEqual(ctx_arg["conn_args"].user, "sa")

    def test_main_records_connected_database_for_macros(self):
        driver = {**FAKE_DRIVER, "database": "CallsDb"}
        with mock.patch.object(MSSQL, "build_connection", return_value=(FakeConn(), "test", driver)), \
             mock.patch.object(MSSQL, "interactive_loop") as interactive_loop, \
             mock.patch("sys.argv", ["mssql.py", "-U", "sa"]), \
             mock.patch("sys.stdin.isatty", return_value=True):
            MSSQL.main()
        self.assertEqual(MSSQL._macro_database_key(interactive_loop.call_args[0][0]), "callsdb")

    # ── read_json_data / read_csv_data streaming docs ──────────────────────

    def test_read_json_data_docstring_clarifies_array_is_not_streamed(self):
        self.assertIn("does NOT stream", MSSQL.read_json_data.__doc__)
        self.assertIn("streams", MSSQL.read_csv_data.__doc__)

    def test_read_json_data_rejects_oversized_array_before_parsing(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = Path(tmpdir) / "big.json"
            json_path.write_text('[{"a": 1}, {"a": 2}, {"a": 3}]', encoding="utf-8")
            with mock.patch.object(MSSQL, "MAX_JSON_ARRAY_IMPORT_BYTES", 5):
                with self.assertRaisesRegex(ValueError, "exceeds the"):
                    MSSQL.read_json_data(json_path, 0)

    def test_import_reports_oversized_json_array_as_a_clean_read_error(self):
        metadata = FakeCursor(
            [{"description": [("COLUMN_NAME",)], "rows": [("id", "int", "NO")]}]
        )
        conn = FakeConn(metadata)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = Path(tmpdir) / "big.json"
            json_path.write_text('[{"id": 1}, {"id": 2}, {"id": 3}]', encoding="utf-8")
            with mock.patch.object(MSSQL, "MAX_JSON_ARRAY_IMPORT_BYTES", 5):
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL.import_data(f"{quote_dot_arg(json_path)} dbo.users", ctx)

        self.assertIn("exceeds the", stderr.getvalue())
        self.assertIn("convert to .jsonl", stderr.getvalue())

    # ── --skip beyond end of file warns instead of silently importing 0 ────

    def test_import_jsonl_skip_all_rows_warns_on_stderr(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            jsonl_path = Path(tmpdir) / "users.jsonl"
            jsonl_path.write_text('{"id":1}\n', encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(jsonl_path)} dbo.users --format jsonl --skip 1", ctx)

        self.assertIn("Warning: --skip 1 leaves no rows", stderr.getvalue())

    def test_import_json_skip_all_rows_warns_on_stderr(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = Path(tmpdir) / "users.json"
            json_path.write_text('[{"id":1}]', encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(json_path)} dbo.users --format json --skip 1", ctx)

        self.assertIn("Warning: --skip 1 leaves no rows", stderr.getvalue())

    # ── cross-platform: dot-command argument tokenizing ─────────────────────

    def test_split_dot_command_args_posix_strips_quotes(self):
        with mock.patch.object(MSSQL.os, "name", "posix"):
            self.assertEqual(
                MSSQL._split_dot_command_args('"my file.csv" dbo.users'),
                ["my file.csv", "dbo.users"],
            )

    def test_split_dot_command_args_windows_strips_quotes_and_keeps_backslashes(self):
        with mock.patch.object(MSSQL.os, "name", "nt"):
            self.assertEqual(
                MSSQL._split_dot_command_args(r'"C:\data\my file.csv" dbo.users'),
                [r"C:\data\my file.csv", "dbo.users"],
            )

    def test_split_dot_command_args_windows_preserves_unquoted_backslash_path(self):
        with mock.patch.object(MSSQL.os, "name", "nt"):
            self.assertEqual(
                MSSQL._split_dot_command_args(r"C:\data\file.csv dbo.users"),
                [r"C:\data\file.csv", "dbo.users"],
            )

    def test_split_dot_command_args_windows_preserves_single_quoted_paths(self):
        paths = [
            r"C:\data\my file.csv",
            r"\\server\share\my file.csv",
            r"\\?\C:\data\my file.csv",
            "C:\\data\\",
        ]
        with mock.patch.object(MSSQL, "os", types.SimpleNamespace(name="nt")):
            for path in paths:
                with self.subTest(path=path):
                    self.assertEqual(
                        MSSQL._split_dot_command_args(f"'{path}' dbo.users"),
                        [path, "dbo.users"],
                    )

    def test_split_dot_command_args_windows_preserves_query_and_null_marker(self):
        with mock.patch.object(MSSQL, "os", types.SimpleNamespace(name="nt")):
            self.assertEqual(
                MSSQL._split_dot_command_args(
                    r'''--query 'SELECT "C:\temp" AS path' --null-as '\N' '''
                ),
                ["--query", r'SELECT "C:\temp" AS path', "--null-as", r"\N"],
            )

    def test_split_dot_command_args_posix_preserves_shell_escapes(self):
        with mock.patch.object(MSSQL, "os", types.SimpleNamespace(name="posix")):
            self.assertEqual(
                MSSQL._split_dot_command_args(r'my\ file.csv "say \"hi\"" \#literal'),
                ["my file.csv", 'say "hi"', "#literal"],
            )

    def test_split_dot_command_args_rejects_unmatched_quotes_on_both_platforms(self):
        for platform in ("nt", "posix"):
            with self.subTest(platform=platform):
                with mock.patch.object(MSSQL, "os", types.SimpleNamespace(name=platform)):
                    for arg in ("'unterminated", '"unterminated'):
                        with self.assertRaises(ValueError):
                            MSSQL._split_dot_command_args(arg)

    def test_quote_dot_arg_round_trips_paths_on_both_platforms(self):
        paths = [
            "/tmp/Scott O'Brien/my file.csv",
            r"C:\Scott O'Brien\my file.csv",
            r"\\server\share\my file.csv",
        ]
        for platform in ("nt", "posix"):
            with mock.patch.object(MSSQL, "os", types.SimpleNamespace(name=platform)):
                for path in paths:
                    with self.subTest(platform=platform, path=path):
                        self.assertEqual(
                            MSSQL._split_dot_command_args(quote_dot_arg(path)), [path]
                        )

    def test_import_json_accepts_path_with_spaces_and_quotes(self):
        cursor = FakeCursor([{
            "description": [("COLUMN_NAME",), ("DATA_TYPE",), ("IS_NULLABLE",)],
            "rows": [("id", "int", "NO")],
        }])
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}
        with tempfile.TemporaryDirectory(prefix="mssql import ") as tmpdir:
            json_path = Path(tmpdir) / "users 'copy'.json"
            json_path.write_text('[{"id":1}]', encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()):
                MSSQL.import_data(f"{quote_dot_arg(json_path)} dbo.users", ctx)

        self.assertEqual(cursor.executed[-1], (
            "INSERT INTO [dbo].[users] ([id]) VALUES (%s)", [(1,)]
        ))
        self.assertEqual(conn.commit_count, 1)

    def test_read_dot_command_accepts_quoted_windows_path(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}

        with mock.patch.object(MSSQL.os, "name", "nt"):
            with mock.patch.object(MSSQL, "execute_file") as execute_file:
                handled = MSSQL.run_dot_command(r'.read "C:\scripts\my query.sql"', ctx)

        self.assertTrue(handled)
        execute_file.assert_called_once_with(r"C:\scripts\my query.sql", ctx)

    # ── cross-platform: non-console stdout/stderr encoding ──────────────────

    def test_main_hardens_stdout_stderr_encoding(self):
        conn = FakeConn()

        with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)):
            with mock.patch.object(MSSQL, "interactive_loop"):
                with mock.patch("sys.argv", ["mssql.py", "-U", "sa"]):
                    with mock.patch("sys.stdin.isatty", return_value=True):
                        with mock.patch.object(sys.stdout, "reconfigure") as out_reconfig:
                            with mock.patch.object(sys.stderr, "reconfigure") as err_reconfig:
                                MSSQL.main()

        out_reconfig.assert_called_once_with(encoding="utf-8", errors="replace", newline="")
        err_reconfig.assert_called_once_with(encoding="utf-8", errors="replace", newline="")

    def test_csv_stdout_round_trips_windows_newlines_and_unicode(self):
        rows = [("café",), ("first\r\nsecond",), ("last",)]

        class StreamCursor(FakeCursor):
            def __init__(self):
                super().__init__([{"description": [("value",)]}])
                self.chunks = [rows[:2], rows[2:]]

            def fetchmany(self, size):
                return self.chunks.pop(0) if self.chunks else []

        for operation in ("print", "stream", "export"):
            with self.subTest(operation=operation):
                raw = io.BytesIO()
                # Model Windows stdout's default CRLF translation on any OS.
                with io.TextIOWrapper(raw, encoding="cp1252", newline="\r\n") as out:
                    with mock.patch("sys.stdout", out), mock.patch("sys.stderr", io.StringIO()):
                        MSSQL._harden_console_encoding()
                        cursor = StreamCursor()
                        ctx = {"conn": FakeConn(cursor), "output": out,
                               "mode": "csv", "rowcount": False}
                        if operation == "print":
                            MSSQL.print_results(rows, ["value"], ctx)
                        elif operation == "stream":
                            MSSQL.print_results_stream(cursor, ["value"], ctx)
                        else:
                            MSSQL.export_data("dbo.users - --format csv", ctx)
                        out.flush()
                        data = raw.getvalue()

                self.assertNotIn(b"\r\r\n", data)
                parsed = list(MSSQL.csv.reader(io.StringIO(data.decode("utf-8"), newline="")))
                self.assertEqual(parsed, [["value"], ["café"], ["first\r\nsecond"], ["last"]])

    def test_harden_console_encoding_ignores_streams_without_reconfigure(self):
        # io.StringIO (used throughout this test suite as a stand-in stream)
        # has no reconfigure() method — must not raise.
        with mock.patch("sys.stdout", new=io.StringIO()):
            with mock.patch("sys.stderr", new=io.StringIO()):
                MSSQL._harden_console_encoding()  # no exception

    def test_import_csv_skip_all_rows_does_not_warn(self):
        # CSV always has file_cols from the header regardless of --skip, so
        # the json/jsonl-specific warning must not fire here.
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [
                        ("id", "int", "NO"),
                    ],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "users.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --skip 1", ctx)

        self.assertNotIn("Warning: --skip", stderr.getvalue())

    # ── I/O recovery and resource bounds ──────────────────────────────────

    def test_read_csv_data_closes_file_when_header_parser_fails(self):
        source = io.StringIO("id\n")

        with mock.patch("builtins.open", return_value=source):
            with mock.patch.object(MSSQL, "_iter_csv_records", side_effect=MSSQL.csv.Error("bad header")):
                with self.assertRaises(MSSQL.csv.Error):
                    MSSQL.read_csv_data("rows.csv", False, ",", 0, [])

        self.assertTrue(source.closed)

    def test_close_row_source_on_unstarted_generator_still_closes_file(self):
        # A bare generator's own try/finally only runs once next() has been
        # called at least once; close()ing (or GC'ing) one that never
        # started is a documented no-op that skips the finally entirely.
        # read_csv_data/read_json_data(jsonl) must not depend on that, since
        # import_data's column-validation gate calls _close_row_source
        # before ever iterating the row source when validation fails.
        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id,bogus\n1,x\n", encoding="utf-8")
            row_gen, columns = MSSQL.read_csv_data(str(csv_path), False, ",", 0, [])
            MSSQL._close_row_source(row_gen)
            self.assertTrue(row_gen._file.closed)

            jsonl_path = Path(tmpdir) / "rows.jsonl"
            jsonl_path.write_text('{"id": 1, "bogus": "x"}\n', encoding="utf-8")
            row_gen, columns = MSSQL.read_json_data(str(jsonl_path), 0, fmt="jsonl")
            MSSQL._close_row_source(row_gen)
            self.assertTrue(row_gen._file.closed)

    def test_import_column_validation_failure_closes_csv_file_before_iteration(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "users.csv"
            # "bogus" isn't a real column on dbo.users, so import_data's
            # column-validation check must reject this before the row
            # source is ever iterated.
            csv_path.write_text("id,bogus\n1,x\n", encoding="utf-8")

            opened = []
            real_open = open

            def tracking_open(*args, **kwargs):
                fh = real_open(*args, **kwargs)
                if args and str(args[0]) == str(csv_path):
                    opened.append(fh)
                return fh

            with mock.patch("builtins.open", side_effect=tracking_open):
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users", ctx)

        self.assertIn("column(s) not found", stderr.getvalue())
        self.assertEqual(len(opened), 1)
        self.assertTrue(opened[0].closed, "CSV file handle leaked past a column-validation failure")

    def test_import_column_validation_failure_closes_jsonl_file_before_iteration(self):
        cursor = FakeCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            jsonl_path = Path(tmpdir) / "users.jsonl"
            jsonl_path.write_text('{"id": 1, "bogus": "x"}\n', encoding="utf-8")

            opened = []
            real_open = open

            def tracking_open(*args, **kwargs):
                fh = real_open(*args, **kwargs)
                if args and str(args[0]) == str(jsonl_path):
                    opened.append(fh)
                return fh

            with mock.patch("builtins.open", side_effect=tracking_open):
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL.import_data(f"{quote_dot_arg(jsonl_path)} dbo.users", ctx)

        self.assertIn("column(s) not found", stderr.getvalue())
        self.assertEqual(len(opened), 1)
        self.assertTrue(opened[0].closed, "JSONL file handle leaked past a column-validation failure")

    def test_import_skip_does_not_retry_failed_batch_in_explicit_transaction(self):
        class FailingImportCursor(FakeCursor):
            def executemany(self, sql, params_seq):
                self.executed.append((sql, list(params_seq)))
                raise MSSQL.pymssql.Error("batch fail")

        metadata = FailingImportCursor(
            [{"description": [("COLUMN_NAME",)], "rows": [("id", "int", "NO")]}]
        )
        state_cursor = FakeCursor(
            [{"description": [("XACT_STATE",), ("TRANCOUNT",)], "rows": [(-1, 1)]}]
        )

        class ExplicitTransactionConn(FakeConn):
            def __init__(self):
                super().__init__(metadata)
                self.calls = 0

            def cursor(self):
                self.calls += 1
                return metadata if self.calls == 1 else state_cursor

        conn = ExplicitTransactionConn()
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 1,
            "transaction_open": True,
        }
        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --on-error skip", ctx)

        self.assertEqual(conn.rollback_count, 0)
        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])
        self.assertIn("cannot safely retry", stderr.getvalue())
        attempts = [e for e in metadata.executed if e[0].startswith(("INSERT", "BEGIN TRY"))]
        self.assertEqual(len(attempts), 1)

    def test_resync_transaction_state_tolerates_single_column_cursor(self):
        # The XACT_STATE()/@@TRANCOUNT query always returns 2 columns against
        # a real server; the single-column branch exists only to tolerate
        # minimal test/cursor adapters exposing just @@TRANCOUNT, and had no
        # test driving it directly.
        cursor = FakeCursor([{"description": [("TRANCOUNT",)], "rows": [(3,)]}])
        conn = FakeConn(cursor)
        ctx = {"transaction_depth": 0, "transaction_open": False, "savepoints": {"sp1"}}

        xact_state = MSSQL._resync_transaction_state(conn, ctx)

        self.assertIsNone(xact_state)
        self.assertEqual(ctx["transaction_depth"], 3)
        self.assertTrue(ctx["transaction_open"])
        self.assertEqual(ctx["savepoints"], {"sp1"})

    def test_resync_transaction_state_single_column_zero_clears_savepoints(self):
        cursor = FakeCursor([{"description": [("TRANCOUNT",)], "rows": [(0,)]}])
        conn = FakeConn(cursor)
        ctx = {"transaction_depth": 1, "transaction_open": True, "savepoints": {"sp1"}}

        xact_state = MSSQL._resync_transaction_state(conn, ctx)

        self.assertIsNone(xact_state)
        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertFalse(ctx["transaction_open"])
        self.assertEqual(ctx["savepoints"], set())

    def test_execute_sql_reports_rollback_failure_without_masking_query_error(self):
        class ErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise MSSQL.pymssql.Error("query lost")

        class RollbackErrorConn(FakeConn):
            def rollback(self):
                raise MSSQL.pymssql.Error("connection gone")

        ctx = {"conn": RollbackErrorConn(ErrorCursor()), "output": io.StringIO()}
        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            self.assertFalse(MSSQL.execute_sql("UPDATE t SET x = 1", ctx))

        self.assertFalse(ctx["connection_usable"])
        self.assertIn("Rollback failed after SQL execution error", stderr.getvalue())
        self.assertIn("Error: query lost", stderr.getvalue())

    def test_execute_file_rejects_oversized_input_before_execution(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO()}
        with tempfile.TemporaryDirectory() as tmpdir:
            sql_path = Path(tmpdir) / "large.sql"
            sql_path.write_bytes(b"SELECT")
            with mock.patch.object(MSSQL, "MAX_SQL_INPUT_BYTES", 5):
                with mock.patch.object(MSSQL, "execute_sql") as execute_sql:
                    with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                        ok = MSSQL.execute_file(sql_path, ctx)

        self.assertFalse(ok)
        execute_sql.assert_not_called()
        self.assertIn("exceeds the", stderr.getvalue())

    def test_split_batches_rejects_excessive_go_repeat_count(self):
        with mock.patch.object(MSSQL, "MAX_GO_REPEAT_COUNT", 2):
            with self.assertRaisesRegex(ValueError, "repeat count 3 exceeds"):
                MSSQL.split_batches("SELECT 1\nGO 3")

    # ── Auto-commit for EXEC batches ──────────────────────────────────────

    def test_starts_with_data_change_statement_detects_exec_forms(self):
        self.assertTrue(MSSQL._starts_with_data_change_statement("EXEC dbo.p"))
        self.assertTrue(MSSQL._starts_with_data_change_statement("EXECUTE dbo.p @x = 1"))
        self.assertFalse(MSSQL._starts_with_data_change_statement("SELECT 'EXEC dbo.p'"))

    def test_execute_sql_commits_exec_that_returns_result_set(self):
        # A proc doing DML with SET NOCOUNT ON and a final SELECT yields only
        # a result set; its writes must still be committed.
        cursor = FakeCursor([{"description": [("id",)], "rows": [(1,)]}])
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        self.assertTrue(MSSQL.execute_sql("EXEC dbo.ArchiveOrders", ctx))

        self.assertEqual(conn.commit_count, 1)
        self.assertEqual(conn.rollback_count, 0)

    def test_execute_sql_commits_before_reraising_broken_pipe_from_result_output(self):
        # A batch with DML followed by a SELECT whose printed output hits a
        # broken pipe (e.g. `| head`) must still commit the DML — the
        # statements already ran server-side, and closing the connection
        # without committing would silently roll them back.
        class BrokenAfterFirstWrite:
            def __init__(self):
                self.calls = 0

            def write(self, s):
                self.calls += 1
                if self.calls > 1:
                    raise BrokenPipeError("simulated broken pipe")

            def flush(self):
                pass

        cursor = FakeCursor([
            {"description": None, "rowcount": 3},
            {"description": [("id",)], "rows": [(1,)]},
        ])
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": BrokenAfterFirstWrite(), "savepoints": set()}

        # fake_pymssql.Error is the builtin Exception (see load_mssql_module),
        # which would make `except DBError` swallow the re-raised
        # BrokenPipeError too and mask exactly the bug this test guards
        # against. Real pymssql.Error/pyodbc.Error are unrelated to OSError,
        # so narrow DBError to something realistic for this assertion.
        with mock.patch.object(MSSQL, "DBError", (FakePyodbcError,)):
            with self.assertRaises(BrokenPipeError):
                MSSQL.execute_sql("UPDATE t SET x = 1; SELECT id FROM t", ctx)

        self.assertEqual(conn.commit_count, 1)
        self.assertEqual(cursor.close_count, 1)

    def test_output_failure_drains_results_and_observes_later_database_errors(self):
        for driver in ("pymssql", "pyodbc"):
            for explicit in (False, True):
                for output_failure in ("format", "write"):
                    late_errors = (None, "nextset", "fetch")
                    if output_failure == "write":
                        late_errors += ("current_fetch",)
                    for late_error in late_errors:
                        with self.subTest(driver=driver, explicit=explicit,
                                          output_failure=output_failure, late_error=late_error):
                            conn = PymssqlTransactionConn() if driver == "pymssql" else OdbcTransactionConn()
                            ctx = self._transaction_ctx(conn=conn)
                            ctx["driver_name"] = driver
                            if explicit:
                                self.assertTrue(MSSQL.execute_sql("BEGIN TRAN", ctx))
                            ctx["mode"] = "json" if output_failure == "format" else "csv"
                            if output_failure == "write":
                                ctx["output"].write = mock.Mock(side_effect=OSError("output unavailable"))
                            factory = conn.cursor
                            events = []
                            sql = "INSERT INTO t VALUES (2); SELECT id FROM t; SELECT id FROM t"
                            def result_cursor():
                                cursor = factory()
                                execute = cursor.execute
                                def execute_batch(statement, params=()):
                                    if statement != sql:
                                        return execute(statement, params)
                                    execute("INSERT INTO t VALUES (2)")
                                    cursor.description = [("id",), ("id",)] if output_failure == "format" else [("id",)]
                                    result_index = 0
                                    remaining = [[[(2,)]], [[(3,)], [(4,)]]]
                                    def fetchall():
                                        remaining[0] = []
                                        return [(2, 2)]
                                    def fetchmany(size):
                                        self.assertEqual(size, MSSQL.RESULT_CHUNK_ROWS)
                                        events.append(("fetch", result_index))
                                        if result_index == 0 and not remaining[0] and late_error == "current_fetch":
                                            raise conn.error_type("late current_fetch failure")
                                        if result_index == 1 and late_error == "fetch":
                                            raise conn.error_type("late fetch failure")
                                        return remaining[result_index].pop(0) if remaining[result_index] else []
                                    def nextset():
                                        nonlocal result_index
                                        events.append(("nextset", result_index))
                                        if result_index == 0 and late_error == "nextset":
                                            raise conn.error_type("late nextset failure")
                                        if result_index == 1:
                                            return None
                                        result_index = 1
                                        cursor.description = [("id",)]
                                        return True
                                    cursor.fetchall = fetchall
                                    cursor.fetchmany = fetchmany
                                    cursor.nextset = nextset
                                cursor.execute = execute_batch
                                return cursor
                            conn.cursor = result_cursor
                            commit = conn.commit
                            def commit_after_results():
                                events.append(("commit", None))
                                commit()
                            conn.commit = commit_after_results
                            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                                if late_error:
                                    self.assertFalse(MSSQL.execute_sql(sql, ctx))
                                    self.assertIn("late " + late_error + " failure", stderr.getvalue())
                                    self.assertEqual(conn.commit_count, 0)
                                else:
                                    error_type = MSSQL.ResultFormatError if output_failure == "format" else OSError
                                    with self.assertRaises(error_type):
                                        MSSQL.execute_sql(sql, ctx)
                                    self.assertIn(("nextset", 1), events)
                                    if not explicit:
                                        self.assertEqual(events[-1], ("commit", None))
                            if late_error != "current_fetch":
                                self.assertIn(("nextset", 0), events)
                            self.assertEqual(conn.durable, [2] if not explicit and late_error is None else [])
                            self.assertEqual(conn.pending, [2] if explicit else [])
                            self.assertEqual(conn.depth, int(explicit))
                            if output_failure == "write":
                                self.assertEqual(ctx["output"].write.call_count, 1)

    def test_execute_sql_does_not_commit_exec_inside_explicit_transaction(self):
        cursor = FakeCursor([{"description": [("id",)], "rows": [(1,)]}])
        conn = FakeConn(cursor)
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 1,
            "savepoints": set(),
        }

        self.assertTrue(MSSQL.execute_sql("EXEC dbo.ArchiveOrders", ctx))

        self.assertEqual(conn.commit_count, 0)

    def test_export_still_rejects_exec_query(self):
        cursor = FakeCursor([{"description": [("id",)], "rows": []}])
        conn = FakeConn(cursor)
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "out.csv"
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.export_data(f'- {quote_dot_arg(csv_path)} --format csv --query "EXEC dbo.p"', ctx)
            self.assertFalse(csv_path.exists())

        self.assertEqual(cursor.executed, [])
        self.assertIn("--query must be a read-only SELECT statement", stderr.getvalue())

    # ── REPL survives Ctrl-C during execution ─────────────────────────────

    def test_interactive_loop_survives_keyboard_interrupt_during_query(self):
        conn = FreshCursorConn(
            lambda: [
                {"description": [("XACT_STATE",), ("TRANCOUNT",)], "rows": [(1, 2)]}
            ]
        )
        ctx = {
            "conn": conn,
            "output": io.StringIO(),
            "transaction_depth": 0,
            "savepoints": set(),
        }
        inputs = iter(["UPDATE t SET x = 1;", EOFError()])

        def fake_input(prompt):
            value = next(inputs)
            if isinstance(value, BaseException):
                raise value
            return value

        with mock.patch("builtins.input", side_effect=fake_input):
            with mock.patch.object(
                MSSQL, "execute_sql", side_effect=KeyboardInterrupt
            ) as execute_sql:
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL.interactive_loop(ctx)

        execute_sql.assert_called_once()
        self.assertIn("Interrupted.", stderr.getvalue())
        # Transaction tracking is resynced from the server, not guessed.
        self.assertEqual(ctx["transaction_depth"], 2)
        self.assertTrue(ctx["transaction_open"])

    def test_interactive_loop_survives_keyboard_interrupt_during_go_batch(self):
        conn = FreshCursorConn(
            lambda: [
                {"description": [("XACT_STATE",), ("TRANCOUNT",)], "rows": [(0, 0)]}
            ]
        )
        ctx = {"conn": conn, "output": io.StringIO()}
        inputs = iter(["SELECT 1", "GO 3", EOFError()])

        def fake_input(prompt):
            value = next(inputs)
            if isinstance(value, BaseException):
                raise value
            return value

        with mock.patch("builtins.input", side_effect=fake_input):
            with mock.patch.object(
                MSSQL, "execute_sql", side_effect=KeyboardInterrupt
            ) as execute_sql:
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL.interactive_loop(ctx)

        execute_sql.assert_called_once()
        self.assertIn("Interrupted.", stderr.getvalue())

    def test_interactive_loop_survives_keyboard_interrupt_during_dot_command(self):
        conn = FreshCursorConn(
            lambda: [
                {"description": [("XACT_STATE",), ("TRANCOUNT",)], "rows": [(0, 0)]}
            ]
        )
        ctx = {"conn": conn, "output": io.StringIO()}
        inputs = iter([".export dbo.big out.csv", EOFError()])

        def fake_input(prompt):
            value = next(inputs)
            if isinstance(value, BaseException):
                raise value
            return value

        with mock.patch("builtins.input", side_effect=fake_input):
            with mock.patch.object(
                MSSQL, "run_dot_command", side_effect=KeyboardInterrupt
            ):
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL.interactive_loop(ctx)

        self.assertIn("Interrupted.", stderr.getvalue())

    # ── Export temp-file cleanup on uncaught exceptions ───────────────────

    def test_export_removes_temp_file_on_keyboard_interrupt(self):
        class InterruptCursor(FakeCursor):
            def __init__(self):
                super().__init__([{"description": [("id",)], "rows": []}])

            def fetchmany(self, size):
                raise KeyboardInterrupt()

        conn = FakeConn(InterruptCursor())
        ctx = {"conn": conn}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "out.csv"
            csv_path.write_text("old\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()):
                with self.assertRaises(KeyboardInterrupt):
                    MSSQL.export_data(f"dbo.users {quote_dot_arg(csv_path)} --format csv", ctx)

            # Existing file untouched, and no stray .tmp file left behind.
            self.assertEqual(csv_path.read_text(encoding="utf-8"), "old\n")
            self.assertEqual([path.name for path in export_files(tmpdir)], ["out.csv"])

    # ── Streaming output for row-independent modes ────────────────────────

    def test_execute_sql_streams_csv_mode_in_chunks_without_fetchall(self):
        class StreamCursor(FakeCursor):
            def __init__(self):
                super().__init__([{"description": [("id",), ("name",)]}])
                self.chunks = [[(1, "Alice")], [(2, "Bob")]]

            def fetchmany(self, size):
                return self.chunks.pop(0) if self.chunks else []

            def fetchall(self):
                raise AssertionError("csv mode must stream, not fetchall")

        out = io.StringIO()
        ctx = {
            "conn": FakeConn(StreamCursor()),
            "output": out,
            "mode": "csv",
            "headers": True,
            "rowcount": True,
        }

        self.assertTrue(MSSQL.execute_sql("SELECT id, name FROM t", ctx))

        # Header once, rows across chunks, row count from the running total.
        self.assertEqual(out.getvalue(), "id,name\r\n1,Alice\n2,Bob\n")

    def test_execute_sql_streaming_insert_mode_matches_non_streamed_output(self):
        class StreamCursor(FakeCursor):
            def __init__(self, chunks):
                super().__init__([{"description": [("id",)]}])
                self.chunks = list(chunks)

            def fetchmany(self, size):
                return self.chunks.pop(0) if self.chunks else []

            def fetchall(self):
                raise AssertionError("insert mode must stream, not fetchall")

        out = io.StringIO()
        ctx = {
            "conn": FakeConn(StreamCursor([[(1,)], [(2,)]])),
            "output": out,
            "mode": "insert",
            "insert_table": "[dbo].[t]",
            "rowcount": True,
        }
        MSSQL.execute_sql("SELECT id FROM t", ctx)
        self.assertEqual(
            out.getvalue(),
            "INSERT INTO [dbo].[t] ([id]) VALUES (1);\n"
            "INSERT INTO [dbo].[t] ([id]) VALUES (2);\n",
        )

        out = io.StringIO()
        ctx = {
            "conn": FakeConn(StreamCursor([])),
            "output": out,
            "mode": "insert",
            "insert_table": "[dbo].[t]",
            "rowcount": True,
        }
        MSSQL.execute_sql("SELECT id FROM t", ctx)
        self.assertEqual(out.getvalue(), "-- (no rows)\n")

    # ── Import error messages carry true source row numbers ───────────────

    def test_mysql_streaming_output_errors_drain_results_and_recover(self):
        for later_error in (None, "deadlock", "lost_connection"):
            with self.subTest(later_error=later_error):
                ctx = self._transaction_ctx(mysql=True)
                conn = ctx["conn"]
                with mock.patch("sys.stderr", new=io.StringIO()):
                    MSSQL.execute_sql("BEGIN TRAN", ctx)
                    MSSQL.execute_sql("INSERT INTO t VALUES (9)", ctx)
                factory = conn.cursor
                drained = []

                class StreamingCursor(FakeCursor):
                    def __init__(self):
                        super().__init__([{"description": [("id",)]}])
                        self.rows = iter([(1,), (2,), (3,)])

                    def fetchmany(self, size):
                        # Deliver small chunks to ensure output fails before EOF.
                        chunk = list(itertools.islice(self.rows, 1))
                        drained.extend(chunk)
                        if not chunk:
                            conn.refresh_status()
                        return chunk

                    def nextset(self):
                        if later_error == "deadlock":
                            conn.discard()
                            raise FakePymysqlError(1213, "late deadlock")
                        if later_error == "lost_connection":
                            conn.closed = True
                            raise FakePymysqlError(MSSQL.MYSQL_CR_SERVER_LOST, "socket read timed out")
                        return None

                stream = StreamingCursor()

                def choose_cursor(cursor_class=None):
                    if cursor_class is not None:
                        self.assertIs(cursor_class, MSSQL.pymysql.cursors.SSCursor)
                        return stream
                    return factory()

                conn.cursor = choose_cursor
                ctx["mode"] = "csv"
                ctx["output"] = mock.Mock(write=mock.Mock(side_effect=OSError("output failed")))
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr, \
                     mock.patch.object(MSSQL, "_mysql_kill_running_query", return_value=True) as cancel:
                    if later_error is None:
                        with self.assertRaisesRegex(OSError, "output failed"):
                            MSSQL.execute_sql("SELECT id FROM t", ctx)
                        self.assertEqual(conn.pending, [9])
                        self.assertEqual(ctx["transaction_depth"], 1)
                    else:
                        self.assertFalse(MSSQL.execute_sql("SELECT id FROM t", ctx))
                        if later_error == "deadlock":
                            self.assertEqual(ctx["transaction_depth"], 0)
                            self.assertEqual(conn.pending, [])
                            self.assertIn("late deadlock", stderr.getvalue())
                        else:
                            self.assertFalse(ctx["connection_usable"])
                            cancel.assert_called_once_with(ctx)
                    if later_error != "lost_connection":
                        cancel.assert_not_called()
                self.assertEqual(drained, [(1,), (2,), (3,)])
                self.assertEqual(stream.close_count, 1)

    def test_mysql_export_close_failures_preserve_output_and_recover(self):
        for append in (False, True):
            for interruption in (False, True):
                with self.subTest(append=append, interruption=interruption), tempfile.TemporaryDirectory() as tmpdir:
                    ctx = self._transaction_ctx(mysql=True)
                    conn = ctx["conn"]
                    with mock.patch("sys.stderr", new=io.StringIO()):
                        MSSQL.execute_sql("BEGIN TRAN", ctx)
                    factory = conn.cursor
                    stream = FakeCursor([{"description": [("id",)]}])
                    stream.fetchmany = mock.Mock(return_value=[(1,)])

                    def close():
                        conn.discard()
                        if interruption:
                            raise KeyboardInterrupt
                        raise FakePymysqlError(1213, "deadlock while draining")

                    stream.close = mock.Mock(side_effect=close)
                    conn.cursor = lambda cursor_class=None: stream if cursor_class is not None else factory()
                    target = Path(tmpdir) / "out.csv"
                    original = "id\n0\n"
                    target.write_text(original, encoding="utf-8")
                    command = f"t {quote_dot_arg(target)}" + (" --append" if append else "")
                    with mock.patch("sys.stderr", new=io.StringIO()) as stderr, \
                         mock.patch.object(MSSQL, "_csv_export_line", side_effect=OSError("output failed")):
                        if interruption:
                            with self.assertRaises(KeyboardInterrupt):
                                MSSQL.export_data(command, ctx)
                            MSSQL._handle_repl_interrupt(ctx)
                        else:
                            MSSQL.export_data(command, ctx)
                            self.assertIn("deadlock while draining", stderr.getvalue())
                    self.assertEqual(ctx["transaction_depth"], 0)
                    self.assertEqual(target.read_text(encoding="utf-8"), original)
                    self.assertEqual(export_files(tmpdir), [target])
                    stream.close.assert_called_once()

    def test_mysql_streaming_cursors_read_rows_lazily(self):
        for operation in ("export", "csv", "line", "insert"):
            with self.subTest(operation=operation), tempfile.TemporaryDirectory() as tmpdir:
                row_count = 1201
                requests = []
                produced = 0

                class LazyCursor(FakeCursor):
                    def __init__(self):
                        super().__init__([{"description": [("id",)]}])

                    def execute(self, sql, params=()):
                        self.executed.append((sql, params))
                        self.rows = iter((i,) for i in range(row_count))

                    def fetchall(self):
                        raise AssertionError("streaming must not fetch all rows")

                    def fetchmany(self, size):
                        nonlocal produced
                        requests.append(size)
                        chunk = list(itertools.islice(self.rows, size))
                        produced += len(chunk)
                        return chunk

                cursor = LazyCursor()
                conn = FakeConn(cursor)
                conn.server_status = 2

                def choose_cursor(cursor_class=None):
                    self.assertIs(cursor_class, MSSQL.pymysql.cursors.SSCursor)
                    self.assertEqual(produced, 0)
                    return cursor

                conn.cursor = mock.Mock(side_effect=choose_cursor)
                output = io.StringIO()
                ctx = {"conn": conn, "dialect": "mysql", "driver_name": "pymysql",
                       "mode": operation, "rowcount": False, "output": output,
                       "insert_table": "`t`"}
                with mock.patch("sys.stderr", new=io.StringIO()):
                    if operation == "export":
                        target = Path(tmpdir) / "out.csv"
                        MSSQL.export_data(f"t {quote_dot_arg(target)} --chunk 17", ctx)
                        text = target.read_text(encoding="utf-8")
                    else:
                        self.assertTrue(MSSQL.execute_sql("SELECT id FROM t", ctx))
                        text = output.getvalue()
                self.assertEqual(produced, row_count)
                self.assertEqual(set(requests), {17 if operation == "export" else MSSQL.RESULT_CHUNK_ROWS})
                self.assertIn("1200", text)
                self.assertEqual(cursor.close_count, 1)
                self.assertEqual(ctx.get("transaction_depth", 0), 0)

    def test_import_skip_reports_source_row_numbers_after_validation_skips(self):
        class ImportCursor(FakeCursor):
            def executemany(self, sql, params_seq):
                self.executed.append((sql, list(params_seq)))
                raise MSSQL.pymssql.Error("batch fail")

            def execute(self, sql, params=()):
                self.executed.append((sql, params))
                if sql.startswith("INSERT") and params == ("1",):
                    raise MSSQL.pymssql.Error("row fail")

        cursor = ImportCursor(
            [
                {
                    "description": [
                        ("COLUMN_NAME",),
                        ("DATA_TYPE",),
                        ("IS_NULLABLE",),
                    ],
                    "rows": [("id", "int", "NO")],
                }
            ]
        )
        conn = FakeConn(cursor)
        ctx = {"conn": conn, "output": io.StringIO()}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            # Row 2 is validation-skipped (wrong column count), so the DB
            # error on row 1 must not be misattributed to another row.
            csv_path.write_text("id\n1\n2,extra\n3\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} dbo.users --on-error skip", ctx)

        self.assertIn("Skipped row 1: row fail", stderr.getvalue())
        self.assertNotIn("Skipped row 2: row fail", stderr.getvalue())
        self.assertIn("Row 2: expected 1 columns from CSV header, got 2", stderr.getvalue())


    # ── MySQL (--mysql, pymysql) ───────────────────────────────────────────

    def _mysql_args(self, **overrides):
        values = dict(
            host="", port=0, user="", password=None, database="",
            timeout=5, query_timeout=17, mysql=True, trusted_connection=False,
        )
        values.update(overrides)
        return types.SimpleNamespace(**values)

    def test_connect_mysql_builds_expected_connection_and_metadata(self):
        env = {
            "MYSQL_HOST": "my.example", "MYSQL_USER": "app",
            "MYSQL_PASSWORD": "pw", "MYSQL_DATABASE": "appdb",
        }
        conn = object()
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch.object(MSSQL.pymysql, "connect", return_value=conn) as connect:
                result, conn_info, driver = MSSQL._connect(self._mysql_args())

        self.assertIs(result, conn)
        kwargs = connect.call_args.kwargs
        self.assertEqual(kwargs["host"], "my.example")
        self.assertEqual(kwargs["port"], 3306)
        self.assertEqual(kwargs["user"], "app")
        self.assertEqual(kwargs["password"], b"pw")
        self.assertEqual(kwargs["database"], "appdb")
        self.assertEqual(kwargs["connect_timeout"], 5)
        self.assertEqual(kwargs["read_timeout"], 17)
        self.assertEqual(kwargs["charset"], "utf8mb4")
        self.assertIs(kwargs["autocommit"], True)
        self.assertTrue(kwargs["client_flag"] & MSSQL.MYSQL_CLIENT_MULTI_STATEMENTS)
        self.assertEqual(conn_info, "app@my.example:3306/appdb")
        self.assertEqual(
            driver,
            {"name": "pymysql", "version": "test-pymysql", "paramstyle": "format", "dialect": "mysql",
             "database": "appdb"},
        )

    def test_connect_mysql_does_not_fall_back_to_mssql_env_vars(self):
        env = {"MSSQL_USER": "sa", "MSSQL_PASSWORD": "mssql-secret"}
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch.object(MSSQL.pymysql, "connect") as connect:
                with self.assertRaisesRegex(ValueError, "MYSQL_USER"):
                    MSSQL._connect(self._mysql_args())
        connect.assert_not_called()

    def test_connect_mysql_rejects_invalid_env_port(self):
        with mock.patch.dict(os.environ, {"MYSQL_PORT": "abc"}, clear=True):
            with self.assertRaisesRegex(ValueError, "invalid MYSQL_PORT 'abc'"):
                MSSQL._connect(self._mysql_args(user="app"))

    def test_connect_mysql_requires_pymysql_installed(self):
        with mock.patch.object(MSSQL, "pymysql", None):
            with self.assertRaisesRegex(ValueError, "pymysql is not installed"):
                MSSQL._connect(self._mysql_args(user="app"))

    def test_connect_sql_auth_requires_pymssql_installed(self):
        args = self._mysql_args(user="sa", mysql=False)
        with mock.patch.object(MSSQL, "pymssql", None):
            with self.assertRaisesRegex(ValueError, "pymssql is not installed"):
                MSSQL._connect(args)

    def test_db_error_catches_pymysql_errors(self):
        self.assertIn(FakePymysqlError, MSSQL.DBError)

    def test_main_rejects_mysql_combined_with_trusted_connection(self):
        with mock.patch.object(MSSQL, "build_connection") as build_connection:
            with mock.patch("sys.argv", ["mssql.py", "--mysql", "-E"]):
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    with self.assertRaises(SystemExit) as exc:
                        MSSQL.main()

        self.assertEqual(exc.exception.code, 2)
        build_connection.assert_not_called()
        self.assertIn("--mysql cannot be combined", stderr.getvalue())

    def test_main_mysql_sets_dialect_and_backtick_quotes_insert_table(self):
        cursor = FakeCursor([{"description": [("x",)], "rows": [("C:\\tmp",)]}])
        cursor.fetchmany = lambda size, _rows=[[("C:\\tmp",)], []]: _rows.pop(0)
        conn = FakeConn(cursor)
        conn.server_status = 0
        argv = [
            "mssql.py", "--mysql", "-U", "app", "-c", "SELECT x",
            "--mode", "insert", "--insert-table", "db.t",
        ]
        with mock.patch.object(MSSQL.pymysql, "connect", return_value=conn):
            with mock.patch("sys.argv", argv):
                with mock.patch("sys.stdout", new=io.StringIO()) as stdout:
                    with mock.patch("sys.stderr", new=io.StringIO()):
                        MSSQL.main()

        self.assertIn("INSERT INTO `db`.`t` (`x`) VALUES ('C:\\\\tmp');", stdout.getvalue())

    def test_mysql_identifier_helpers_use_backticks(self):
        self.assertEqual(MSSQL._bracket_table("db.`we``ird`", "mysql"), "`db`.`we``ird`")
        self.assertEqual(MSSQL._quote_identifier_part("a`b", "mysql"), "`a``b`")
        self.assertEqual(MSSQL._qualify_table_parts("t", "dbo", "mysql"), (None, None, "t"))
        self.assertEqual(MSSQL._qualify_table_parts("`my.db`.t", "dbo", "mysql"), (None, "my.db", "t"))
        self.assertEqual(MSSQL._table_ref(None, None, "t", "mysql"), "`t`")
        with self.assertRaisesRegex(ValueError, "Use table or database.table"):
            MSSQL._qualify_table_parts("a.b.c", dialect="mysql")
        self.assertEqual(MSSQL._quote_column_list("a, `b``c`", "mysql"), "`a`, `b``c`")

    def test_sql_literal_mysql_escapes_backslashes_and_empty_binary(self):
        self.assertEqual(MSSQL.sql_literal("C:\\x'y", "mysql"), "'C:\\\\x''y'")
        self.assertEqual(MSSQL.sql_literal("a\x00b", "mysql"), "'a\\0b'")
        self.assertEqual(MSSQL.sql_literal(b"", "mysql"), "X''")
        self.assertEqual(MSSQL.sql_literal(b"\x00\xff", "mysql"), "X'00ff'")
        # SQL Server output is unchanged.
        self.assertEqual(MSSQL.sql_literal("C:\\x'y"), "N'C:\\x''y'")
        self.assertEqual(MSSQL.sql_literal(b"\x00\xff"), "0x00ff")

    def test_mysql_time_values_render_as_hh_mm_ss(self):
        import datetime
        neg = -datetime.timedelta(hours=30, minutes=15)
        frac = datetime.timedelta(hours=1, seconds=3, microseconds=500)
        self.assertEqual(MSSQL.sql_literal(neg, "mysql"), "'-30:15:00'")
        self.assertEqual(MSSQL.sql_literal(frac, "mysql"), "'01:00:03.000500'")
        self.assertIn("| -30:15:00 |", MSSQL.format_table([(neg,)], ["d"]))
        self.assertEqual(MSSQL.format_csv([(neg,)], ["d"]), "d\r\n-30:15:00")
        self.assertIn('"d": "-30:15:00"', MSSQL.format_json([(neg,)], ["d"]))
        self.assertEqual(MSSQL.format_line([(neg,)], ["d"]), "d=-30:15:00")

    def test_split_batches_mysql_honors_backslash_escaped_quote(self):
        sql = "SELECT 'it\\'s'\nGO\nSELECT 2"
        self.assertEqual(MSSQL.split_batches(sql, "mysql"), ["SELECT 'it\\'s'", "SELECT 2"])
        # T-SQL has no backslash escapes: the same text leaves a string open,
        # so GO is (correctly, for SQL Server) treated as string content.
        self.assertEqual(MSSQL.split_batches(sql), [sql])

    def test_scan_sql_line_state_mysql_comment_rules(self):
        scan = MSSQL._scan_sql_line_state
        # "--" needs trailing whitespace in MySQL; 1--1 is arithmetic.
        self.assertEqual(scan("SELECT 1--1;", dialect="mysql")[4], ";")
        self.assertEqual(scan("SELECT 1--1;")[4], "1")
        self.assertEqual(scan("SELECT 1 -- c;", dialect="mysql")[4], "1")
        self.assertEqual(scan("SELECT 1 # c;", dialect="mysql")[4], "1")
        self.assertEqual(scan("SELECT col# c;", dialect="mysql")[3:5], (["SELECT", "COL"], "l"))
        self.assertEqual(scan("SELECT @col# c;", dialect="mysql")[3:5], (["SELECT", "@COL"], "l"))
        # Backticks quote identifiers; brackets don't.
        self.assertNotIn(";", scan("SELECT `a;b`", dialect="mysql")[3])
        self.assertIn(";", scan("SELECT [a;b]", dialect="mysql")[3])
        # MySQL block comments don't nest: the first */ closes the comment.
        self.assertEqual(scan("/* /* */ SELECT 1;", dialect="mysql")[0], 0)
        self.assertEqual(scan("/* /* */ SELECT 1;")[0], 1)

    def test_interactive_loop_mysql_ignores_semicolons_in_escaped_strings_and_comments(self):
        ctx = {"conn": FakeConn(), "output": io.StringIO(), "dialect": "mysql"}
        lines = iter(["SELECT 'it\\'s;' # c;", "  ;"])

        with mock.patch("builtins.input", side_effect=lambda prompt: next(lines)):
            with mock.patch.object(MSSQL, "execute_sql") as execute_sql:
                with mock.patch("sys.stdout", new=io.StringIO()) as stdout:
                    with self.assertRaises(StopIteration):
                        MSSQL.interactive_loop(ctx)

        execute_sql.assert_called_once_with("SELECT 'it\\'s;' # c;\n  ;", ctx)
        self.assertIn("MySQL Query Tool", stdout.getvalue())

    def test_execute_sql_mysql_tracks_transaction_from_server_status(self):
        conn = FakeConn(FakeCursor([{"description": None, "rowcount": 0}]))
        ctx = {"conn": conn, "output": io.StringIO(), "dialect": "mysql", "savepoints": {"sp"}}

        conn.server_status = MSSQL.MYSQL_SERVER_STATUS_IN_TRANS
        self.assertTrue(MSSQL.execute_sql("START TRANSACTION", ctx))
        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(ctx["transaction_open"])

        conn._cursor = FakeCursor([{"description": None, "rowcount": 0}])
        conn.server_status = 0  # e.g. DDL implicitly committed
        self.assertTrue(MSSQL.execute_sql("CREATE TABLE t (x INT)", ctx))
        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertFalse(ctx["transaction_open"])
        self.assertEqual(ctx["savepoints"], set())
        # T-SQL lexical tracking isn't applied: the server flag wins.
        conn._cursor = FakeCursor([{"description": None, "rowcount": 0}])
        self.assertTrue(MSSQL.execute_sql("BEGIN TRANSACTION", ctx))
        self.assertEqual(ctx["transaction_depth"], 0)

    def test_execute_sql_mysql_error_in_transaction_resyncs_with_fresh_status(self):
        class ErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise FakePymysqlError("deadlock")

        class Conn(FakeConn):
            server_status = MSSQL.MYSQL_SERVER_STATUS_IN_TRANS

            def __init__(self):
                super().__init__(cursor=None)
                self.calls = 0

            def cursor(self):
                self.calls += 1
                if self.calls == 1:
                    return ErrorCursor()
                conn = self

                class SyncCursor(FakeCursor):
                    def execute(self, sql, params=()):
                        super().execute(sql, params)
                        conn.server_status = 0  # deadlock rolled the txn back

                self.sync_cursor = SyncCursor([{"description": [("1",)], "rows": [(1,)]}])
                return self.sync_cursor

        conn = Conn()
        ctx = {"conn": conn, "output": io.StringIO(), "dialect": "mysql",
               "transaction_depth": 1, "transaction_open": True}

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            ok = MSSQL.execute_sql("UPDATE t SET x = 1", ctx)

        self.assertFalse(ok)
        self.assertEqual(conn.rollback_count, 0)
        self.assertEqual(conn.sync_cursor.executed, [("DO 0", ())])
        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertFalse(ctx["transaction_open"])
        self.assertIn("deadlock", stderr.getvalue())

    def _failing_second_statement_cursor(self, dialect_error):
        class SecondStatementFails(FakeCursor):
            def nextset(self):
                raise dialect_error("Table 'appdb.nope' doesn't exist")

        return SecondStatementFails([{"description": None, "rowcount": 1}])

    def test_execute_sql_mysql_warns_earlier_batch_statements_stay_committed(self):
        # Server-side autocommit already committed the first INSERT; the
        # rollback can't undo it, so the user must be told.
        conn = FakeConn(self._failing_second_statement_cursor(FakePymysqlError))
        ctx = {"conn": conn, "output": io.StringIO(), "dialect": "mysql"}

        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            ok = MSSQL.execute_sql("INSERT INTO a VALUES (1); INSERT INTO nope VALUES (2)", ctx)

        self.assertFalse(ok)
        self.assertIn("already committed (MySQL autocommit)", stderr.getvalue())
        self.assertIn("(1 row affected)", stderr.getvalue())
        self.assertEqual(ctx["output"].getvalue(), "")
        self.assertEqual(conn.rollback_count, 1)

    def test_execute_sql_partial_commit_warning_only_when_it_applies(self):
        class FirstStatementFails(FakeCursor):
            def execute(self, sql, params=()):
                raise FakePymysqlError("syntax error")

        cases = (
            # Nothing completed before the error.
            ("mysql", FakeConn(FirstStatementFails()), {}),
            # Inside START TRANSACTION nothing was committed.
            ("mysql", FakeConn(self._failing_second_statement_cursor(FakePymysqlError)),
             {"transaction_depth": 1, "transaction_open": True}),
            # SQL Server rolls the whole batch back.
            ("mssql", FakeConn(self._failing_second_statement_cursor(FakePymssqlError)), {}),
        )
        for dialect, conn, extra in cases:
            with self.subTest(dialect=dialect, extra=extra):
                conn.server_status = MSSQL.MYSQL_SERVER_STATUS_IN_TRANS
                ctx = {"conn": conn, "output": io.StringIO(), "dialect": dialect, **extra}
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    self.assertFalse(MSSQL.execute_sql("INSERT INTO a VALUES (1)", ctx))
                self.assertNotIn("already committed", stderr.getvalue())

    def _lost_connection_conn(self):
        class TimedOutCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise FakePymysqlError(
                    MSSQL.MYSQL_CR_SERVER_LOST,
                    "Lost connection to MySQL server during query (timed out)",
                )

        class DroppedConn(FakeConn):
            def thread_id(self):
                return 42

            def rollback(self):
                raise FakePymysqlError(0, "")

        return DroppedConn(TimedOutCursor())

    def test_execute_sql_mysql_lost_connection_kills_query_on_server(self):
        # A read timeout only closes pymysql's socket; without KILL QUERY the
        # statement keeps running server-side and commits under autocommit.
        conn = self._lost_connection_conn()
        side_cursor = FakeCursor()
        side_conn = FakeConn(side_cursor)
        ctx = {"conn": conn, "output": io.StringIO(), "dialect": "mysql",
               "conn_args": self._mysql_args(user="app")}

        with mock.patch.dict(os.environ, {}, clear=True):
            with mock.patch.object(MSSQL.pymysql, "connect", return_value=side_conn):
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    ok = MSSQL.execute_sql("UPDATE big SET x = 1", ctx)

        self.assertFalse(ok)
        self.assertEqual(side_cursor.executed, [("KILL QUERY %s", (42,))])
        self.assertTrue(side_conn.closed)
        self.assertIn("sent KILL QUERY", stderr.getvalue())
        self.assertIn("Reconnect before issuing more SQL", stderr.getvalue())

    def test_mysql_kill_side_connection_failure_reports_reason(self):
        # The side connection re-resolves credentials; if that fails (here the
        # password file is gone) the operator must learn why the runaway
        # statement could not be cancelled.
        conn = self._lost_connection_conn()
        ctx = {"conn": conn, "output": io.StringIO(), "dialect": "mysql",
               "conn_args": self._mysql_args(user="app", password_file="/nonexistent/pw.txt")}

        with mock.patch.dict(os.environ, {}, clear=True), \
             mock.patch.object(MSSQL.pymysql, "connect") as connect, \
             mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            ok = MSSQL.execute_sql("UPDATE big SET x = 1", ctx)

        self.assertFalse(ok)
        connect.assert_not_called()
        self.assertIn("Cannot open a connection to cancel the query: --password-file: "
                      "cannot read password file '/nonexistent/pw.txt'", stderr.getvalue())
        self.assertIn("may still be running", stderr.getvalue())

    def test_execute_sql_mysql_lost_connection_warns_when_kill_fails(self):
        conn = self._lost_connection_conn()
        ctx = {"conn": conn, "output": io.StringIO(), "dialect": "mysql",
               "conn_args": self._mysql_args(user="app")}

        with mock.patch.dict(os.environ, {}, clear=True):
            with mock.patch.object(
                MSSQL.pymysql, "connect", side_effect=FakePymysqlError(2003, "unreachable")
            ):
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL.execute_sql("UPDATE big SET x = 1", ctx)

        self.assertIn("may still be running on the server and may commit", stderr.getvalue())

    def test_execute_sql_mysql_other_errors_do_not_kill_query(self):
        class ErrorCursor(FakeCursor):
            def execute(self, sql, params=()):
                raise FakePymysqlError(1146, "Table doesn't exist")

        conn = FakeConn(ErrorCursor())
        ctx = {"conn": conn, "output": io.StringIO(), "dialect": "mysql",
               "conn_args": self._mysql_args(user="app")}
        with mock.patch.object(MSSQL.pymysql, "connect") as connect:
            with mock.patch("sys.stderr", new=io.StringIO()):
                MSSQL.execute_sql("SELECT * FROM nope", ctx)

        connect.assert_not_called()

    def test_run_dot_command_mysql_listing_commands_use_mysql_metadata(self):
        for cmd, needle in (
            (".databases", "INFORMATION_SCHEMA.SCHEMATA"),
            (".tables", "TABLE_SCHEMA = DATABASE()"),
            (".views", "INFORMATION_SCHEMA.VIEWS"),
            (".procs", "ROUTINE_SCHEMA = DATABASE()"),
        ):
            with self.subTest(cmd=cmd):
                cursor = FakeCursor([{"description": [("x",)], "rows": []}])
                ctx = {"conn": FakeConn(cursor), "output": io.StringIO(), "dialect": "mysql"}
                MSSQL.run_dot_command(cmd, ctx)
                sql, params = cursor.executed[0]
                self.assertIn(needle, sql)
                self.assertNotIn("sys.databases", sql)
                self.assertNotIn(MSSQL.PARAM_PLACEHOLDER, sql)
                if cmd != ".databases":
                    self.assertEqual(params, ("%", ""))

    def test_run_dot_command_mysql_schema_resolves_bare_and_qualified_names(self):
        rows = [("appdb", "users", "id", "int", None, "NO", None, 1)]
        description = [(c,) for c in (
            "TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "DATA_TYPE",
            "CHARACTER_MAXIMUM_LENGTH", "IS_NULLABLE", "COLUMN_DEFAULT", "ORDINAL_POSITION",
        )]

        cursor = FakeCursor([{"description": description, "rows": rows}])
        ctx = {"conn": FakeConn(cursor), "output": io.StringIO(), "dialect": "mysql"}
        MSSQL.run_dot_command(".schema users", ctx)
        sql, params = cursor.executed[0]
        self.assertIn("TABLE_SCHEMA = DATABASE()", sql)
        self.assertEqual(params, ("users",))

        cursor = FakeCursor([{"description": description, "rows": rows}])
        ctx = {"conn": FakeConn(cursor), "output": io.StringIO(), "dialect": "mysql"}
        MSSQL.run_dot_command(".schema `appdb`.users", ctx)
        sql, params = cursor.executed[0]
        self.assertIn("FROM INFORMATION_SCHEMA.COLUMNS", sql)
        self.assertEqual(params, ("users", "appdb"))

        cursor = FakeCursor([{"description": description, "rows": rows}])
        ctx = {"conn": FakeConn(cursor), "output": io.StringIO(), "dialect": "mysql"}
        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.run_dot_command(".schema a.b.c", ctx)
        self.assertEqual(cursor.executed, [])
        self.assertIn("Usage: .schema", stderr.getvalue())

    def _mysql_import_conn(self, columns=(("id", "int", "NO"),), fk_refs=0, autocommit=True):
        class AutocommitConn(FakeConn):
            def __init__(self, cursor):
                super().__init__(cursor)
                self.autocommit_calls = []
                self.server_status = 2 if autocommit else 0

            def autocommit(self, value):
                self.autocommit_calls.append(value)

            def get_autocommit(self):
                return autocommit

        class ImportCursor(FakeCursor):
            """Answers the foreign-key check separately from column metadata."""

            def fetchall(self):
                if "REFERENTIAL_CONSTRAINTS" in self.executed[-1][0]:
                    return [(fk_refs,)]
                return super().fetchall()

        cursor = ImportCursor([{
            "description": [("COLUMN_NAME",), ("DATA_TYPE",), ("IS_NULLABLE",)],
            "rows": list(columns),
        }])
        return cursor, AutocommitConn(cursor)

    def test_import_mysql_uses_delete_backticks_and_suspends_autocommit(self):
        cursor, conn = self._mysql_import_conn()
        ctx = {"conn": conn, "output": io.StringIO(), "dialect": "mysql", "paramstyle": "format"}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} users --truncate", ctx)

        self.assertEqual(cursor.executed[0], ("DO 0", ()))
        meta_sql, meta_params = cursor.executed[1]
        self.assertIn("TABLE_SCHEMA = DATABASE()", meta_sql)
        self.assertEqual(meta_params, ("users",))
        executed_sql = [sql for sql, _ in cursor.executed]
        self.assertIn("DELETE FROM `users`", executed_sql)
        self.assertNotIn("TRUNCATE TABLE `users`", executed_sql)
        self.assertIn(("INSERT INTO `users` (`id`) VALUES (%s)", [("1",)]), cursor.executed)
        self.assertEqual(conn.autocommit_calls, [False, True])
        self.assertEqual(conn.commit_count, 1)
        # Pending work is rolled back (not implicitly committed) before
        # autocommit is turned back on.
        self.assertEqual(conn.rollback_count, 1)
        self.assertIn("Truncated `users`", stderr.getvalue())

    def _run_mysql_import(self, conn, arg, csv_text="id\n1\n", **ctx_extra):
        ctx = {"conn": conn, "output": io.StringIO(), "dialect": "mysql", "paramstyle": "format"}
        ctx.update(ctx_extra)
        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text(csv_text, encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} {arg}", ctx)
        return stderr.getvalue()

    def test_import_mysql_truncate_checks_foreign_keys_in_target_database(self):
        cursor, conn = self._mysql_import_conn()
        self._run_mysql_import(conn, "appdb.users --truncate")

        fk_sql, fk_params = cursor.executed[2]
        self.assertIn("INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS", fk_sql)
        self.assertIn("@@foreign_key_checks = 1", fk_sql)
        self.assertEqual(fk_params, ("users", "appdb"))
        self.assertIn("DELETE FROM `appdb`.`users`", [sql for sql, _ in cursor.executed])

    def test_import_mysql_truncate_refuses_table_referenced_by_foreign_key(self):
        # DELETE FROM would apply the child table's ON DELETE CASCADE / SET
        # NULL rule; TRUNCATE TABLE (on either server) refuses instead.
        cursor, conn = self._mysql_import_conn(fk_refs=1)
        stderr = self._run_mysql_import(conn, "customers --truncate")

        self.assertIn("cannot --truncate `customers`", stderr)
        self.assertIn("FOREIGN KEY", stderr)
        executed_sql = [sql for sql, _ in cursor.executed]
        self.assertFalse(any(sql.startswith(("DELETE", "INSERT")) for sql in executed_sql))
        self.assertEqual(conn.commit_count, 0)
        # The suspended autocommit is still restored on the early return.
        self.assertEqual(conn.autocommit_calls, [False, True])

    def test_import_mysql_without_truncate_skips_foreign_key_check(self):
        cursor, conn = self._mysql_import_conn(fk_refs=1)
        self._run_mysql_import(conn, "users")

        executed_sql = [sql for sql, _ in cursor.executed]
        self.assertFalse(any("REFERENTIAL_CONSTRAINTS" in sql for sql in executed_sql))
        self.assertIn(("INSERT INTO `users` (`id`) VALUES (%s)", [("1",)]), cursor.executed)

    def test_import_mysql_doubles_percent_in_identifiers_for_pymysql(self):
        # pymysql's executemany formats the INSERT prefix with `% ()`, so an
        # undoubled % in a quoted identifier raised TypeError and killed the REPL.
        cursor, conn = self._mysql_import_conn(columns=[("pct%", "int", "NO")])
        self._run_mysql_import(conn, "`rate%s`", csv_text="pct%\n5\n")

        insert_sql, rows = cursor.executed[-1]
        self.assertEqual(insert_sql, "INSERT INTO `rate%%s` (`pct%%`) VALUES (%s)")
        self.assertEqual(rows, [("5",)])
        self.assertEqual(insert_sql.split("VALUES")[0] % (), "INSERT INTO `rate%s` (`pct%`) ")
        self.assertEqual(cursor.executed[1][1], ("rate%s",))

    def test_adapt_placeholders_only_doubles_percent_for_mysql(self):
        sql = f"SELECT `a%` FROM t WHERE x = {MSSQL.PARAM_PLACEHOLDER}"
        self.assertEqual(
            MSSQL._adapt_placeholders(sql, {"dialect": "mysql", "paramstyle": "format"}),
            "SELECT `a%%` FROM t WHERE x = %s",
        )
        self.assertEqual(
            MSSQL._adapt_placeholders(sql, {"paramstyle": "format"}),
            "SELECT `a%` FROM t WHERE x = %s",
        )
        self.assertEqual(
            MSSQL._adapt_placeholders(sql, {"paramstyle": "qmark"}),
            "SELECT `a%` FROM t WHERE x = ?",
        )

    def test_import_mysql_leaves_user_disabled_autocommit_off(self):
        # After SET autocommit = 0 (and nothing pending yet), .import must not
        # turn autocommit back on behind the user's back.
        cursor, conn = self._mysql_import_conn(autocommit=False)
        self._run_mysql_import(conn, "users")

        self.assertEqual(conn.autocommit_calls, [])
        self.assertIn(("INSERT INTO `users` (`id`) VALUES (%s)", [("1",)]), cursor.executed)
        self.assertEqual(conn.commit_count, 1)

    def test_import_unknown_column_error_names_table_in_active_dialect(self):
        for dialect, table, expected in (
            ("mysql", "users", "column(s) not found in `users`: ['nope']"),
            ("mssql", "dbo.users", "column(s) not found in [dbo].[users]: ['nope']"),
        ):
            with self.subTest(dialect=dialect):
                cursor, conn = self._mysql_import_conn()
                ctx = {"conn": conn, "output": io.StringIO(), "dialect": dialect, "paramstyle": "format"}

                with tempfile.TemporaryDirectory() as tmpdir:
                    csv_path = Path(tmpdir) / "rows.csv"
                    csv_path.write_text("nope\n1\n", encoding="utf-8")
                    with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                        MSSQL.import_data(f"{quote_dot_arg(csv_path)} {table}", ctx)

                self.assertIn(expected, stderr.getvalue())
                self.assertNotIn("None", stderr.getvalue())
                self.assertEqual(len(cursor.executed), 2 if dialect == "mysql" else 1)

    def test_import_mysql_inside_open_transaction_leaves_autocommit_alone(self):
        cursor, conn = self._mysql_import_conn()
        conn.server_status = 3  # explicit transaction and autocommit enabled
        ctx = {"conn": conn, "output": io.StringIO(), "dialect": "mysql",
               "paramstyle": "format", "transaction_depth": 1}

        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "rows.csv"
            csv_path.write_text("id\n1\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()):
                MSSQL.import_data(f"{quote_dot_arg(csv_path)} appdb.users", ctx)

        self.assertEqual(cursor.executed[1][1], ("users", "appdb"))
        self.assertEqual(conn.autocommit_calls, [])
        self.assertEqual(conn.commit_count, 0)
        self.assertEqual(conn.rollback_count, 0)

    def test_export_mysql_quotes_table_and_columns_with_backticks(self):
        cursor = FakeCursor([{"description": [("a",)], "rows": []}])
        ctx = {"conn": FakeConn(cursor), "output": io.StringIO(), "dialect": "mysql"}

        with mock.patch("sys.stdout", new=io.StringIO()):
            with mock.patch("sys.stderr", new=io.StringIO()):
                MSSQL.export_data("appdb.users - --format csv --columns a,b", ctx)

        self.assertEqual(cursor.executed[0][0], "SELECT `a`, `b` FROM `appdb`.`users`")

    # ── --env-file ─────────────────────────────────────────────────────────

    def _write_env_file(self, tmpdir, text):
        path = Path(tmpdir) / "test.env"
        path.write_text(text, encoding="utf-8")
        return path

    def test_load_env_file_parses_dotenv_syntax(self):
        text = (
            "# comment\n"
            "\n"
            "DB_HOST=db.example\n"
            "export DB_USER = app\n"
            "DB_PASSWORD='p#ss word'  # trailing comment\n"
            'DB_NAME="appdb"\n'
            "DB_PORT=3307 # inline comment\n"
            "EMPTY=\n"
            "HASHED=a#b\n"
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            values = MSSQL.load_env_file(self._write_env_file(tmpdir, text))

        self.assertEqual(values, {
            "DB_HOST": "db.example", "DB_USER": "app", "DB_PASSWORD": "p#ss word",
            "DB_NAME": "appdb", "DB_PORT": "3307", "EMPTY": "", "HASHED": "a#b",
        })

    def test_load_env_file_errors_cite_line_number_without_content(self):
        for text, message in (
            ("DB_USER=x\nsecret-value-no-equals\n", ":2: expected KEY=VALUE"),
            ("DB_PASSWORD='secret-unterminated\n", ":1: unterminated quoted value"),
            ("BAD KEY=secret-value\n", ":1: expected KEY=VALUE"),
        ):
            with self.subTest(text=text):
                with tempfile.TemporaryDirectory() as tmpdir:
                    path = self._write_env_file(tmpdir, text)
                    with self.assertRaises(ValueError) as exc:
                        MSSQL.load_env_file(path)
                self.assertIn(message, str(exc.exception))
                self.assertNotIn("secret", str(exc.exception))

    def test_resolve_env_file_values_maps_generic_names_to_active_backend(self):
        file_values = {
            "DB_HOST": "generic-host", "DB_USER": "generic-user", "DB_NAME": "appdb",
            "MYSQL_HOST": "specific-host", "MSSQL_USER": "sa", "DB_ROOT_PASSWORD": "root",
        }
        self.assertEqual(
            MSSQL._resolve_env_file_values(file_values, "MYSQL"),
            {"MYSQL_HOST": "specific-host", "MYSQL_USER": "generic-user", "MYSQL_DATABASE": "appdb"},
        )
        self.assertEqual(
            MSSQL._resolve_env_file_values(file_values, "MSSQL"),
            {"MSSQL_HOST": "generic-host", "MSSQL_USER": "sa", "MSSQL_DATABASE": "appdb"},
        )

    def test_connect_precedence_is_flags_then_env_file_then_environment(self):
        args = self._mysql_args(
            host="flag-host",
            env_file_values={"MYSQL_HOST": "file-host", "MYSQL_USER": "file-user", "MYSQL_PORT": "3310"},
        )
        env = {"MYSQL_HOST": "env-host", "MYSQL_USER": "env-user", "MYSQL_PASSWORD": "env-pw"}
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch.object(MSSQL.pymysql, "connect") as connect:
                MSSQL._connect(args)

        kwargs = connect.call_args.kwargs
        self.assertEqual(kwargs["host"], "flag-host")
        self.assertEqual(kwargs["user"], "file-user")
        self.assertEqual(kwargs["port"], 3310)
        self.assertEqual(kwargs["password"], b"env-pw")

    def test_main_env_file_supplies_mssql_connection_settings(self):
        cursor = FakeCursor([{"description": None, "rowcount": 0}])
        with tempfile.TemporaryDirectory() as tmpdir:
            path = self._write_env_file(tmpdir, "DB_HOST=sqlhost\nDB_USER=sa\nDB_PASSWORD=pw\n")
            argv = ["mssql.py", "--env-file", str(path), "-c", "SELECT 1"]
            with mock.patch.dict(os.environ, {}, clear=True):
                with mock.patch.object(MSSQL.pymssql, "connect", return_value=FakeConn(cursor)) as connect:
                    with mock.patch("sys.argv", argv):
                        with mock.patch("sys.stdout", new=io.StringIO()):
                            MSSQL.main()

        kwargs = connect.call_args.kwargs
        self.assertEqual((kwargs["server"], kwargs["user"], kwargs["password"]), ("sqlhost", "sa", "pw"))

    def test_main_reports_unreadable_env_file_before_connecting(self):
        with mock.patch.object(MSSQL, "build_connection") as build_connection:
            with mock.patch("sys.argv", ["mssql.py", "--mysql", "--env-file", "/nonexistent/x.env"]):
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    with self.assertRaises(SystemExit) as exc:
                        MSSQL.main()

        self.assertEqual(exc.exception.code, 1)
        build_connection.assert_not_called()
        self.assertIn("Error reading env file", stderr.getvalue())

    def _transaction_ctx(self, mysql=False, conn=None):
        conn = conn if conn is not None else (
            MysqlTransactionConn() if mysql else PymssqlTransactionConn())
        if mysql:
            MSSQL._install_mysql_status_tracking(conn)
        return {
            "conn": conn,
            "driver_name": "pymysql" if mysql else "pymssql",
            "dialect": "mysql" if mysql else "mssql",
            "paramstyle": "format",
            "transaction_depth": 0,
            "savepoints": set(),
            "output": io.StringIO(),
            "conn_args": self._mysql_args(user="app", mysql=mysql),
        }

    def _transaction_import(self, ctx, text, options=""):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "rows.csv"
            path.write_text(text, encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(path)} t {options}", ctx)
        return stderr.getvalue()

    def test_pymssql_explicit_commits_make_rows_durable(self):
        for statements in (
            ["BEGIN TRAN", "INSERT INTO t VALUES (1)", "COMMIT"],
            ["BEGIN TRAN; INSERT INTO t VALUES (1); COMMIT"],
            ["BEGIN TRAN", "BEGIN TRAN", "INSERT INTO t VALUES (1)", "COMMIT", "COMMIT"],
        ):
            with self.subTest(statements=statements):
                ctx = self._transaction_ctx()
                for sql in statements:
                    self.assertTrue(MSSQL.execute_sql(sql, ctx))
                conn = ctx["conn"]
                self.assertEqual(conn.depth, 0)
                self.assertEqual(ctx["transaction_depth"], 0)
                conn.close()
                self.assertEqual(conn.durable, [1])

    def test_pymssql_inner_commit_leaves_outer_transaction_pending(self):
        ctx = self._transaction_ctx()
        conn = ctx["conn"]
        for sql in ("BEGIN TRAN", "BEGIN TRAN", "INSERT INTO t VALUES (1)", "COMMIT"):
            self.assertTrue(MSSQL.execute_sql(sql, ctx))
        self.assertEqual(conn.depth, 1)
        self.assertEqual(conn.durable, [])
        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertTrue(MSSQL.execute_sql("ROLLBACK", ctx))
        self.assertTrue(MSSQL.execute_sql("INSERT INTO t VALUES (2)", ctx))
        self.assertEqual(conn.durable, [2])
        self.assertEqual(conn.depth, 0)

    def test_pymssql_ordinary_batches_are_atomic_and_leave_no_driver_transaction(self):
        ctx = self._transaction_ctx()
        conn = ctx["conn"]
        self.assertTrue(MSSQL.execute_sql("INSERT INTO t VALUES (1)", ctx))
        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertFalse(MSSQL.execute_sql("INSERT INTO t VALUES (2); FAIL", ctx))
        self.assertEqual(conn.durable, [1])
        self.assertEqual(conn.depth, 0)
        self.assertTrue(conn.autocommit_state)
        self.assertTrue(MSSQL.execute_sql("INSERT INTO t VALUES (3)", ctx))
        self.assertEqual(conn.durable, [1, 3])

    def test_pymssql_idle_interrupt_does_not_create_explicit_transaction(self):
        ctx = self._transaction_ctx()
        with mock.patch("sys.stderr", new=io.StringIO()):
            MSSQL._handle_repl_interrupt(ctx)
        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertTrue(MSSQL.execute_sql("INSERT INTO t VALUES (1)", ctx))
        self.assertEqual(ctx["conn"].durable, [1])

    def test_pymssql_failed_nested_batch_resyncs_actual_depth(self):
        ctx = self._transaction_ctx()
        MSSQL.execute_sql("BEGIN TRAN", ctx)
        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertFalse(MSSQL.execute_sql("BEGIN TRAN; FAIL", ctx))
        self.assertEqual(ctx["transaction_depth"], 2)
        self.assertEqual(ctx["conn"].depth, 2)

    def test_pymssql_failed_batch_that_opens_transaction_rolls_back(self):
        ctx = self._transaction_ctx()
        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertFalse(MSSQL.execute_sql("BEGIN TRAN; INSERT INTO t VALUES (1); FAIL", ctx))
        self.assertEqual(ctx["conn"].depth, 0)
        self.assertEqual(ctx["conn"].durable, [])
        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertTrue(MSSQL.execute_sql("INSERT INTO t VALUES (2)", ctx))
        self.assertEqual(ctx["conn"].durable, [2])

    def test_pymssql_import_commits_batches_without_leaving_baseline_transaction(self):
        ctx = self._transaction_ctx()
        self._transaction_import(ctx, "id\n1\n2\n", "--batch 1")
        self.assertEqual(ctx["conn"].durable, [1, 2])
        self.assertEqual(ctx["conn"].commit_count, 2)
        self.assertEqual(ctx["conn"].depth, 0)
        self.assertTrue(ctx["conn"].autocommit_state)

    def test_pymssql_import_joins_explicit_transaction_until_outer_commit(self):
        ctx = self._transaction_ctx()
        MSSQL.execute_sql("BEGIN TRAN", ctx)
        self._transaction_import(ctx, "id\n1\n2\n", "--batch 1")
        self.assertEqual(ctx["conn"].durable, [])
        self.assertEqual(ctx["conn"].pending, [1, 2])
        self.assertEqual(ctx["conn"].commit_count, 0)
        self.assertEqual(ctx["conn"].autocommit_calls, [])
        self.assertTrue(MSSQL.execute_sql("COMMIT", ctx))
        self.assertEqual(ctx["conn"].durable, [1, 2])

    def test_pymssql_failed_truncate_import_restores_original_rows(self):
        ctx = self._transaction_ctx()
        ctx["conn"].durable = [99]
        stderr = self._transaction_import(ctx, "id\n1\nbad\n", "--truncate")
        self.assertIn("Aborted", stderr)
        self.assertEqual(ctx["conn"].durable, [99])
        self.assertEqual(ctx["conn"].depth, 0)

    def test_pymssql_interrupt_and_output_error_restore_transaction_mode(self):
        for error, expected in ((KeyboardInterrupt(), []), (BrokenPipeError(), [1])):
            with self.subTest(error=type(error).__name__):
                ctx = self._transaction_ctx()
                conn = ctx["conn"]
                if isinstance(error, KeyboardInterrupt):
                    cursor = conn.cursor()
                    original = cursor.execute
                    def interrupted(sql):
                        original(sql)
                        raise error
                    cursor.execute = interrupted
                    conn.cursor = lambda: cursor
                else:
                    ctx["output"].write = mock.Mock(side_effect=error)
                with self.assertRaises(type(error)):
                    MSSQL.execute_sql("INSERT INTO t VALUES (1); SELECT id FROM t", ctx)
                self.assertEqual(conn.durable, expected)
                self.assertEqual(conn.depth, 0)
                self.assertTrue(conn.autocommit_state)

    def test_failed_transaction_mode_restore_blocks_sql_until_reconnect(self):
        ctx = self._transaction_ctx()
        conn = ctx["conn"]
        original = conn.autocommit
        def fail_restore(enabled):
            if enabled:
                raise FakePymssqlError("restore failed")
            original(enabled)
        conn.autocommit = fail_restore
        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            self.assertFalse(MSSQL.execute_sql("INSERT INTO t VALUES (1)", ctx))
            before = list(conn.executed)
            self.assertFalse(MSSQL.execute_sql("INSERT INTO t VALUES (2)", ctx))
            MSSQL.import_data("missing.csv t", ctx)
            MSSQL.export_data("t -", ctx)
            MSSQL.run_dot_command(".tables", ctx)
        self.assertEqual(conn.executed, before)
        self.assertFalse(ctx["connection_usable"])
        self.assertIn("Reconnect", stderr.getvalue())

    def test_pymssql_transaction_start_failure_does_not_execute_sql(self):
        ctx = self._transaction_ctx()
        ctx["conn"].autocommit = mock.Mock(side_effect=FakePymssqlError("cannot start"))
        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertFalse(MSSQL.execute_sql("INSERT INTO t VALUES (1)", ctx))
        self.assertEqual(ctx["conn"].executed, [])
        self.assertFalse(ctx["connection_usable"])

    def test_mysql_select_transaction_flag_is_refreshed_from_eof_packet(self):
        ctx = self._transaction_ctx(mysql=True)
        MSSQL.execute_sql("SET autocommit = 0", ctx)
        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertTrue(MSSQL.execute_sql("SELECT id FROM t", ctx))
        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertEqual(ctx["conn"].executed[-1], ("SELECT id FROM t", ()))
        # An import in that transaction must not commit the SELECT's transaction.
        self._transaction_import(ctx, "id\n1\n")
        self.assertEqual(ctx["conn"].commit_count, 0)
        self.assertEqual(ctx["conn"].durable, [])

    def test_connect_mysql_tracks_eof_status_without_extra_sql(self):
        conn = MysqlTransactionConn()
        with mock.patch.object(MSSQL.pymysql, "connect", return_value=conn):
            MSSQL._connect(self._mysql_args(user="app"))
        conn.autocommit(False)
        conn.cursor().execute("SELECT id FROM t")
        self.assertEqual(conn.server_status, 1)
        self.assertEqual(conn.executed, [("SELECT id FROM t", ())])

    def test_mysql_status_packet_hook_preserves_packet_types_and_errors(self):
        packet = types.SimpleNamespace(is_eof_packet=lambda: False)
        reader = mock.Mock(return_value=packet)
        conn = types.SimpleNamespace(_read_packet=reader, server_status=2)
        MSSQL._install_mysql_status_tracking(conn)
        token = object()
        self.assertIs(conn._read_packet(token, sample=True), packet)
        reader.assert_called_once_with(token, sample=True)
        self.assertEqual(conn.server_status, 2)
        reader.side_effect = FakePymysqlError("packet failure")
        with self.assertRaises(FakePymysqlError):
            conn._read_packet()

    def test_mysql_deadlock_recovery_keeps_following_failed_import_atomic(self):
        ctx = self._transaction_ctx(mysql=True)
        MSSQL.execute_sql("BEGIN", ctx)
        self.assertEqual(ctx["transaction_depth"], 1)
        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertFalse(MSSQL.execute_sql("DEADLOCK", ctx))
        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertTrue(ctx["conn"].get_autocommit())
        stderr = self._transaction_import(ctx, "id\n1\nbad\n")
        self.assertIn("Aborted", stderr)
        self.assertEqual(ctx["conn"].durable, [])
        self.assertEqual(ctx["conn"].autocommit_calls, [False, True])

    def test_mysql_import_refreshes_state_after_direct_cursor_select(self):
        ctx = self._transaction_ctx(mysql=True)
        conn = ctx["conn"]
        conn.autocommit(False)
        conn.cursor().execute("SELECT id FROM t")
        self.assertEqual(ctx["transaction_depth"], 0)
        self._transaction_import(ctx, "id\n1\n")
        self.assertEqual(ctx["transaction_depth"], 1)
        self.assertEqual(conn.commit_count, 0)
        self.assertEqual(conn.durable, [])

    def test_mysql_socket_interrupt_cancels_query_and_repl_recovers(self):
        ctx = self._transaction_ctx(mysql=True)
        conn = ctx["conn"]
        cursor = conn.cursor()
        def interrupted(sql):
            conn.closed = True
            raise KeyboardInterrupt
        cursor.execute = interrupted
        conn.cursor = lambda: cursor
        side_cursor = FakeCursor()
        side_conn = FakeConn(side_cursor)
        with mock.patch("builtins.input", side_effect=["INSERT INTO t VALUES (1);", ".quit"]), \
             mock.patch.object(MSSQL, "setup_readline"), \
             mock.patch.object(MSSQL.pymysql, "connect", return_value=side_conn) as connect, \
             mock.patch("sys.stdout", new=io.StringIO()), \
             mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            with self.assertRaises(SystemExit):
                MSSQL.interactive_loop(ctx)
        self.assertEqual(side_cursor.executed, [("KILL QUERY %s", (42,))])
        connect.assert_called_once()
        self.assertTrue(side_conn.closed)
        self.assertFalse(ctx["connection_usable"])
        self.assertIn(".reconnect", stderr.getvalue())

    def test_mysql_command_interrupt_also_cancels_server_query(self):
        ctx = self._transaction_ctx(mysql=True)
        conn = ctx["conn"]
        cursor = conn.cursor()
        def interrupted(sql):
            conn.closed = True
            raise KeyboardInterrupt
        cursor.execute = interrupted
        conn.cursor = lambda: cursor
        with mock.patch.object(MSSQL, "_mysql_kill_running_query", return_value=True) as kill, \
             mock.patch("sys.stderr", new=io.StringIO()):
            with self.assertRaises(KeyboardInterrupt):
                MSSQL.execute_sql("INSERT INTO t VALUES (1)", ctx)
        kill.assert_called_once_with(ctx)
        self.assertFalse(ctx["connection_usable"])

    def test_mysql_socket_interrupt_warns_if_cancellation_fails(self):
        ctx = self._transaction_ctx(mysql=True)
        ctx["conn"].closed = True
        with mock.patch.object(MSSQL.pymysql, "connect", side_effect=FakePymysqlError("unreachable")), \
             mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL._handle_repl_interrupt(ctx)
        self.assertIn("may commit", stderr.getvalue())
        self.assertFalse(ctx["connection_usable"])

    def test_mysql_formatting_interrupt_does_not_cancel_idle_connection(self):
        ctx = self._transaction_ctx(mysql=True)
        with mock.patch.object(MSSQL, "_mysql_kill_running_query") as kill, \
             mock.patch("sys.stderr", new=io.StringIO()):
            MSSQL._handle_repl_interrupt(ctx)
        kill.assert_not_called()
        self.assertTrue(ctx["conn"].open)

    def test_datetimeoffset_converter_preserves_fraction_and_timezone(self):
        import datetime
        for hours, minutes in ((0, 0), (5, 30), (-3, -30), (0, -30)):
            with self.subTest(offset=(hours, minutes)):
                raw = struct.pack("<6hI2h", 2026, 10, 10, 15, 42, 30, 123456700, hours, minutes)
                value = MSSQL._decode_datetimeoffset(raw)
                self.assertEqual(value.microsecond, 123456)
                self.assertEqual(value.utcoffset(), datetime.timedelta(hours=hours, minutes=minutes))
                self.assertEqual((value.year, value.month, value.day), (2026, 10, 10))
                self.assertIn(value.isoformat(sep=" "), MSSQL.format_json([(value,)], ["date"]))
        self.assertIsNone(MSSQL._decode_datetimeoffset(None))

    def test_trusted_connection_closes_if_converter_setup_fails(self):
        conn = mock.Mock()
        conn.add_output_converter.side_effect = FakePyodbcError("setup failed")
        with mock.patch.object(MSSQL.pyodbc, "connect", return_value=conn):
            with self.assertRaises(FakePyodbcError):
                MSSQL._connect(self._mysql_args(mysql=False, trusted_connection=True))
        conn.close.assert_called_once()

    def test_mysql_unicode_passwords_use_utf8_bytes(self):
        for password in ("ascii", "café", "漢字🔑"):
            with self.subTest(password=password), \
                 mock.patch.object(MSSQL.pymysql, "connect") as connect:
                MSSQL._connect(self._mysql_args(user="app", password=password))
                self.assertEqual(connect.call_args.kwargs["password"], password.encode("utf-8"))

    def test_mysql_missing_rsa_dependency_is_handled_at_startup_and_reconnect(self):
        args = self._mysql_args(user="app")
        error = RuntimeError("'cryptography' package is required for caching_sha2_password auth methods")
        ctx = {"conn": FakeConn(), "conn_args": args}
        with mock.patch.object(MSSQL.pymysql, "connect", side_effect=error), \
             mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            with self.assertRaises(SystemExit) as exc:
                MSSQL.build_connection(args)
            self.assertEqual(exc.exception.code, 1)
            self.assertTrue(MSSQL.run_dot_command(".reconnect", ctx))
        self.assertFalse(ctx["conn"].closed)
        self.assertIn('pip install "pymysql[rsa]"', stderr.getvalue())
        self.assertIn("Reconnect failed", stderr.getvalue())

    def test_db_errors_do_not_swallow_unrelated_runtime_errors(self):
        error = RuntimeError("unrelated implementation failure")
        with mock.patch.object(MSSQL.pymysql, "connect", side_effect=error):
            with self.assertRaises(RuntimeError):
                MSSQL.build_connection(self._mysql_args(user="app"))
        self.assertNotIn(Exception, MSSQL.DBError)

    def test_db_error_types_require_exception_subclasses(self):
        native_error = type("NativeDriverError", (Exception,), {})
        module = load_mssql_module(_mssql=types.SimpleNamespace(MSSQLException=native_error))
        try:
            raise native_error("native driver failed")
        except module.DBError as error:
            self.assertIsInstance(error, native_error)
        for invalid in (str, object, KeyboardInterrupt, None):
            with self.subTest(candidate=invalid):
                module = load_mssql_module(_mssql=types.SimpleNamespace(MSSQLException=invalid))
                self.assertNotIn(invalid, module.DBError)
                self.assertTrue(all(issubclass(error, Exception) for error in module.DBError))
                try:
                    raise FakePymssqlError("driver failed")
                except module.DBError as error:
                    self.assertIsInstance(error, FakePymssqlError)

    def test_main_closes_active_connection_after_reconnects(self):
        for reconnects, error in ((0, None), (1, None), (2, None), (1, RuntimeError("loop failed"))):
            with self.subTest(reconnects=reconnects, error=error):
                connections = [mock.Mock() for _ in range(reconnects + 1)]
                def interactive(ctx):
                    for _ in range(reconnects):
                        MSSQL.run_dot_command(".reconnect", ctx)
                    if error:
                        raise error
                results = [(conn, "test", FAKE_DRIVER) for conn in connections[1:]]
                with mock.patch.object(MSSQL, "build_connection", return_value=(connections[0], "test", FAKE_DRIVER)), \
                     mock.patch.object(MSSQL, "_connect", side_effect=results), \
                     mock.patch.object(MSSQL, "interactive_loop", side_effect=interactive), \
                     mock.patch("sys.argv", ["mssql.py", "-U", "app"]), \
                     mock.patch("sys.stdin.isatty", return_value=True), \
                     mock.patch("sys.stderr", new=io.StringIO()):
                    if error:
                        with self.assertRaises(RuntimeError):
                            MSSQL.main()
                    else:
                        MSSQL.main()
                for conn in connections:
                    conn.close.assert_called_once()

    def test_main_closes_original_connection_when_reconnect_fails(self):
        conn = mock.Mock()
        with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)), \
             mock.patch.object(MSSQL, "_connect", side_effect=FakePymssqlError("down")), \
             mock.patch.object(MSSQL, "interactive_loop", side_effect=lambda ctx: MSSQL.run_dot_command(".reconnect", ctx)), \
             mock.patch("sys.argv", ["mssql.py", "-U", "app"]), \
             mock.patch("sys.stdin.isatty", return_value=True), \
             mock.patch("sys.stderr", new=io.StringIO()):
            MSSQL.main()
        conn.close.assert_called_once()

    def test_password_resolution_distinguishes_omitted_and_explicit_empty(self):
        for mysql, module, prefix in ((False, MSSQL.pymssql, "MSSQL"), (True, MSSQL.pymysql, "MYSQL")):
            for requested, expected in ((None, "file-pw"), ("", ""), ("flag-pw", "flag-pw")):
                with self.subTest(mysql=mysql, password=requested):
                    args = self._mysql_args(user="app", mysql=mysql, password=requested,
                                            env_file_values={f"{prefix}_PASSWORD": "file-pw"})
                    with mock.patch.dict(os.environ, {f"{prefix}_PASSWORD": "env-pw"}, clear=True), \
                         mock.patch.object(module, "connect") as connect:
                        MSSQL._connect(args)
                    self.assertEqual(connect.call_args.kwargs["password"], expected.encode("utf-8") if mysql else expected)

    def test_decode_password_handles_b64_prefix(self):
        for value, expected in (
            ("plain", "plain"),
            ("", ""),
            ("%%b64%%VGhpc0lzTXlQYXNzd29yZAo=", "ThisIsMyPassword"),   # echo adds \n
            ("%%b64%%cHc=", "pw"),
            ("%%b64%%cHcNCg==", "pw"),                                 # trailing \r\n
            ("%%b64%%cHcKCg==", "pw\n"),                               # only one newline dropped
            ("%%b64%%w6lww6k=", "épé"),
            ("%%b64%%", ""),
            ("%%b64%%cHcK=", "pw"),                                    # stray "=" after a complete value
            ("%%b64%%cHcK==", "pw"),
            ("%%b64%%cHc", "pw"),                                      # padding omitted
            ("%%b64%%cHc===", "pw"),                                   # too much padding
            ("%%b64%%" + base64.b64encode(b"Abc#123456789xyz!@\n").decode() + "=", "Abc#123456789xyz!@"),
            ("x%%b64%%cHc=", "x%%b64%%cHc="),                          # prefix must lead
        ):
            with self.subTest(value=value):
                self.assertEqual(MSSQL._decode_password(value, "SRC"), expected)

    def test_decode_password_rejects_bad_b64_without_echoing_value(self):
        for value, reason in (
            ("%%b64%%secret!!", "Only base64 data is allowed"),     # bad character
            ("%%b64%%c2Vj cmV0", "Only base64 data is allowed"),    # embedded space
            ("%%b64%%c2VjcmV0c", "number of data characters (9)"),  # impossible length
            ("%%b64%%/w==", "does not decode to UTF-8"),            # not UTF-8
        ):
            with self.subTest(value=value):
                with self.assertRaises(ValueError) as exc:
                    MSSQL._decode_password(value, "MYSQL_PASSWORD")
                self.assertIn("MYSQL_PASSWORD", str(exc.exception))
                self.assertIn(reason, str(exc.exception))
                self.assertNotIn(value[len("%%b64%%"):], str(exc.exception))

    def test_b64_password_decoded_from_flag_env_file_and_environment(self):
        encoded = "%%b64%%" + base64.b64encode(b"s3cret\n").decode()
        for mysql, module, prefix in ((False, MSSQL.pymssql, "MSSQL"), (True, MSSQL.pymysql, "MYSQL")):
            for source in ("flag", "file", "env"):
                with self.subTest(mysql=mysql, source=source):
                    args = self._mysql_args(
                        user="app", mysql=mysql,
                        password=encoded if source == "flag" else None,
                        env_file_values={f"{prefix}_PASSWORD": encoded} if source == "file" else {},
                    )
                    env = {f"{prefix}_PASSWORD": encoded} if source == "env" else {}
                    with mock.patch.dict(os.environ, env, clear=True), \
                         mock.patch.object(module, "connect") as connect:
                        MSSQL._connect(args)
                    self.assertEqual(connect.call_args.kwargs["password"], b"s3cret" if mysql else "s3cret")

    # ── %%fernet%% passwords ──────────────────────────────────────────────

    def _fernet(self):
        from cryptography.fernet import Fernet
        key = Fernet.generate_key()
        return key, Fernet(key)

    def _key_file(self, tmpdir, key, mode=0o600, name="pw.key"):
        path = Path(tmpdir) / name
        path.write_bytes(key + b"\n")
        path.chmod(mode)
        return str(path)

    @unittest.skipUnless(importlib.util.find_spec("cryptography"), "optional cryptography dependency")
    def test_fernet_password_decrypted_with_key_from_each_source(self):
        key, fernet = self._fernet()
        token = "%%fernet%%" + fernet.encrypt("p#ss$word\n".encode()).decode()
        for mysql, module, prefix in ((False, MSSQL.pymssql, "MSSQL"), (True, MSSQL.pymysql, "MYSQL")):
            for key_source in ("flag", "file_setting_in_env_file", "generic_in_env_file", "env_key", "env_key_file"):
                with self.subTest(mysql=mysql, key_source=key_source), tempfile.TemporaryDirectory() as tmpdir:
                    key_path = self._key_file(tmpdir, key)
                    file_values = {f"{prefix}_PASSWORD": token}
                    env = {}
                    fernet_key_file = ""
                    if key_source == "flag":
                        fernet_key_file = key_path
                    elif key_source == "file_setting_in_env_file":
                        file_values[f"{prefix}_FERNET_KEY_FILE"] = key_path
                    elif key_source == "generic_in_env_file":
                        file_values.update(MSSQL._resolve_env_file_values({"DB_FERNET_KEY": key.decode()}, prefix))
                    elif key_source == "env_key":
                        env[f"{prefix}_FERNET_KEY"] = key.decode()
                    else:
                        env[f"{prefix}_FERNET_KEY_FILE"] = key_path
                    args = self._mysql_args(user="app", mysql=mysql, env_file_values=file_values,
                                            fernet_key_file=fernet_key_file)
                    with mock.patch.dict(os.environ, env, clear=True), \
                         mock.patch.object(module, "connect") as connect:
                        MSSQL._connect(args)
                    self.assertEqual(connect.call_args.kwargs["password"],
                                     b"p#ss$word" if mysql else "p#ss$word")

    @unittest.skipUnless(importlib.util.find_spec("cryptography"), "optional cryptography dependency")
    def test_fernet_key_precedence_is_flag_then_key_file_then_inline_key(self):
        key, fernet = self._fernet()
        wrong, _ = self._fernet()
        token = "%%fernet%%" + fernet.encrypt(b"pw").decode()
        with tempfile.TemporaryDirectory() as tmpdir:
            good_path = self._key_file(tmpdir, key, name="good.key")
            wrong_path = self._key_file(tmpdir, wrong, name="wrong.key")
            for flag, file_setting, inline in ((good_path, wrong_path, wrong.decode()),
                                               ("", good_path, wrong.decode())):
                with self.subTest(flag=bool(flag)):
                    args = self._mysql_args(user="app", mysql=False, fernet_key_file=flag, password=token,
                                            env_file_values={"MSSQL_FERNET_KEY_FILE": file_setting})
                    with mock.patch.dict(os.environ, {"MSSQL_FERNET_KEY": inline}, clear=True), \
                         mock.patch.object(MSSQL.pymssql, "connect") as connect:
                        MSSQL._connect(args)
                    self.assertEqual(connect.call_args.kwargs["password"], "pw")

    @unittest.skipUnless(importlib.util.find_spec("cryptography"), "optional cryptography dependency")
    def test_fernet_env_file_key_beats_any_exported_key(self):
        # Regression: an exported MSSQL_FERNET_KEY_FILE used to beat an inline
        # DB_FERNET_KEY in the --env-file, decrypting with the wrong key.
        key, fernet = self._fernet()
        wrong, _ = self._fernet()
        token = "%%fernet%%" + fernet.encrypt(b"pw").decode()
        with tempfile.TemporaryDirectory() as tmpdir:
            good_path = self._key_file(tmpdir, key, name="good.key")
            wrong_path = self._key_file(tmpdir, wrong, name="wrong.key")
            cases = (
                # (env-file generic values, process environment)
                ({"DB_FERNET_KEY": key.decode()}, {"MSSQL_FERNET_KEY_FILE": wrong_path}),
                ({"DB_FERNET_KEY": key.decode()}, {"MSSQL_FERNET_KEY": wrong.decode()}),
                ({"DB_FERNET_KEY_FILE": good_path}, {"MSSQL_FERNET_KEY_FILE": wrong_path}),
                ({"DB_FERNET_KEY_FILE": good_path, "DB_FERNET_KEY": wrong.decode()}, {}),
                ({}, {"MSSQL_FERNET_KEY_FILE": good_path, "MSSQL_FERNET_KEY": wrong.decode()}),
            )
            for file_values, env in cases:
                with self.subTest(file=sorted(file_values), env=sorted(env)):
                    args = self._mysql_args(
                        user="app", mysql=False, password=token,
                        env_file_values=MSSQL._resolve_env_file_values({**file_values}, "MSSQL"),
                    )
                    with mock.patch.dict(os.environ, env, clear=True), \
                         mock.patch.object(MSSQL.pymssql, "connect") as connect:
                        MSSQL._connect(args)
                    self.assertEqual(connect.call_args.kwargs["password"], "pw")

    @unittest.skipUnless(importlib.util.find_spec("cryptography"), "optional cryptography dependency")
    def test_fernet_wrong_key_error_names_env_file_or_environment_source(self):
        _, fernet = self._fernet()
        wrong, _ = self._fernet()
        token = "%%fernet%%" + fernet.encrypt(b"pw").decode()
        for file_values, env, source in (
            ({"MSSQL_FERNET_KEY": wrong.decode()}, {}, "key from --env-file MSSQL_FERNET_KEY"),
            ({}, {"MSSQL_FERNET_KEY": wrong.decode()}, "key from MSSQL_FERNET_KEY"),
        ):
            with self.subTest(source=source):
                loader = MSSQL._fernet_key_loader(self._mysql_args(env_file_values=file_values), "MSSQL")
                with mock.patch.dict(os.environ, env, clear=True), self.assertRaises(ValueError) as exc:
                    MSSQL._decode_password(token, "MSSQL_PASSWORD", loader)
                self.assertIn(source + " (wrong key", str(exc.exception))

    @unittest.skipUnless(importlib.util.find_spec("cryptography"), "optional cryptography dependency")
    def test_fernet_errors_never_reveal_password_token_or_key(self):
        key, fernet = self._fernet()
        wrong, _ = self._fernet()
        token = fernet.encrypt(b"s3cret-pw").decode()
        loader = lambda k: (lambda: (k, "MSSQL_FERNET_KEY"))
        cases = (
            ("%%fernet%%" + token, loader(wrong), "wrong key, or a damaged token"),
            ("%%fernet%%" + token[:-6] + "AAAAAA", loader(key), "wrong key, or a damaged token"),
            ("%%fernet%%not-a-token", loader(key), "wrong key, or a damaged token"),
            ("%%fernet%%" + token, loader(b"short-key"), "not a valid Fernet key"),
            ("%%fernet%%" + fernet.encrypt(b"\xff").decode(), loader(key), "does not decrypt to UTF-8"),
            ("%%fernet%%" + token, None, "no Fernet key"),
        )
        for value, key_loader, reason in cases:
            with self.subTest(reason=reason):
                with self.assertRaises(ValueError) as exc:
                    MSSQL._decode_password(value, "MSSQL_PASSWORD", key_loader)
                message = str(exc.exception)
                self.assertIn(reason, message)
                for secret in ("s3cret-pw", token, key.decode(), wrong.decode()):
                    self.assertNotIn(secret, message)

    @unittest.skipUnless(importlib.util.find_spec("cryptography"), "optional cryptography dependency")
    def test_fernet_missing_or_unreadable_key_reports_where_to_set_it(self):
        _, fernet = self._fernet()
        token = "%%fernet%%" + fernet.encrypt(b"pw").decode()
        args = self._mysql_args(user="app", mysql=True, password=token, env_file_values={})
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ValueError) as exc:
                MSSQL._connect(args)
        self.assertIn("--fernet-key-file, MYSQL_FERNET_KEY_FILE, or MYSQL_FERNET_KEY", str(exc.exception))
        args.fernet_key_file = "/nonexistent/pw.key"
        with self.assertRaises(ValueError) as exc:
            MSSQL._connect(args)
        self.assertIn("cannot read Fernet key file", str(exc.exception))

    @unittest.skipUnless(importlib.util.find_spec("cryptography"), "optional cryptography dependency")
    def test_fernet_key_file_readable_by_others_warns(self):
        key, fernet = self._fernet()
        token = "%%fernet%%" + fernet.encrypt(b"pw").decode()
        for mode, warns in ((0o600, False), (0o644, True)):
            with self.subTest(mode=oct(mode)), tempfile.TemporaryDirectory() as tmpdir:
                path = self._key_file(tmpdir, key, mode=mode)
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    loader = MSSQL._fernet_key_loader(self._mysql_args(fernet_key_file=path), "MSSQL")
                    self.assertEqual(MSSQL._decode_password(token, "--password", loader), "pw")
                self.assertEqual("readable by other users" in stderr.getvalue(), warns and os.name == "posix")

    def test_env_file_relative_key_file_path_is_relative_to_env_file(self):
        values = {"DB_FERNET_KEY_FILE": "keys/pw.key", "MYSQL_FERNET_KEY_FILE": "my.key"}
        self.assertEqual(
            MSSQL._resolve_env_file_values(values, "MSSQL", base_dir="/etc/app")["MSSQL_FERNET_KEY_FILE"],
            str(Path("/etc/app") / "keys/pw.key"),
        )
        self.assertEqual(
            MSSQL._resolve_env_file_values(values, "MYSQL", base_dir="/etc/app")["MYSQL_FERNET_KEY_FILE"],
            str(Path("/etc/app") / "my.key"),
        )
        for kept in ("/abs/pw.key", "~/pw.key"):
            with self.subTest(path=kept):
                self.assertEqual(
                    MSSQL._resolve_env_file_values({"DB_FERNET_KEY_FILE": kept}, "MSSQL", base_dir="/etc/app"),
                    {"MSSQL_FERNET_KEY_FILE": kept},
                )

    @unittest.skipUnless(importlib.util.find_spec("cryptography"), "optional cryptography dependency")
    def test_main_env_file_fernet_password_with_key_beside_it_from_another_directory(self):
        key, fernet = self._fernet()
        token = "%%fernet%%" + fernet.encrypt(b"pw").decode()
        cursor = FakeCursor([{"description": None, "rowcount": 0}])
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as elsewhere:
            self._key_file(tmpdir, key, name="db.key")
            path = self._write_env_file(tmpdir, f"DB_USER=sa\nDB_PASSWORD={token}\nDB_FERNET_KEY_FILE=db.key\n")
            argv = ["mssql.py", "--env-file", str(path), "-c", "SELECT 1"]
            cwd = os.getcwd()
            try:
                os.chdir(elsewhere)
                with mock.patch.dict(os.environ, {}, clear=True), \
                     mock.patch.object(MSSQL.pymssql, "connect", return_value=FakeConn(cursor)) as connect, \
                     mock.patch("sys.argv", argv), mock.patch("sys.stdout", new=io.StringIO()):
                    MSSQL.main()
            finally:
                os.chdir(cwd)
        self.assertEqual(connect.call_args.kwargs["password"], "pw")

    def _password_file(self, tmpdir, data, mode=0o600, name="pw.txt"):
        path = Path(tmpdir) / name
        path.write_bytes(data if isinstance(data, bytes) else data.encode("utf-8"))
        path.chmod(mode)
        return str(path)

    def test_password_file_supplies_plain_and_b64_passwords(self):
        for content, expected in (
            ("p#ss$word\n", "p#ss$word"),            # echo-style newline dropped
            ("p#ss$word", "p#ss$word"),
            ("p#ss$word\r\n", "p#ss$word"),
            ("  spaced pw  \n", "  spaced pw  "),      # other whitespace kept
            ("pw\n\n", "pw\n"),                      # only one newline dropped
            ("\ufeffpw\n", "pw"),                     # UTF-8 BOM dropped
            ("%%b64%%cHcK=\n", "pw"),
        ):
            with self.subTest(content=content), tempfile.TemporaryDirectory() as tmpdir:
                args = self._mysql_args(user="app", mysql=False,
                                        password_file=self._password_file(tmpdir, content))
                with mock.patch.dict(os.environ, {"MSSQL_PASSWORD": "env-pw"}, clear=True), \
                     mock.patch.object(MSSQL.pymssql, "connect") as connect:
                    MSSQL._connect(args)
                self.assertEqual(connect.call_args.kwargs["password"], expected)

    @unittest.skipUnless(importlib.util.find_spec("cryptography"), "optional cryptography dependency")
    def test_password_file_with_fernet_token_beats_env_file_and_environment(self):
        key, fernet = self._fernet()
        for mysql, module, prefix in ((False, MSSQL.pymssql, "MSSQL"), (True, MSSQL.pymysql, "MYSQL")):
            with self.subTest(mysql=mysql), tempfile.TemporaryDirectory() as tmpdir:
                token = "%%fernet%%" + fernet.encrypt(b"file-pw").decode() + "\n"
                args = self._mysql_args(
                    user="app", mysql=mysql,
                    password_file=self._password_file(tmpdir, token),
                    fernet_key_file=self._key_file(tmpdir, key),
                    env_file_values={f"{prefix}_PASSWORD": "envfile-pw"},
                )
                with mock.patch.dict(os.environ, {f"{prefix}_PASSWORD": "env-pw"}, clear=True), \
                     mock.patch.object(module, "connect") as connect:
                    MSSQL._connect(args)
                self.assertEqual(connect.call_args.kwargs["password"], b"file-pw" if mysql else "file-pw")

    def test_password_file_errors_never_reveal_contents(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            cases = (
                (str(Path(tmpdir) / "missing.txt"), "cannot read password file"),
                (self._password_file(tmpdir, b"s3cret\xff\n", name="latin.txt"), "is not UTF-8 text"),
                (self._password_file(tmpdir, b"s3cret" * 20000, name="big.txt"), "larger than 65536 bytes"),
                (self._password_file(tmpdir, "%%b64%%s3cret!!\n", name="bad.txt"), "--password-file: invalid %%b64%%"),
            )
            for path, reason in cases:
                with self.subTest(reason=reason):
                    args = self._mysql_args(user="app", mysql=False, password_file=path)
                    with mock.patch.dict(os.environ, {}, clear=True), self.assertRaises(ValueError) as exc:
                        MSSQL._connect(args)
                    self.assertIn(reason, str(exc.exception))
                    self.assertNotIn("s3cret", str(exc.exception))

    # ── --check-password ──────────────────────────────────────────────────

    def _check_password(self, args, typed=None, env=None):
        stdin = mock.Mock(isatty=mock.Mock(return_value=typed is not None))
        err = io.StringIO()
        with mock.patch.dict(os.environ, env or {}, clear=True), \
             mock.patch.object(MSSQL.pymssql, "connect") as mssql_connect, \
             mock.patch.object(MSSQL.pymysql, "connect") as mysql_connect, \
             mock.patch("sys.stderr", err):
            code = MSSQL.check_password(args, stdin=stdin, prompt=lambda _: typed)
        mssql_connect.assert_not_called()
        mysql_connect.assert_not_called()
        return code, err.getvalue()

    def test_check_password_reports_source_decoding_and_fingerprint_without_revealing_it(self):
        import hashlib
        encoded = "%%b64%%" + base64.b64encode(b"s3cret\n").decode()
        for mysql, prefix in ((False, "MSSQL"), (True, "MYSQL")):
            for source, args_kw, env, label in (
                ("flag", {"password": "s3cret"}, {}, "-W/--password"),
                ("env_file", {"env_file": "app.env", "env_file_values": {f"{prefix}_PASSWORD": encoded}},
                 {}, "--env-file 'app.env'"),
                ("environment", {}, {f"{prefix}_PASSWORD": encoded}, f"environment variable {prefix}_PASSWORD"),
            ):
                with self.subTest(mysql=mysql, source=source):
                    args = self._mysql_args(user="app", mysql=mysql, **args_kw)
                    code, out = self._check_password(args, env=env)
                    self.assertEqual(code, 0)
                    self.assertIn(label, out)
                    self.assertIn("6 characters, 6 UTF-8 bytes", out)
                    self.assertIn(hashlib.sha256(b"s3cret").hexdigest()[:16], out)
                    self.assertIn("base64-decoded" if source != "flag" else "plain text", out)
                    self.assertNotIn("s3cret", out)
                    self.assertNotIn("warning", out)

    def test_check_password_flags_characters_that_break_logins(self):
        for password, user, expected in (
            ("pw\r", "app", "U+000D"),
            (" pw", "app", "leading or trailing whitespace"),
            ("p\u00a0w", "app", "non-breaking/zero-width space"),
            ("pw", "DOM\\me", "DOMAIN\\user"),
            ("pw", "", "no user set"),
            ("", "app", "password is empty"),
        ):
            with self.subTest(password=password, user=user):
                code, out = self._check_password(self._mysql_args(user=user, mysql=False, password=password))
                self.assertEqual(code, 0)
                self.assertIn(expected, out)

    def test_check_password_compares_with_typed_password(self):
        args = self._mysql_args(user="app", mysql=False, password="%%b64%%" + base64.b64encode(b"s3cret\r\n\n").decode())
        for typed, code_expected, text in (
            ("s3cret\r\n", 0, "MATCH"),
            ("s3cret", 1, "one is a prefix of the other"),
            ("s3cRet\r\n", 1, "first difference at character 4"),
            ("", 0, None),
        ):
            with self.subTest(typed=typed):
                code, out = self._check_password(args, typed=typed)
                self.assertEqual(code, code_expected)
                if text:
                    self.assertIn(text, out)
                else:
                    self.assertNotIn("  compare:", out)

    @unittest.skipUnless(importlib.util.find_spec("cryptography"), "optional cryptography dependency")
    def test_check_password_fernet_names_key_source_and_reports_failures(self):
        key, fernet = self._fernet()
        token = "%%fernet%%" + fernet.encrypt(b"s3cret").decode()
        with tempfile.TemporaryDirectory() as tmpdir:
            key_path = self._key_file(tmpdir, key)
            code, out = self._check_password(self._mysql_args(
                user="app", mysql=False, password=token, fernet_key_file=key_path))
            self.assertEqual(code, 0)
            self.assertIn(f"decrypted with key from --fernet-key-file '{key_path}'", out)
            wrong = self._key_file(tmpdir, self._fernet()[0], name="wrong.key")
            code, out = self._check_password(self._mysql_args(
                user="app", mysql=False, password=token, fernet_key_file=wrong))
            self.assertEqual(code, 1)
            self.assertIn("Password check failed", out)
            self.assertNotIn("s3cret", out)
            self.assertNotIn(key.decode(), out)

    def test_main_check_password_exits_without_connecting_and_rejects_trusted(self):
        with mock.patch.object(sys, "argv", ["mssql.py", "-U", "app", "-W", "pw", "--check-password"]), \
             mock.patch.dict(os.environ, {}, clear=True), \
             mock.patch.object(MSSQL, "build_connection") as build, \
             mock.patch("sys.stderr", io.StringIO()), \
             mock.patch("sys.stdin", mock.Mock(isatty=mock.Mock(return_value=False))), \
             self.assertRaises(SystemExit) as exc:
            MSSQL.main()
        self.assertEqual(exc.exception.code, 0)
        build.assert_not_called()
        with mock.patch.object(sys, "argv", ["mssql.py", "-E", "--check-password"]), \
             mock.patch("sys.stderr", io.StringIO()) as err, self.assertRaises(SystemExit) as exc:
            MSSQL.main()
        self.assertEqual(exc.exception.code, 2)
        self.assertIn("--check-password cannot be combined with --trusted-connection", err.getvalue())

    @unittest.skipUnless(os.path.isdir("/dev/fd"), "needs /dev/fd (process substitution paths)")
    def test_password_file_from_pipe_survives_reconnect(self):
        # --password-file <(cmd) gives a /dev/fd/N pipe that can be read only
        # once; .reconnect used to get an empty password and fail to log in.
        read_fd, write_fd = os.pipe()
        os.write(write_fd, b"pipe-pw\n")
        os.close(write_fd)
        args = self._mysql_args(user="app", mysql=False, password_file=f"/dev/fd/{read_fd}")
        try:
            with mock.patch.dict(MSSQL._ONE_SHOT_SECRET_CACHE, clear=True), \
                 mock.patch.dict(os.environ, {}, clear=True), \
                 mock.patch.object(MSSQL.pymssql, "connect") as connect, \
                 mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL._connect(args)   # startup
                MSSQL._connect(args)   # .reconnect
                MSSQL._connect(args)   # e.g. MySQL KILL QUERY side connection
        finally:
            os.close(read_fd)
        self.assertEqual([c.kwargs["password"] for c in connect.call_args_list], ["pipe-pw"] * 3)
        self.assertNotIn("by other users", stderr.getvalue())  # pipe modes aren't meaningful

    @unittest.skipUnless(os.path.isdir("/dev/fd") and importlib.util.find_spec("cryptography"),
                         "needs /dev/fd and cryptography")
    def test_fernet_key_file_from_pipe_survives_reconnect(self):
        key, fernet = self._fernet()
        token = "%%fernet%%" + fernet.encrypt(b"pw").decode()
        read_fd, write_fd = os.pipe()
        os.write(write_fd, key + b"\n")
        os.close(write_fd)
        args = self._mysql_args(user="app", mysql=False, password=token, fernet_key_file=f"/dev/fd/{read_fd}")
        try:
            with mock.patch.dict(MSSQL._ONE_SHOT_SECRET_CACHE, clear=True), \
                 mock.patch.dict(os.environ, {}, clear=True), \
                 mock.patch.object(MSSQL.pymssql, "connect") as connect:
                MSSQL._connect(args)
                MSSQL._connect(args)
        finally:
            os.close(read_fd)
        self.assertEqual([c.kwargs["password"] for c in connect.call_args_list], ["pw", "pw"])

    @unittest.skipUnless(hasattr(os, "mkfifo"), "needs named pipes")
    def test_password_file_named_pipe_is_not_permission_warned_and_is_cached(self):
        # A FIFO's (or terminal's) mode says nothing about the secret at rest,
        # so no chmod warning even when it is world-readable.
        import threading
        with tempfile.TemporaryDirectory() as tmpdir, \
             mock.patch.dict(MSSQL._ONE_SHOT_SECRET_CACHE, clear=True):
            path = os.path.join(tmpdir, "pw.fifo")
            os.mkfifo(path, 0o644)
            os.chmod(path, 0o644)
            writer = threading.Thread(target=lambda: Path(path).write_bytes(b"fifo-pw\n"))
            writer.start()
            args = self._mysql_args(user="app", mysql=False, password_file=path)
            try:
                with mock.patch.dict(os.environ, {}, clear=True), \
                     mock.patch.object(MSSQL.pymssql, "connect") as connect, \
                     mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL._connect(args)
                    MSSQL._connect(args)   # would block forever without the cache
            finally:
                writer.join(timeout=5)
        self.assertEqual([c.kwargs["password"] for c in connect.call_args_list], ["fifo-pw"] * 2)
        self.assertNotIn("by other users", stderr.getvalue())

    def test_password_file_regular_file_is_reread_so_rotation_is_picked_up(self):
        with tempfile.TemporaryDirectory() as tmpdir, \
             mock.patch.dict(MSSQL._ONE_SHOT_SECRET_CACHE, clear=True):
            path = self._password_file(tmpdir, "old-pw\n")
            args = self._mysql_args(user="app", mysql=False, password_file=path)
            with mock.patch.dict(os.environ, {}, clear=True), \
                 mock.patch.object(MSSQL.pymssql, "connect") as connect:
                MSSQL._connect(args)
                Path(path).write_text("new-pw\n", encoding="utf-8")
                MSSQL._connect(args)
            self.assertEqual(MSSQL._ONE_SHOT_SECRET_CACHE, {})
        self.assertEqual([c.kwargs["password"] for c in connect.call_args_list], ["old-pw", "new-pw"])

    def test_empty_password_or_key_file_is_rejected_before_connecting(self):
        for content in ("", "\n", "  \r\n"):
            for which in ("password", "key"):
                with self.subTest(content=content, which=which), tempfile.TemporaryDirectory() as tmpdir:
                    path = self._password_file(tmpdir, content)
                    if which == "password":
                        args = self._mysql_args(user="app", mysql=True, password_file=path)
                        expected = f"--password-file: password file '{path}' is empty"
                    else:
                        args = self._mysql_args(user="app", mysql=True, password="%%fernet%%gAAAA",
                                                fernet_key_file=path)
                        expected = f"--fernet-key-file: Fernet key file '{path}' is empty"
                    if which == "key" and not importlib.util.find_spec("cryptography"):
                        continue
                    with mock.patch.dict(os.environ, {}, clear=True), \
                         mock.patch.object(MSSQL.pymysql, "connect") as connect, \
                         self.assertRaises(ValueError) as exc:
                        MSSQL._connect(args)
                    connect.assert_not_called()
                    self.assertEqual(str(exc.exception), expected)

    def test_password_file_readable_by_others_warns(self):
        for mode, expected in ((0o600, None), (0o640, "readable"), (0o604, "readable"),
                               (0o620, "writable"), (0o602, "writable"), (0o610, "accessible")):
            with self.subTest(mode=oct(mode)), tempfile.TemporaryDirectory() as tmpdir:
                args = self._mysql_args(user="app", mysql=False,
                                        password_file=self._password_file(tmpdir, "pw\n", mode=mode))
                with mock.patch.dict(os.environ, {}, clear=True), \
                     mock.patch.object(MSSQL.pymssql, "connect"), \
                     mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL._connect(args)
                if expected is None or os.name != "posix":
                    self.assertNotIn("by other users", stderr.getvalue())
                else:
                    self.assertIn(f"password file '{args.password_file}' is {expected} by other users",
                                  stderr.getvalue())

    def test_main_rejects_password_file_with_password_or_trusted_connection(self):
        for extra, message in ((["-W", "pw"], "mutually exclusive"),
                               (["-E"], "--trusted-connection cannot be combined")):
            with self.subTest(extra=extra):
                argv = ["mssql.py", "--password-file", "/x/pw.txt", *extra]
                with mock.patch.object(MSSQL, "build_connection") as connect, \
                     mock.patch("sys.argv", argv), \
                     mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    with self.assertRaises(SystemExit) as exc:
                        MSSQL.main()
                self.assertEqual(exc.exception.code, 2)
                connect.assert_not_called()
                self.assertIn(message, stderr.getvalue())

    def test_fernet_without_cryptography_installed_gives_install_hint(self):
        loader = mock.Mock()
        with mock.patch.dict(sys.modules, {"cryptography": None, "cryptography.fernet": None}):
            with self.assertRaises(ValueError) as exc:
                MSSQL._decode_password("%%fernet%%gAAAA", "--password", loader)
        self.assertIn("pip install cryptography", str(exc.exception))
        loader.assert_not_called()

    def test_plain_and_b64_passwords_never_load_fernet_key(self):
        loader = mock.Mock(side_effect=AssertionError("key loaded"))
        self.assertEqual(MSSQL._decode_password("plain", "X", loader), "plain")
        self.assertEqual(MSSQL._decode_password("%%b64%%cHc=", "X", loader), "pw")

    def test_main_reports_invalid_b64_password_before_connecting(self):
        argv = ["mssql.py", "-U", "app", "-W", "%%b64%%not*base64", "-c", "SELECT 1"]
        # Fail fast if decoding regresses: a plain Mock connection would make
        # main() loop forever on the fake cursor's always-truthy nextset().
        with mock.patch.dict(os.environ, {}, clear=True), \
             mock.patch.object(MSSQL.pymssql, "connect",
                               side_effect=AssertionError("connected despite invalid password")) as connect, \
             mock.patch("sys.argv", argv), \
             mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            with self.assertRaises(SystemExit) as exc:
                MSSQL.main()
        self.assertEqual(exc.exception.code, 1)
        connect.assert_not_called()
        self.assertIn("--password: invalid %%b64%% base64 password", stderr.getvalue())
        self.assertNotIn("not*base64", stderr.getvalue())

    def test_main_empty_password_and_reconnect_override_environment(self):
        for mysql, module, prefix in ((False, MSSQL.pymssql, "MSSQL"), (True, MSSQL.pymysql, "MYSQL")):
            with self.subTest(mysql=mysql):
                connections = [mock.Mock(), mock.Mock()]
                argv = ["mssql.py", "-U", "app", "-W", ""] + (["--mysql"] if mysql else [])
                with mock.patch.dict(os.environ, {f"{prefix}_PASSWORD": "env-pw"}, clear=True), \
                     mock.patch.object(module, "connect", side_effect=connections) as connect, \
                     mock.patch.object(MSSQL, "interactive_loop", side_effect=lambda ctx: MSSQL.run_dot_command(".reconnect", ctx)), \
                     mock.patch("sys.argv", argv), \
                     mock.patch("sys.stdin.isatty", return_value=True), \
                     mock.patch("sys.stderr", new=io.StringIO()):
                    MSSQL.main()
                self.assertEqual(len(connect.call_args_list), 2)
                for call in connect.call_args_list:
                    self.assertEqual(call.kwargs["password"], b"" if mysql else "")

    def test_trusted_connection_rejects_explicit_empty_password(self):
        with mock.patch.object(MSSQL, "build_connection") as connect, \
             mock.patch("sys.argv", ["mssql.py", "-E", "-W", ""]), \
             mock.patch("sys.stderr", new=io.StringIO()):
            with self.assertRaises(SystemExit) as exc:
                MSSQL.main()
        self.assertEqual(exc.exception.code, 2)
        connect.assert_not_called()

    def test_skipped_transaction_controls_preserve_pending_rows(self):
        for driver, conn_type in (("pymssql", PymssqlTransactionConn),
                                  ("pyodbc", OdbcTransactionConn)):
            for control in ("COMMIT", "ROLLBACK"):
                with self.subTest(driver=driver, control=control):
                    ctx = self._transaction_ctx(conn=conn_type())
                    ctx["driver_name"] = driver
                    conn = ctx["conn"]
                    with mock.patch("sys.stderr", new=io.StringIO()):
                        for sql in ("BEGIN TRAN", "INSERT INTO t VALUES (1)",
                                    f"IF 1 = 0 {control}", "INSERT INTO t VALUES (2)"):
                            self.assertTrue(MSSQL.execute_sql(sql, ctx))
                        self.assertEqual(ctx["transaction_depth"], 1)
                        self.assertEqual(conn.depth, 1)
                        self.assertEqual(conn.pending, [1, 2])
                        self.assertEqual(conn.durable, [])
                        self.assertTrue(MSSQL.execute_sql("COMMIT", ctx))
                    conn.close()
                    self.assertEqual(conn.durable, [1, 2])
                    self.assertEqual(conn.autocommit_calls, [])

    def test_skipped_begin_leaves_following_work_owned_by_client(self):
        ctx = self._transaction_ctx()
        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertTrue(MSSQL.execute_sql("IF 1 = 0 BEGIN TRAN", ctx))
            self.assertEqual(ctx["transaction_depth"], 0)
            self.assertTrue(MSSQL.execute_sql("INSERT INTO t VALUES (1)", ctx))
        self.assertEqual(ctx["conn"].durable, [1])
        self.assertEqual(ctx["conn"].depth, 0)

    def test_named_rollback_across_commands_refreshes_actual_state(self):
        ctx = self._transaction_ctx()
        with mock.patch("sys.stderr", new=io.StringIO()):
            for sql in ("BEGIN TRAN outer_name", "INSERT INTO t VALUES (1)",
                        "ROLLBACK TRAN outer_name"):
                self.assertTrue(MSSQL.execute_sql(sql, ctx))
            self.assertEqual(ctx["transaction_depth"], 0)
            self.assertFalse(ctx["transaction_open"])
            self._transaction_import(ctx, "id\n2\n")
        self.assertEqual(ctx["conn"].durable, [2])
        self.assertEqual(ctx["conn"].depth, 0)

    def test_failed_transaction_verification_blocks_following_work(self):
        ctx = self._transaction_ctx()
        conn = ctx["conn"]
        cursor_factory = conn.cursor
        def failing_sync_cursor():
            cursor = cursor_factory()
            execute = cursor.execute
            def fail_sync(sql, params=()):
                if sql.startswith("SELECT XACT_STATE"):
                    raise FakePymssqlError("state unavailable")
                return execute(sql, params)
            cursor.execute = fail_sync
            return cursor
        conn.cursor = failing_sync_cursor
        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            self.assertFalse(MSSQL.execute_sql("BEGIN TRAN", ctx))
            before = list(conn.executed)
            self.assertFalse(MSSQL.execute_sql("INSERT INTO t VALUES (1)", ctx))
            MSSQL.import_data("missing.csv t", ctx)
        self.assertFalse(ctx["connection_usable"])
        self.assertEqual(conn.executed, before)
        self.assertIn("Cannot verify transaction state", stderr.getvalue())

    def test_odbc_select_then_explicit_commit_is_durable(self):
        ctx = self._transaction_ctx(conn=OdbcTransactionConn())
        ctx["driver_name"] = "pyodbc"
        conn = ctx["conn"]
        with mock.patch("sys.stderr", new=io.StringIO()):
            for sql in ("SELECT id FROM t", "BEGIN TRAN", "BEGIN TRAN",
                        "INSERT INTO t VALUES (1)", "COMMIT"):
                self.assertTrue(MSSQL.execute_sql(sql, ctx))
            self.assertEqual(conn.depth, 1)
            self.assertEqual(conn.durable, [])
            self.assertTrue(MSSQL.execute_sql("COMMIT", ctx))
        conn.close()
        self.assertEqual(conn.durable, [1])
        self.assertEqual(ctx["transaction_depth"], 0)
        self.assertEqual(conn.autocommit_calls, [False, True])

    def test_implicit_transactions_leave_commit_to_user(self):
        # With SET IMPLICIT_TRANSACTIONS ON the tool's driver BEGIN nested in
        # the session's transaction, so its COMMIT made nothing durable and
        # restoring autocommit rolled the rows back.
        for ending, durable in (("COMMIT", [1, 2]), ("ROLLBACK", [])):
            with self.subTest(ending=ending):
                ctx = self._transaction_ctx(conn=ImplicitTransactionConn())
                conn = ctx["conn"]
                with mock.patch("sys.stderr", new=io.StringIO()):
                    for sql in ("SET IMPLICIT_TRANSACTIONS ON", "INSERT INTO t VALUES (1)",
                                "INSERT INTO t VALUES (2)"):
                        self.assertTrue(MSSQL.execute_sql(sql, ctx))
                    self.assertTrue(ctx["implicit_transactions"])
                    self.assertEqual(ctx["transaction_depth"], 1)
                    self.assertEqual(conn.durable, [])
                    self.assertTrue(MSSQL.execute_sql(ending, ctx))
                self.assertEqual(conn.durable, durable)
                self.assertEqual(ctx["transaction_depth"], 0)
                self.assertEqual(conn.autocommit_calls, [])

    def test_implicit_transactions_off_again_restores_owned_batches(self):
        ctx = self._transaction_ctx(conn=ImplicitTransactionConn())
        conn = ctx["conn"]
        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertTrue(MSSQL.execute_sql("SET IMPLICIT_TRANSACTIONS ON", ctx))
            self.assertTrue(MSSQL.execute_sql("SET IMPLICIT_TRANSACTIONS OFF", ctx))
            self.assertFalse(ctx["implicit_transactions"])
            self.assertTrue(MSSQL.execute_sql("INSERT INTO t VALUES (1)", ctx))
        self.assertEqual(conn.durable, [1])
        self.assertEqual(ctx["transaction_depth"], 0)

    def test_implicit_transaction_verification_failures_block_following_work(self):
        for failure in ("open", "execute", "fetch", "empty", "close", "state"):
            with self.subTest(failure=failure):
                conn = ImplicitTransactionConn()
                ctx = self._transaction_ctx(conn=conn)
                factory = conn.cursor
                def failing_cursor():
                    if failure == "open" and conn.implicit:
                        raise FakePymssqlError("verification cursor unavailable")
                    cursor = factory()
                    execute, fetchall, close = cursor.execute, cursor.fetchall, cursor.close
                    selected_sql = ""
                    def execute_with_failure(sql, params=()):
                        nonlocal selected_sql
                        selected_sql = sql
                        if (failure == "execute" and sql == "SELECT @@OPTIONS & 2"
                                or failure == "state" and sql.startswith("SELECT XACT_STATE")):
                            raise FakePymssqlError("verification failed")
                        return execute(sql, params)
                    def fetch_with_failure():
                        if selected_sql == "SELECT @@OPTIONS & 2":
                            if failure == "fetch":
                                raise FakePymssqlError("verification fetch failed")
                            if failure == "empty":
                                return []
                        return fetchall()
                    def close_with_failure():
                        close()
                        if failure == "close" and selected_sql == "SELECT @@OPTIONS & 2":
                            raise FakePymssqlError("verification close failed")
                    cursor.execute = execute_with_failure
                    cursor.fetchall = fetch_with_failure
                    cursor.close = close_with_failure
                    return cursor
                conn.cursor = failing_cursor
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    self.assertFalse(MSSQL.execute_sql("SET IMPLICIT_TRANSACTIONS ON", ctx))
                    before = list(conn.executed)
                    self.assertFalse(MSSQL.execute_sql("INSERT INTO t VALUES (7)", ctx))
                    MSSQL.import_data("unused.csv t", ctx)
                    MSSQL.export_data("t unused.csv", ctx)
                self.assertTrue(conn.implicit)
                self.assertFalse(ctx.get("connection_usable", True))
                self.assertEqual(conn.executed, before)
                self.assertEqual(conn.autocommit_calls, [])
                self.assertIn("Cannot verify", stderr.getvalue())
                self.assertIn(".reconnect", stderr.getvalue())

    def test_direct_query_errors_recover_or_block_transaction_state(self):
        for operation in ("metadata", "foreign_key", "identity_enable", "export_execute", "export_fetch"):
            for outcome in ("deadlock", "statement_error", "unverified"):
                with self.subTest(operation=operation, outcome=outcome), tempfile.TemporaryDirectory() as tmpdir:
                    ctx = self._transaction_ctx(mysql=operation == "foreign_key")
                    conn = ctx["conn"]
                    with mock.patch("sys.stderr", new=io.StringIO()):
                        self.assertTrue(MSSQL.execute_sql("BEGIN TRAN", ctx))
                        self.assertTrue(MSSQL.execute_sql("INSERT INTO t VALUES (1)", ctx))
                    factory = conn.cursor
                    failed = False
                    def fail_query():
                        nonlocal failed
                        failed = True
                        if outcome != "statement_error":
                            conn.discard()
                        raise conn.error_type("query failed; transaction may have rolled back")
                    def failing_cursor():
                        cursor = factory()
                        execute = cursor.execute
                        export_selected = False
                        def execute_with_failure(sql, params=()):
                            nonlocal export_selected
                            if failed and outcome == "unverified" and (
                                    sql.startswith("SELECT XACT_STATE") or sql == "DO 0"):
                                raise conn.error_type("state unavailable")
                            if not failed and (
                                    operation == "metadata" and "INFORMATION_SCHEMA.COLUMNS" in sql
                                    or operation == "foreign_key" and "REFERENTIAL_CONSTRAINTS" in sql
                                    or operation == "identity_enable" and sql.startswith("SET IDENTITY_INSERT")
                                    or operation == "export_execute" and sql == "SELECT * FROM [dbo].[t]"):
                                fail_query()
                            export_selected = sql == "SELECT * FROM [dbo].[t]"
                            result = execute(sql, params)
                            if operation == "identity_enable" and "INFORMATION_SCHEMA.COLUMNS" in sql:
                                cursor.rows = [("id", "int", "NO", 0, 1)]
                            return result
                        def fetchmany(size):
                            if operation == "export_fetch" and export_selected and not failed:
                                fail_query()
                            return []
                        cursor.execute = execute_with_failure
                        cursor.fetchmany = fetchmany
                        return cursor
                    conn.cursor = failing_cursor
                    target = Path(tmpdir) / "out.csv"
                    target.write_text("previous export", encoding="utf-8")
                    source = Path(tmpdir) / "rows.csv"
                    source.write_text("id\n3\n", encoding="utf-8")
                    with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                        if operation.startswith("export"):
                            MSSQL.export_data(f"t {quote_dot_arg(target)}", ctx)
                        else:
                            options = (" --truncate" if operation == "foreign_key" else
                                       " --keep-identity" if operation == "identity_enable" else "")
                            MSSQL.import_data(f"{quote_dot_arg(source)} t" + options, ctx)
                        before = list(conn.executed)
                        next_ok = MSSQL.execute_sql("INSERT INTO t VALUES (2)", ctx)
                    self.assertTrue(failed)
                    self.assertIn("query failed", stderr.getvalue())
                    self.assertEqual(target.read_text(encoding="utf-8"), "previous export")
                    self.assertEqual(set(export_files(tmpdir)), {target, source})
                    if outcome == "unverified":
                        self.assertFalse(ctx.get("connection_usable", True))
                        self.assertFalse(next_ok)
                        self.assertEqual(conn.executed, before)
                        self.assertIn("Cannot verify transaction state", stderr.getvalue())
                    else:
                        self.assertTrue(next_ok)
                        self.assertTrue(ctx.get("connection_usable", True))
                        self.assertEqual(ctx["transaction_depth"], conn.depth)
                        self.assertEqual(conn.depth, int(outcome == "statement_error"))
                        self.assertEqual(conn.durable, [] if outcome == "statement_error" else [2])
                        self.assertEqual(conn.pending, [1, 2] if outcome == "statement_error" else [])

    def test_recovery_verifies_transactions_before_allowing_more_sql(self):
        for mysql in (False, True):
            for operation in ("metadata", "import", "truncate", "interrupt"):
                for outcome in ("deadlock", "statement_error", "unverified"):
                    with self.subTest(mysql=mysql, operation=operation, outcome=outcome), tempfile.TemporaryDirectory() as tmpdir:
                        ctx = self._transaction_ctx(mysql=mysql)
                        conn = ctx["conn"]
                        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                            MSSQL.execute_sql("BEGIN TRAN", ctx)
                            MSSQL.execute_sql("INSERT INTO t VALUES (1)", ctx)
                            factory = conn.cursor
                            failed = False
                            import_stderr = ""

                            def failing_cursor(cursor_class=None):
                                cur = factory()
                                execute = cur.execute

                                def execute_with_failure(sql, params=()):
                                    nonlocal failed
                                    if failed and outcome == "unverified" and (
                                            sql.startswith("SELECT XACT_STATE") or sql == "DO 0"):
                                        raise conn.error_type("state probe unavailable")
                                    trigger = (
                                        operation == "metadata" and (
                                            "sys.databases" in sql or "INFORMATION_SCHEMA.SCHEMATA" in sql)
                                        or operation == "import" and sql.startswith(("BEGIN TRY", "INSERT"))
                                        or operation == "truncate" and sql.startswith(("TRUNCATE", "DELETE")))
                                    if trigger and not failed:
                                        failed = True
                                        if outcome != "statement_error":
                                            conn.discard()
                                        raise conn.error_type("operation failed")
                                    result = execute(sql, params)
                                    if "REFERENTIAL_CONSTRAINTS" in sql:
                                        cur.rows = [(0,)]
                                    return result

                                cur.execute = execute_with_failure
                                return cur

                            conn.cursor = failing_cursor
                            if operation == "metadata":
                                MSSQL.run_dot_command(".databases", ctx)
                            elif operation == "interrupt":
                                failed = True
                                if outcome != "statement_error":
                                    conn.discard()
                                MSSQL._handle_repl_interrupt(ctx)
                            else:
                                import_stderr = self._transaction_import(
                                    ctx, "id\n3\n" if operation == "import" else "id\n",
                                    "--truncate" if operation == "truncate" else "")
                            before = list(conn.executed)
                            ok = MSSQL.execute_sql("INSERT INTO t VALUES (2)", ctx)
                            if outcome == "unverified":
                                blocked_path = quote_dot_arg(Path(tmpdir) / "unused.csv")
                                MSSQL.import_data(f"{blocked_path} t", ctx)
                                MSSQL.export_data(f"t {blocked_path}", ctx)
                        self.assertTrue(failed)
                        if outcome == "unverified":
                            self.assertFalse(ok)
                            self.assertFalse(ctx["connection_usable"])
                            self.assertEqual(conn.executed, before)
                            self.assertIn("Cannot verify transaction state", stderr.getvalue() + import_stderr)
                            self.assertIn(".reconnect", stderr.getvalue())
                        else:
                            self.assertTrue(ok)
                            self.assertEqual(ctx["transaction_depth"], conn.depth)
                            self.assertEqual(conn.pending, [1, 2] if outcome == "statement_error" else [])
                            self.assertEqual(conn.durable, [] if outcome == "statement_error" else [2])

    def test_import_skip_does_not_retry_when_transaction_verification_fails(self):
        ctx = self._transaction_ctx()
        conn = ctx["conn"]
        with mock.patch("sys.stderr", new=io.StringIO()):
            MSSQL.execute_sql("BEGIN TRAN", ctx)
        factory = conn.cursor
        attempts = []

        def failing_cursor():
            cur = factory()
            execute = cur.execute

            def execute_with_failure(sql, params=()):
                if sql.startswith("BEGIN TRY"):
                    attempts.append(sql)
                    conn.discard()
                    raise FakePymssqlError("batch failed")
                if sql.startswith("SELECT XACT_STATE"):
                    raise FakePymssqlError("state probe failed")
                return execute(sql, params)

            cur.execute = execute_with_failure
            return cur

        conn.cursor = failing_cursor
        stderr = self._transaction_import(ctx, "id\n1\n2\n", "--on-error skip")
        self.assertEqual(len(attempts), 1)
        self.assertFalse(ctx["connection_usable"])
        self.assertIn("batch failed", stderr)
        self.assertIn("Cannot verify transaction state", stderr)

    def test_implicit_transaction_import_waits_for_user_commit(self):
        ctx = self._transaction_ctx(conn=ImplicitTransactionConn())
        conn = ctx["conn"]
        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertTrue(MSSQL.execute_sql("SET IMPLICIT_TRANSACTIONS ON", ctx))
        self._transaction_import(ctx, "id\n1\n2\n", "--batch 1")
        self.assertEqual(conn.durable, [])
        self.assertEqual(ctx["transaction_depth"], 1)
        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertTrue(MSSQL.execute_sql("COMMIT", ctx))
        self.assertEqual(conn.durable, [1, 2])

    def test_pymssql_import_skip_retries_rows_with_named_params(self):
        # A failed batch is retried row by row; each retry must use the same
        # %(pN)s parameter mapping as the batch, or every row fails.
        ctx = self._transaction_ctx()
        stderr = self._transaction_import(ctx, "id\n1\nbad\n3\n", "--on-error skip")
        self.assertEqual(ctx["conn"].durable, [1, 3])
        self.assertIn("1 row(s) skipped", stderr)

    def test_odbc_owned_batches_and_imports_restore_autocommit(self):
        ctx = self._transaction_ctx(conn=OdbcTransactionConn())
        ctx["driver_name"] = "pyodbc"
        conn = ctx["conn"]
        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertTrue(MSSQL.execute_sql("INSERT INTO t VALUES (1)", ctx))
            self.assertFalse(MSSQL.execute_sql("INSERT INTO t VALUES (2); FAIL", ctx))
            self._transaction_import(ctx, "id\n3\n4\n", "--batch 1")
        self.assertEqual(conn.durable, [1, 3, 4])
        self.assertEqual(conn.depth, 0)
        self.assertTrue(conn.autocommit)

    def test_odbc_import_joins_explicit_transaction_and_failed_begin_rolls_back(self):
        ctx = self._transaction_ctx(conn=OdbcTransactionConn())
        ctx["driver_name"] = "pyodbc"
        conn = ctx["conn"]
        with mock.patch("sys.stderr", new=io.StringIO()):
            self.assertFalse(MSSQL.execute_sql("BEGIN TRAN; INSERT INTO t VALUES (9); FAIL", ctx))
            self.assertEqual(conn.depth, 0)
            self.assertTrue(MSSQL.execute_sql("BEGIN TRAN", ctx))
            self._transaction_import(ctx, "id\n1\n2\n", "--batch 1")
            self.assertEqual(conn.pending, [1, 2])
            self.assertEqual(conn.durable, [])
            self.assertEqual(conn.autocommit_calls, [])
            self.assertTrue(MSSQL.execute_sql("COMMIT", ctx))
        self.assertEqual(conn.durable, [1, 2])

    @unittest.skipUnless(importlib.util.find_spec("sqlglot"), "optional SQLGlot dependency")
    def test_export_rejects_all_semicolon_free_write_batches(self):
        queries = (
            "SELECT 1 DELETE FROM dbo.victims",
            "SELECT 1 AS id\nDELETE FROM dbo.victims",
            "SELECT 1 AS id UPDATE t SET id = 2",
            "SELECT 1 AS id INSERT INTO t VALUES (2)",
            "SELECT 1 AS id EXEC p",
            "SELECT 1 AS id BEGIN TRAN",
            "WITH x AS (SELECT 1 AS id) SELECT id FROM x DELETE FROM t",
            "WITH x AS (DELETE FROM t) SELECT * FROM x",
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "out.csv"
            for sql in queries:
                with self.subTest(sql=sql):
                    path.write_text("original\n", encoding="utf-8")
                    conn = FakeConn()
                    with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                        MSSQL.export_data(
                            f"- {quote_dot_arg(path)} --query {quote_dot_arg(sql)}",
                            {"conn": conn},
                        )
                    self.assertEqual(conn._cursor.executed, [])
                    self.assertIn("read-only SELECT", stderr.getvalue())
                    self.assertEqual(path.read_text(), "original\n")
                    self.assertEqual(list(Path(tmpdir).iterdir()), [path])

    @unittest.skipUnless(importlib.util.find_spec("sqlglot"), "optional SQLGlot dependency")
    def test_export_rejects_exec_that_sqlglot_reads_as_table_alias(self):
        # SQLGlot parses "FROM t EXEC('...')" as table t aliased EXEC with a
        # column list; SQL Server runs the EXEC as a second statement.
        queries = (
            "SELECT v FROM dbo.t EXEC('DELETE FROM dbo.t')",
            "SELECT v FROM dbo.t EXECUTE('DELETE FROM dbo.t')",
            "SELECT TOP (1) v FROM dbo.t /* a /* b */ c */ eXeCuTe('DELETE FROM dbo.t')",
            "SELECT v FROM dbo.t\r\nEXEC (N'DROP TABLE dbo.t')",
            "SELECT v FROM dbo.t SET IMPLICIT_TRANSACTIONS ON",
            "SELECT v FROM dbo.t USE master",
            "SELECT v FROM dbo.t TRUNCATE TABLE dbo.t",
        )
        for sql in queries:
            with self.subTest(sql=sql):
                with self.assertRaisesRegex(ValueError, "read-only SELECT"):
                    MSSQL._validate_export_query(sql, "mssql")
                conn = FakeConn()
                with tempfile.TemporaryDirectory() as tmpdir, \
                     mock.patch("sys.stderr", new=io.StringIO()):
                    MSSQL.export_data(
                        f"- {quote_dot_arg(Path(tmpdir) / 'out.csv')} --query {quote_dot_arg(sql)}",
                        {"conn": conn})
                self.assertEqual(conn._cursor.executed, [])

    @unittest.skipUnless(importlib.util.find_spec("sqlglot"), "optional SQLGlot dependency")
    def test_export_accepts_semicolon_in_string_and_parenthesized_select(self):
        for sql in ("SELECT 'x;' AS a", "(SELECT 1 AS a)", "((SELECT 1 AS a)) UNION (SELECT 2)",
                    "SELECT [exec] = 1, [set] = 2", "SELECT 'EXEC(x)' AS s",
                    "SELECT 1 AS a OPTION (RECOMPILE)"):
            with self.subTest(sql=sql):
                MSSQL._validate_export_query(sql, "mssql")
                cursor = FakeCursor([{"description": [("a",)]}])
                with tempfile.TemporaryDirectory() as tmpdir, \
                     mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL.export_data(
                        f"- {quote_dot_arg(Path(tmpdir) / 'out.csv')} --query {quote_dot_arg(sql)}",
                        {"conn": FakeConn(cursor)})
                self.assertEqual(cursor.executed, [(sql, ())], stderr.getvalue())

    @unittest.skipUnless(importlib.util.find_spec("sqlglot"), "optional SQLGlot dependency")
    def test_export_accepts_complete_read_only_queries_and_quoted_keywords(self):
        for dialect, queries in (
            ("mssql", ("SELECT [DELETE] FROM t", "SELECT 'DELETE FROM t' AS text",
                       "WITH x AS (SELECT 1 AS id) SELECT id FROM x",
                       "SELECT 1 AS id UNION ALL SELECT 2", "SELECT 1 /* DELETE FROM t */")),
            ("mysql", ("SELECT `DELETE` FROM t", "SELECT '/*! DELETE */' AS text")),
        ):
            for sql in queries:
                with self.subTest(sql=sql):
                    cursor = FakeCursor([{"description": [("id",)]}])
                    with mock.patch("sys.stdout", new=io.StringIO()), \
                         mock.patch("sys.stderr", new=io.StringIO()):
                        MSSQL.export_data(
                            f"- - --format csv --query {quote_dot_arg(sql)}",
                            {"conn": FakeConn(cursor), "dialect": dialect},
                        )
                    self.assertEqual(cursor.executed, [(sql, ())])

    @unittest.skipUnless(importlib.util.find_spec("sqlglot"), "optional SQLGlot dependency")
    def test_export_rejects_mysql_executable_comments(self):
        for comment in ("/*! DELETE FROM t */", "/*M! DELETE FROM t */"):
            with self.subTest(comment=comment), self.assertRaisesRegex(ValueError, "executable comments"):
                MSSQL._validate_export_query("SELECT 1 " + comment, "mysql")

    def test_export_missing_query_parser_fails_before_database_execution(self):
        conn = FakeConn()
        with mock.patch.dict(sys.modules, {"sqlglot": None}), \
             mock.patch("sys.stdout", new=io.StringIO()), \
             mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.export_data('- - --format csv --query "SELECT 1"', {"conn": conn})
        self.assertEqual(conn._cursor.executed, [])
        self.assertIn("requirements-query.txt", stderr.getvalue())

    def test_binary_export_import_round_trip_binds_bytes_only_to_binary_columns(self):
        values = [(b"\x00\xff\x01", "0x00ff01"), (b"", "0x"), (None, "plain")]
        class ExportCursor(FakeCursor):
            def __init__(self):
                super().__init__([{"description": [("Payload",), ("label",)]}])
                self.chunks = [values]
            def fetchmany(self, size):
                return self.chunks.pop(0) if self.chunks else []
        for dialect, binary_type in (("mssql", "varbinary"), ("mysql", "blob")):
            for fmt in ("csv", "json", "jsonl"):
                with self.subTest(dialect=dialect, fmt=fmt), tempfile.TemporaryDirectory() as tmpdir:
                    path = Path(tmpdir) / ("rows." + fmt)
                    metadata = FakeCursor([{"rows": [
                        ("Payload", binary_type, "YES"), ("label", "varchar", "YES")]}])
                    import_conn = FakeConn(metadata)
                    if dialect == "mysql":
                        import_conn.get_autocommit = lambda: False
                        import_conn.server_status = 0
                    with mock.patch("sys.stderr", new=io.StringIO()):
                        MSSQL.export_data(f"t {quote_dot_arg(path)}", {
                            "conn": FakeConn(ExportCursor()), "dialect": dialect})
                        MSSQL.import_data(f"{quote_dot_arg(path)} t", {
                            "conn": import_conn, "dialect": dialect})
                    inserted = [params for sql, params in metadata.executed if sql.startswith("INSERT")]
                    self.assertEqual(inserted, [values])

    def _import_rows(self, text, db_cols, suffix="csv", options="", ctx_extra=None):
        """Import text into t with the given (name, type) columns; return INSERT params."""
        metadata = FakeCursor([{"rows": [(name, typ, "YES") for name, typ in db_cols]}])
        ctx = {"conn": FakeConn(metadata), **(ctx_extra or {})}
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / ("rows." + suffix)
            path.write_text(text, encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(path)} t {options}", ctx)
        inserted = [params for sql, params in metadata.executed if sql.startswith("INSERT")]
        return metadata, inserted, stderr.getvalue()

    def test_adapt_placeholders_uses_named_params_for_pymssql(self):
        # pymssql substitutes every "%s" in the statement, even inside [p%s],
        # and never collapses "%%"; it leaves "%s" alone with named params.
        ctx = {"driver_name": "pymssql", "paramstyle": "format"}
        sql = f"SELECT * FROM [p%s] WHERE a = {MSSQL.PARAM_PLACEHOLDER} AND b = {MSSQL.PARAM_PLACEHOLDER}"
        self.assertEqual(MSSQL._adapt_placeholders(sql, ctx),
                         "SELECT * FROM [p%s] WHERE a = %(p0)s AND b = %(p1)s")
        self.assertEqual(MSSQL._adapt_params(("x", None), ctx), {"p0": "x", "p1": None})
        self.assertEqual(MSSQL._adapt_params((), ctx), ())
        mysql = {"driver_name": "pymysql", "dialect": "mysql", "paramstyle": "format"}
        self.assertEqual(MSSQL._adapt_params(("x",), mysql), ("x",))
        # pymssql inlines params as N'...' literals, where "\\"+LF is a line
        # continuation; pyodbc binds real parameters and needs no escaping.
        self.assertEqual(MSSQL._adapt_params(("C:\\d\\\nx",), ctx), {"p0": "C:\\d\\\\\n\nx"})
        odbc = {"driver_name": "pyodbc", "paramstyle": "qmark"}
        self.assertEqual(MSSQL._adapt_params(("C:\\d\\\nx",), odbc), ("C:\\d\\\nx",))

    def test_pymssql_import_into_percent_s_names_uses_named_params(self):
        metadata, inserted, stderr = self._import_rows(
            "c%d\n1\n", [("c%d", "int")], options="",
            ctx_extra={"driver_name": "pymssql", "paramstyle": "format"})
        meta_sql, meta_params = metadata.executed[0]
        self.assertIn("c.TABLE_NAME = %(p0)s AND c.TABLE_SCHEMA = %(p1)s", meta_sql)
        self.assertEqual(meta_params, {"p0": "t", "p1": "dbo"})
        insert_sql = next(sql for sql, _ in metadata.executed if sql.startswith("INSERT"))
        self.assertEqual(insert_sql, "INSERT INTO [dbo].[t] ([c%d]) VALUES (%(p0)s)")
        self.assertEqual(inserted, [[{"p0": "1"}]])
        self.assertIn("Done. 1 rows", stderr)

    def test_pymssql_import_sends_binary_as_bytearray(self):
        # pymssql quotes bytes as a varchar literal, which SQL Server refuses
        # to convert implicitly to varbinary; bytearray is sent as 0x...
        _, inserted, _ = self._import_rows(
            "payload\n0x0102\n0x\n", [("payload", "varbinary")],
            ctx_extra={"driver_name": "pymssql", "paramstyle": "format"})
        values = [row["p0"] for row in inserted[0]]
        self.assertEqual(values, [b"\x01\x02", b""])
        self.assertTrue(all(type(v) is bytearray for v in values))

    def test_pymssql_import_rejects_nul_text_per_on_error_policy(self):
        pymssql_ctx = {"driver_name": "pymssql", "paramstyle": "format"}
        _, inserted, stderr = self._import_rows(
            '{"s": "a\\u0000b"}\n{"s": "ok"}\n', [("s", "nvarchar")], suffix="jsonl",
            ctx_extra=pymssql_ctx)
        self.assertEqual(inserted, [])
        self.assertIn("NUL", stderr)
        _, inserted, stderr = self._import_rows(
            '{"s": "a\\u0000b"}\n{"s": "ok"}\n', [("s", "nvarchar")], suffix="jsonl",
            options="--on-error skip", ctx_extra=pymssql_ctx)
        self.assertEqual(inserted, [[{"p0": "ok"}]])

    def test_import_json_warns_once_about_keys_the_first_record_lacks(self):
        text = '{"id": 1}\n{"id": 2, "s": "dropped"}\n{"id": 3, "s": "also"}\n'
        _, inserted, stderr = self._import_rows(text, [("id", "int"), ("s", "nvarchar")], suffix="jsonl")
        self.assertEqual(inserted, [[(1,), (2,), (3,)]])
        self.assertEqual(stderr.count("that the first record lacks"), 1)
        self.assertIn("Row 2 has key(s) ['s']", stderr)
        _, _, stderr = self._import_rows(text, [("id", "int"), ("s", "nvarchar")], suffix="jsonl",
                                         options="--columns id")
        self.assertNotIn("first record lacks", stderr)

    def _import_with_metadata(self, text, metadata_rows, options="", suffix="csv"):
        metadata = FakeCursor([{"rows": metadata_rows}])
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / ("rows." + suffix)
            path.write_text(text, encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(path)} t {options}", {"conn": FakeConn(metadata)})
        return metadata.executed, stderr.getvalue()

    def test_import_skips_generated_columns_from_a_full_export(self):
        # (name, type, nullable, is_generated, is_identity): rowversion and
        # computed columns can't be inserted, but a full export includes them.
        meta = [("id", "int", "NO", 0, 0), ("rv", "timestamp", "NO", 1, 0),
                ("comp", "int", "YES", 1, 0), ("s", "nvarchar", "YES", 0, 0)]
        for text, options in (("id,rv,comp,s\n1,0x00,2,a\n", ""), ("1,0x00,2,a\n", "--no-header")):
            with self.subTest(options=options):
                executed, stderr = self._import_with_metadata(text, meta, options)
                inserts = [(sql, params) for sql, params in executed if sql.startswith("INSERT")]
                self.assertEqual(inserts, [("INSERT INTO [dbo].[t] ([id], [s]) VALUES (%s, %s)", [("1", "a")])])
                self.assertIn("Skipping generated column(s) ['rv', 'comp']", stderr)
        executed, stderr = self._import_with_metadata("id,rv\n1,0x00\n", meta, "--columns id,rv")
        self.assertIn("[rv]", next(sql for sql, _ in executed if sql.startswith("INSERT")))
        self.assertNotIn("Skipping", stderr)

    def test_import_identity_column_requires_keep_identity(self):
        meta = [("id", "int", "NO", 0, 1), ("s", "nvarchar", "YES", 0, 0)]
        executed, stderr = self._import_with_metadata("id,s\n5,a\n", meta)
        self.assertFalse(any(sql.startswith(("INSERT", "SET", "TRUNCATE")) for sql, _ in executed))
        self.assertIn("is an IDENTITY column", stderr)
        self.assertIn("--keep-identity", stderr)

        executed, stderr = self._import_with_metadata("id,s\n5,a\n", meta, "--keep-identity --truncate")
        statements = [sql for sql, _ in executed if not sql.startswith("SELECT")]
        self.assertEqual(statements, ["SET IDENTITY_INSERT [dbo].[t] ON", "TRUNCATE TABLE [dbo].[t]",
                                      "INSERT INTO [dbo].[t] ([id], [s]) VALUES (%s, %s)",
                                      "SET IDENTITY_INSERT [dbo].[t] OFF"])

        executed, _ = self._import_with_metadata("id,s\n5,a\n", meta, "--columns s")
        self.assertEqual([p for sql, p in executed if sql.startswith("INSERT")], [[("a",)]])
        self.assertFalse(any(sql.startswith("SET IDENTITY_INSERT") for sql, _ in executed))

    def test_import_identity_insert_is_turned_off_after_a_failed_batch(self):
        class FailingInsertCursor(FakeCursor):
            def executemany(self, sql, params_seq):
                super().executemany(sql, params_seq)
                raise MSSQL.pymssql.Error("boom")

        metadata = FailingInsertCursor([{"rows": [("id", "int", "NO", 0, 1)]}])
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "rows.csv"
            path.write_text("id\n1\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()):
                MSSQL.import_data(f"{quote_dot_arg(path)} t --keep-identity", {"conn": FakeConn(metadata)})
        self.assertEqual(metadata.executed[-1][0], "SET IDENTITY_INSERT [dbo].[t] OFF")

    def test_identity_insert_cleanup_failure_blocks_sql_until_reconnect(self):
        for explicit in (False, True):
            for batch_fails in (False, True):
                with self.subTest(explicit=explicit, batch_fails=batch_fails):
                    ctx = self._transaction_ctx()
                    conn = ctx["conn"]
                    if explicit:
                        self.assertTrue(MSSQL.execute_sql("BEGIN TRAN", ctx))
                    factory = conn.cursor
                    def failing_cursor():
                        cursor = factory()
                        execute = cursor.execute
                        def execute_with_failure(sql, params=()):
                            if sql.endswith(" OFF") and sql.startswith("SET IDENTITY_INSERT"):
                                raise FakePymssqlError("identity cleanup timed out")
                            result = execute(sql, params)
                            if "INFORMATION_SCHEMA.COLUMNS" in sql:
                                cursor.rows = [("id", "int", "NO", 0, 1)]
                            return result
                        cursor.execute = execute_with_failure
                        return cursor
                    conn.cursor = failing_cursor
                    stderr = self._transaction_import(
                        ctx, "id\nbad\n" if batch_fails else "id\n1\n", "--keep-identity")
                    self.assertFalse(ctx.get("connection_usable", True))
                    self.assertIn("Error disabling IDENTITY_INSERT", stderr)
                    self.assertIn("identity cleanup timed out", stderr)
                    self.assertIn(".reconnect", stderr)
                    self.assertNotIn("Done.", stderr)
                    if batch_fails:
                        self.assertIn("bad row", stderr)
                    before = list(conn.executed)
                    with mock.patch("sys.stderr", new=io.StringIO()):
                        self.assertFalse(MSSQL.execute_sql("INSERT INTO t VALUES (2)", ctx))
                        MSSQL.import_data("unused.csv t", ctx)
                    self.assertEqual(conn.executed, before)
                    replacement = PymssqlTransactionConn()
                    with mock.patch.object(MSSQL, "_connect", return_value=(replacement, "test", FAKE_DRIVER)), \
                         mock.patch("sys.stderr", new=io.StringIO()):
                        MSSQL.run_dot_command(".reconnect", ctx)
                        self.assertTrue(MSSQL.execute_sql("INSERT INTO t VALUES (9)", ctx))
                    self.assertEqual(replacement.durable, [9])

    def test_identity_setup_failure_always_runs_cleanup(self):
        for explicit in (False, True):
            for failure in ("interrupt", "database"):
                for cleanup_failure in (None, "database", "interrupt"):
                    with self.subTest(explicit=explicit, failure=failure, cleanup=cleanup_failure):
                        ctx = self._transaction_ctx()
                        conn = ctx["conn"]
                        with mock.patch("sys.stderr", new=io.StringIO()):
                            if explicit:
                                MSSQL.execute_sql("BEGIN TRAN", ctx)
                                MSSQL.execute_sql("INSERT INTO t VALUES (9)", ctx)
                        factory = conn.cursor
                        identity_on = False
                        off_attempted = False
                        cursors = []

                        def identity_cursor():
                            cur = factory()
                            cur.close = mock.Mock()
                            cursors.append(cur)
                            execute = cur.execute

                            def execute_with_failure(sql, params=()):
                                nonlocal identity_on, off_attempted
                                if sql.startswith("SET IDENTITY_INSERT"):
                                    if sql.endswith(" ON"):
                                        identity_on = True
                                        if failure == "interrupt":
                                            raise KeyboardInterrupt
                                        raise FakePymssqlError("setup failed after applying option")
                                    off_attempted = True
                                    if cleanup_failure == "database":
                                        raise FakePymssqlError("cleanup failed")
                                    if cleanup_failure == "interrupt":
                                        raise KeyboardInterrupt
                                    identity_on = False
                                result = execute(sql, params)
                                if "INFORMATION_SCHEMA.COLUMNS" in sql:
                                    cur.rows = [("id", "int", "NO", 0, 1)]
                                return result

                            cur.execute = execute_with_failure
                            return cur

                        conn.cursor = identity_cursor
                        with tempfile.TemporaryDirectory() as tmpdir:
                            path = Path(tmpdir) / "rows.csv"
                            path.write_text("id\n1\n", encoding="utf-8")
                            read_csv = MSSQL.read_csv_data
                            sources = []

                            def track_csv(*args):
                                source, columns = read_csv(*args)
                                sources.append(source)
                                return source, columns

                            with mock.patch.object(MSSQL, "read_csv_data", side_effect=track_csv), \
                                 mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                                MSSQL._run_repl_action(
                                    lambda: MSSQL.import_data(
                                        f"{quote_dot_arg(path)} t --keep-identity --truncate", ctx), ctx)
                                before = list(conn.executed)
                                ok = MSSQL.execute_sql("INSERT INTO t VALUES (2)", ctx)
                            self.assertTrue(sources[0]._file.closed)
                        self.assertTrue(off_attempted)
                        self.assertEqual(identity_on, cleanup_failure is not None)
                        self.assertTrue(all(cur.close.called for cur in cursors))
                        self.assertFalse(any(sql.startswith("TRUNCATE") for sql, _ in conn.executed))
                        if cleanup_failure:
                            self.assertFalse(ok)
                            self.assertFalse(ctx["connection_usable"])
                            self.assertEqual(conn.executed, before)
                            self.assertIn(".reconnect", stderr.getvalue())
                        else:
                            self.assertTrue(ok)
                            self.assertEqual(conn.pending, [9, 2] if explicit else [])
                            self.assertEqual(conn.durable, [] if explicit else [2])

    def test_import_decodes_hex_for_clr_type_columns(self):
        _, inserted, _ = self._import_rows(
            "g,h\n0xe610,0x58\nPOINT(1 2),/1/\n", [("g", "geography"), ("h", "hierarchyid")])
        self.assertEqual(inserted, [[(b"\xe6\x10", b"\x58"), ("POINT(1 2)", "/1/")]])

    def test_import_csv_accepts_fields_beyond_csv_module_default_limit(self):
        # .export writes (max) values far over csv.reader's 128 KiB default.
        big = "x" * 300_000
        _, inserted, stderr = self._import_rows(f'id,s\n1,"{big}"\n2,{big}\n', [("id", "int"), ("s", "nvarchar")])
        self.assertEqual([len(r[1]) for r in inserted[0]], [300_000, 300_000], stderr)

    def test_mssql_import_sends_stacked_inserts_per_request(self):
        # One round trip per chunk of single-row INSERTs (not one multi-row
        # VALUES list, which would unify types across rows), within the
        # parameter limit, and the same batch transaction as before.
        class RawCursor(FakeCursor):
            def executemany(self, sql, params_seq):
                self.executed.append((sql, list(params_seq)))

        metadata = RawCursor([{"rows": [("a", "int", "YES"), ("b", "nvarchar", "YES"), ("c", "int", "YES")]}])
        conn = FakeConn(metadata)
        rows = "".join(f"{i},x{i},{i}\n" for i in range(1000))
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "rows.csv"
            path.write_text("a,b,c\n" + rows, encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()):
                MSSQL.import_data(f"{quote_dot_arg(path)} t --batch 700",
                                  {"conn": conn, "driver_name": "pymssql", "paramstyle": "format"})
        calls = [(sql, params) for sql, params in metadata.executed if sql.startswith("BEGIN TRY")]
        # 2000 parameters / 3 columns = 666 rows per request; batch 700 -> 666 + 34, then 300
        self.assertEqual([[sql.count("INSERT INTO") for _ in params] for sql, params in calls],
                         [[666], [34], [300]])
        sql, params = calls[0]
        self.assertTrue(sql.endswith("END TRY\nBEGIN CATCH\n    THROW;\nEND CATCH"))
        self.assertIn("INSERT INTO [dbo].[t] ([a], [b], [c]) VALUES (%(p0)s, %(p1)s, %(p2)s);\n"
                      "INSERT INTO [dbo].[t] ([a], [b], [c]) VALUES (%(p3)s, %(p4)s, %(p5)s);", sql)
        self.assertEqual(len(params[0]), 1998)
        self.assertEqual(params[0]["p1997"], "665")
        self.assertEqual(conn.commit_count, 2)

    def test_import_skip_isolates_bad_rows_by_halving_failed_groups(self):
        # A failed batch is retried in halves: clean groups go in one request,
        # only groups containing a bad row are split further.
        class BadRowCursor(FakeCursor):
            def __init__(self, states):
                super().__init__(states)
                self.requests = []

            def executemany(self, sql, params_seq):
                for params in params_seq:
                    rows = split_stacked_insert(sql, params)[1]
                    self.requests.append(len(rows))
                    if any("bad" in row for row in rows):
                        raise MSSQL.pymssql.Error("conversion failed")
                    self.executed.append(("INSERT", rows))

            def execute(self, sql, params=()):
                if sql.startswith("INSERT"):
                    self.requests.append(1)
                    if "bad" in params:
                        raise MSSQL.pymssql.Error("conversion failed")
                    self.executed.append(("INSERT", [params]))
                    return
                super().execute(sql, params)

        cursor = BadRowCursor([{"rows": [("id", "int", "YES")]}])
        values = [str(i) for i in range(64)]
        values[5] = values[40] = "bad"
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "rows.csv"
            path.write_text("id\n" + "\n".join(values) + "\n", encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(path)} t --on-error skip", {"conn": FakeConn(cursor)})
        inserted = [row[0] for sql, rows in cursor.executed if sql == "INSERT" for row in rows]
        self.assertEqual(inserted, [v for v in values if v != "bad"])  # order kept
        self.assertIn("Skipped row 6:", stderr.getvalue())
        self.assertIn("Skipped row 41:", stderr.getvalue())
        self.assertIn("2 row(s) skipped", stderr.getvalue())
        # 1 failed batch + a halving search per bad row, far fewer than 64 requests
        self.assertLess(len(cursor.requests), 30)

    def test_mssql_import_request_size_cap_splits_large_values(self):
        class RawCursor(FakeCursor):
            def executemany(self, sql, params_seq):
                self.executed.append((sql, list(params_seq)))

        metadata = RawCursor([{"rows": [("s", "nvarchar", "YES")]}])
        big = "y" * 1000
        with tempfile.TemporaryDirectory() as tmpdir, \
             mock.patch.object(MSSQL, "IMPORT_CHARS_PER_REQUEST", 2500):
            path = Path(tmpdir) / "rows.csv"
            path.write_text("s\n" + f"{big}\n" * 7, encoding="utf-8")
            with mock.patch("sys.stderr", new=io.StringIO()):
                MSSQL.import_data(f"{quote_dot_arg(path)} t", {"conn": FakeConn(metadata)})
        calls = [(sql, params) for sql, params in metadata.executed if sql.startswith("BEGIN TRY")]
        # 3 rows reach 3000 chars > 2500, so chunks of 3, 3, 1; same-sized chunks share a statement
        self.assertEqual([(sql.count("INSERT INTO"), len(params)) for sql, params in calls], [(3, 2), (1, 1)])

    def test_import_empty_json_and_jsonl_import_no_rows(self):
        for suffix, text in (("json", "[\n\n]\n"), ("jsonl", "")):
            with self.subTest(suffix=suffix):
                _, inserted, stderr = self._import_rows(text, [("id", "int")], suffix=suffix)
                self.assertEqual(inserted, [])
                self.assertIn("Done. 0 rows", stderr)
                self.assertNotIn("Error", stderr)

    def test_import_jsonl_null_first_record_preserves_truncate_target(self):
        for prefix, options in (("", ""), ('{"id":0}\n', "--skip 1")):
            with self.subTest(options=options), tempfile.TemporaryDirectory() as tmpdir:
                path = Path(tmpdir) / "rows.jsonl"
                path.write_text(prefix + 'null\n{"id":1}\n', encoding="utf-8")
                ctx = self._transaction_ctx()
                conn = ctx["conn"]
                conn.durable = [99]
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL.import_data(f"{quote_dot_arg(path)} t --truncate {options}", ctx)
                self.assertEqual(conn.durable, [99])
                self.assertFalse(any(sql.startswith(("TRUNCATE", "INSERT"))
                                     for sql, _ in conn.executed))
                self.assertIn("JSONL elements must be JSON objects", stderr.getvalue())
                self.assertNotIn("Done.", stderr.getvalue())

    def test_import_json_numbers_preserve_decimal_precision(self):
        records = [
            '{"amount":9007199254740993.1,"id":1,"flag":true,"note":null}',
            '{"amount":0.1234567890123456789012345678,"id":2,"flag":false,"note":null}',
            '{"amount":1.234567890123456789e-20,"id":3,"flag":true,"note":null}',
        ]
        expected = [
            (decimal.Decimal("9007199254740993.1"), 1, True, None),
            (decimal.Decimal("0.1234567890123456789012345678"), 2, False, None),
            (decimal.Decimal("1.234567890123456789e-20"), 3, True, None),
        ]
        columns = [("amount", "decimal"), ("id", "int"), ("flag", "bit"), ("note", "varchar")]
        for fmt in ("json", "jsonl"):
            with self.subTest(fmt=fmt):
                text = "[" + ",".join(records) + "]" if fmt == "json" else "\n".join(records)
                _, inserted, stderr = self._import_rows(text, columns, suffix=fmt)
                self.assertEqual(inserted, [expected])
                self.assertTrue(all(isinstance(row[0], decimal.Decimal) for row in inserted[0]))
                self.assertIn("Done. 3 rows", stderr)

    def test_import_nested_json_values_obey_error_policy(self):
        for fmt in ("json", "jsonl"):
            for driver in ("pymssql", "pyodbc", "pymysql"):
                for policy in ("abort", "skip"):
                    for explicit in (False, True):
                        for value in ({}, {"nested": 1}, [], [1], [1, 2]):
                            with self.subTest(fmt=fmt, driver=driver, policy=policy,
                                              explicit=explicit, value=value):
                                conn = (OdbcTransactionConn() if driver == "pyodbc" else
                                        MysqlTransactionConn() if driver == "pymysql" else
                                        PymssqlTransactionConn())
                                ctx = self._transaction_ctx(conn=conn, mysql=driver == "pymysql")
                                ctx["driver_name"] = driver
                                ctx["paramstyle"] = "qmark" if driver == "pyodbc" else "format"
                                conn.durable = [99]
                                if explicit:
                                    self.assertTrue(MSSQL.execute_sql("BEGIN" if driver == "pymysql" else "BEGIN TRAN", ctx))
                                records = [{"id": 1}, {"id": value}, {"id": 2}]
                                text = json.dumps(records) if fmt == "json" else "\n".join(map(json.dumps, records))
                                stderr = self._transaction_import(ctx, text, f"--format {fmt} --on-error {policy}")
                                self.assertIn("Row 2" if policy == "abort" else "row 2", stderr)
                                self.assertIn("Column id: expected a scalar JSON value", stderr)
                                expected = [99, 1, 2] if policy == "skip" else [99]
                                self.assertEqual(conn.durable, [99] if explicit else expected)
                                self.assertEqual(conn.pending, expected if explicit else [])
                                self.assertEqual(conn.depth, int(explicit))
                                self.assertTrue(ctx.get("connection_usable", True))
                                if policy == "skip":
                                    self.assertIn("Done. 2 rows", stderr)
                                    self.assertIn("1 row(s) skipped", stderr)
                                else:
                                    self.assertNotIn("Done.", stderr)
                                    self.assertFalse(any(sql.startswith("INSERT") for sql, _ in conn.executed))

    def test_import_json_text_cells_can_contain_serialized_objects_and_arrays(self):
        values = ['{"nested": 1}', "[1, 2]", "", None]
        for fmt in ("json", "jsonl"):
            with self.subTest(fmt=fmt):
                records = [{"value": value} for value in values]
                text = json.dumps(records) if fmt == "json" else "\n".join(map(json.dumps, records))
                _, inserted, stderr = self._import_rows(text, [("value", "varchar")], suffix=fmt)
                self.assertEqual(inserted, [[(value,) for value in values]])
                self.assertIn("Done. 4 rows", stderr)
                self.assertNotIn("Error", stderr)

    def test_export_csv_distinguishes_empty_string_from_null(self):
        class ExportCursor(FakeCursor):
            def __init__(self, description, rows):
                super().__init__([{"description": description}])
                self.chunks = [rows]

            def fetchmany(self, size):
                return self.chunks.pop(0) if self.chunks else []

        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "out.csv"
            cursor = ExportCursor([("s",), ("n",), ("q",)], [("", None, "a,b"), (None, 7, 'q"')])
            with mock.patch("sys.stderr", new=io.StringIO()):
                MSSQL.export_data(f"t {quote_dot_arg(path)}", {"conn": FakeConn(cursor)})
            self.assertEqual(path.read_bytes(), b's,n,q\r\n"",,"a,b"\r\n,7,"q"""\r\n')

            # A one-column NULL row is a blank line; "" stays an empty string.
            cursor = ExportCursor([("s",)], [(None,), ("",)])
            with mock.patch("sys.stderr", new=io.StringIO()):
                MSSQL.export_data(f"t {quote_dot_arg(path)}", {"conn": FakeConn(cursor)})
            self.assertEqual(path.read_bytes(), b's\r\n\r\n""\r\n')

    def test_import_csv_quoted_empty_is_empty_string_only_for_text_columns(self):
        _, inserted, _ = self._import_rows(
            's,n,d\n"","",""\n,,\n"x",1,2020-01-01\n',
            [("s", "nvarchar"), ("n", "int"), ("d", "date")])
        self.assertEqual(inserted, [[("", None, None), (None, None, None), ("x", "1", "2020-01-01")]])

    def test_import_csv_blank_line_is_null_for_single_column(self):
        _, inserted, _ = self._import_rows('s\n""\n\nx\n', [("s", "varchar")])
        self.assertEqual(inserted, [[("",), (None,), ("x",)]])

    def test_iter_csv_records_matches_csv_reader_and_reports_quoting(self):
        self.assertEqual(
            list(MSSQL._iter_csv_records(io.StringIO('a,"",\n"x\r\ny",""""\n', newline=""), ",")),
            [["a", "", None], ["x\r\ny", '"']],
        )
        rng = __import__("random").Random(1)
        pieces = ["a", ",", ";", '"', '""', "\n", "\r\n", "\r", " ", "é", "\x00"]
        for _ in range(3000):
            text = "".join(rng.choice(pieces) for _ in range(rng.randint(0, 20)))
            delimiter = rng.choice([",", ";"])
            expected = list(csv.reader(io.StringIO(text, newline=""), delimiter=delimiter))
            got = list(MSSQL._iter_csv_records(io.StringIO(text, newline=""), delimiter))
            self.assertEqual([[v or "" for v in row] for row in got], expected, repr(text))

    def test_iter_csv_records_rejects_large_multiline_field_before_reading_to_eof(self):
        consumed = []

        def lines():
            for i in range(1000):
                consumed.append(i)
                yield '"ab\n' if i == 0 else 'ab\n'

        with mock.patch.object(MSSQL, "MAX_CSV_IMPORT_FIELD_CHARS", 8):
            with self.assertRaisesRegex(csv.Error, "field larger than field limit"):
                list(MSSQL._iter_csv_records(lines(), ","))
        self.assertEqual(consumed, [0, 1, 2])

    def test_iter_csv_records_counts_decoded_chars_and_resets_each_field(self):
        text = '"a\nb","x""y",abc\n"ab"x,12,""\nfoo,,"bar"\n'
        with mock.patch.object(MSSQL, "MAX_CSV_IMPORT_FIELD_CHARS", 3):
            rows = list(MSSQL._iter_csv_records(io.StringIO(text, newline=""), ","))
            self.assertEqual(rows, [["a\nb", 'x"y', "abc"], ["abx", "12", ""],
                                    ["foo", None, "bar"]])
            for field in ('"a""""b"', '"abc"d', 'abcd,"x"'):
                with self.subTest(field=field), self.assertRaises(csv.Error):
                    list(MSSQL._iter_csv_records(io.StringIO(field), ","))

    def test_csv_chunk_boundaries_preserve_quotes_crlf_and_nulls(self):
        text = 'a,"",\r\n"x\r\ny",""""\r\nfoo,,"bar"\r\n'
        expected = [["a", "", None], ["x\r\ny", '"'], ["foo", None, "bar"]]
        for size in range(1, len(text) + 1):
            with self.subTest(size=size):
                chunks = [text[i:i + size] for i in range(0, len(text), size)]
                self.assertEqual(list(MSSQL._iter_csv_records(chunks, ",")), expected)

    def test_csv_field_limit_stops_reading_before_full_physical_line(self):
        class BoundedRead(io.StringIO):
            def __init__(self):
                super().__init__("id\n" + "x" * 1000000 + "\n")
                self.sizes = []
                self.closed_position = None
            def read(self, size=-1):
                self.sizes.append(size)
                self.assert_size(size)
                return super().read(size)
            def assert_size(self, size):
                if not 0 < size <= 5:
                    raise AssertionError(f"unbounded read: {size}")
            def close(self):
                if not self.closed:
                    self.closed_position = self.tell()
                super().close()
        source = BoundedRead()
        with mock.patch("builtins.open", return_value=source), \
             mock.patch.object(MSSQL, "IMPORT_READ_CHARS", 5), \
             mock.patch.object(MSSQL, "MAX_CSV_IMPORT_FIELD_CHARS", 16):
            rows, _ = MSSQL.read_csv_data("rows.csv", False, ",", 0, ["id"])
            with self.assertRaisesRegex(csv.Error, "field larger"):
                next(rows)
        self.assertTrue(source.sizes)
        self.assertTrue(source.closed)
        self.assertLess(source.closed_position, 64)

    def test_csv_record_size_and_column_limits(self):
        with mock.patch.object(MSSQL, "MAX_IMPORT_RECORD_CHARS", 6):
            self.assertEqual(list(MSSQL._iter_csv_records(["abc,def\n", "a,b\n"], ",")),
                             [["abc", "def"], ["a", "b"]])
            with self.assertRaisesRegex(csv.Error, "record exceeds"):
                list(MSSQL._iter_csv_records(["abc,defg\n"], ","))
        with mock.patch.object(MSSQL, "MAX_CSV_IMPORT_COLUMNS", 2):
            self.assertEqual(list(MSSQL._iter_csv_records(["a,b\n"], ",")), [["a", "b"]])
            with self.assertRaisesRegex(csv.Error, "column limit"):
                list(MSSQL._iter_csv_records(["a,b,\n"], ","))

    def test_jsonl_limits_apply_before_parsing_stripping_and_skipping(self):
        for position in ("first", "later", "skipped"):
            with self.subTest(position=position):
                content = ("{\"id\":1}\n" if position == "later" else "") + " " * 1000 + "\n"
                source = io.StringIO(content)
                read = source.readline
                sizes = []
                def bounded_readline(size=-1):
                    sizes.append(size)
                    self.assertEqual(size, 17)
                    return read(size)
                source.readline = bounded_readline
                with mock.patch("builtins.open", return_value=source), \
                     mock.patch.object(MSSQL, "MAX_IMPORT_RECORD_CHARS", 16):
                    with self.assertRaisesRegex(ValueError, "JSONL record exceeds"):
                        rows, _ = MSSQL.read_json_data("rows.jsonl", int(position == "skipped"))
                        self.assertEqual(next(rows), {"id": 1})
                        next(rows)
                self.assertTrue(source.closed)
                self.assertTrue(sizes)
        source = io.StringIO('{"id":1}' + " " * 7 + "\n")
        with mock.patch("builtins.open", return_value=source), \
             mock.patch.object(MSSQL, "MAX_IMPORT_RECORD_CHARS", 16):
            rows, _ = MSSQL.read_json_data("rows.jsonl", 0)
            self.assertEqual(list(rows), [{"id": 1}])
        self.assertTrue(source.closed)

    def test_import_surrogate_strings_obey_error_policy(self):
        for fmt in ("json", "jsonl"):
            for policy in ("abort", "skip"):
                for escaped in ("\\ud800", "\\udfff"):
                    with self.subTest(fmt=fmt, policy=policy, escaped=escaped):
                        records = ['{"id":1}', '{"id":"' + escaped + '"}', '{"id":2}']
                        text = "[" + ",".join(records) + "]" if fmt == "json" else "\n".join(records)
                        _, inserted, stderr = self._import_rows(text, [("id", "int")], suffix=fmt,
                                                               options=f"--on-error {policy}")
                        self.assertIn("Column id: unpaired Unicode surrogate", stderr)
                        self.assertEqual(inserted, [[(1,), (2,)]] if policy == "skip" else [])
        for fmt in ("json", "jsonl"):
            records = ['{"s":"\\ud83d\\ude00"}', '{"s":"\\\\ud800"}']
            text = "[" + ",".join(records) + "]" if fmt == "json" else "\n".join(records)
            _, inserted, stderr = self._import_rows(text, [("s", "nvarchar")], suffix=fmt)
            self.assertEqual(inserted, [[("😀",), ("\\ud800",)]])
            self.assertNotIn("Error", stderr)

    def test_import_invalid_binary_hex_obeys_abort_and_skip(self):
        for policy in ("abort", "skip"):
            with self.subTest(policy=policy), tempfile.TemporaryDirectory() as tmpdir:
                path = Path(tmpdir) / "rows.csv"
                path.write_text("payload\n0x0\n0xzz\n0x01\n", encoding="utf-8")
                cursor = FakeCursor([{"rows": [("payload", "varbinary", "YES")]}])
                conn = FakeConn(cursor)
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL.import_data(f"{quote_dot_arg(path)} t --on-error {policy}", {"conn": conn})
                inserted = [params for sql, params in cursor.executed if sql.startswith("INSERT")]
                self.assertEqual(inserted, [] if policy == "abort" else [[(b"\x01",)]])
                self.assertIn("Invalid binary hex", stderr.getvalue())
                self.assertEqual(conn.rollback_count, int(policy == "abort"))

    def test_sql_server_insert_literals_preserve_unicode_and_timezone(self):
        for text in ("雪😀", "O'Brien", ""):
            with self.subTest(text=text):
                self.assertEqual(MSSQL.sql_literal(text), "N'" + text.replace("'", "''") + "'")
        for offset in (datetime.timedelta(hours=5, minutes=30), datetime.timedelta(hours=-7)):
            with self.subTest(offset=offset):
                value = datetime.datetime(2026, 10, 10, 12, 13, 14, 123456,
                                          tzinfo=datetime.timezone(offset))
                literal = MSSQL.sql_literal(value)
                restored = datetime.datetime.fromisoformat(literal.strip("'"))
                self.assertEqual(restored.utcoffset(), offset)
                self.assertEqual(restored.replace(microsecond=0), value.replace(microsecond=0))
                self.assertEqual(restored.microsecond, 123000)
        self.assertIn("N'雪😀'", MSSQL.format_insert([("雪😀",)], ["text"], "[t]"))

    def test_output_reopening_same_file_flushes_before_truncation(self):
        for append in (False, True):
            for alias in (False, True):
                with self.subTest(append=append, alias=alias), tempfile.TemporaryDirectory() as tmpdir:
                    path = Path(tmpdir) / "out.txt"
                    destination = Path(tmpdir) / "alias.txt" if alias else path
                    old = open(path, "w", encoding="utf-8")
                    old.write("long buffered previous output\n")
                    if alias:
                        os.link(path, destination)
                    ctx = {"conn": FakeConn(), "output": old}
                    with mock.patch("sys.stderr", new=io.StringIO()):
                        MSSQL.run_dot_command(f".output {quote_dot_arg(destination)}" +
                                              (" --append" if append else ""), ctx)
                    self.assertTrue(old.closed)
                    ctx["output"].write("new\n")
                    ctx["output"].close()
                    self.assertEqual(path.read_text(),
                                     ("long buffered previous output\n" if append else "") + "new\n")

    def test_output_same_file_flush_failure_preserves_handle_and_contents(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "out.txt"
            path.write_text("original", encoding="utf-8")
            old = mock.Mock(name=str(path))
            old.name = str(path)
            old.flush.side_effect = OSError("disk full")
            ctx = {"conn": FakeConn(), "output": old}
            with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.run_dot_command(f".output {quote_dot_arg(path)}", ctx)
            self.assertIs(ctx["output"], old)
            old.close.assert_not_called()
            self.assertEqual(path.read_text(), "original")
            self.assertIn("disk full", stderr.getvalue())

    def test_repl_preserves_required_merge_semicolon(self):
        sql = "MERGE t USING s ON t.id=s.id WHEN MATCHED THEN UPDATE SET t.x=s.x;"
        ctx = {"conn": FakeConn(), "output": io.StringIO()}
        with mock.patch("builtins.input", side_effect=[sql, EOFError()]), \
             mock.patch.object(MSSQL, "setup_readline"), \
             mock.patch.object(MSSQL, "execute_sql", return_value=True) as execute, \
             mock.patch("sys.stdout", new=io.StringIO()):
            MSSQL.interactive_loop(ctx)
        execute.assert_called_once_with(sql, ctx)

    def test_multiline_identifiers_hide_go_terminators_and_transaction_keywords(self):
        for dialect, opening, closing in (("mssql", "[", "]"), ("mysql", "`", "`")):
            with self.subTest(dialect=dialect):
                sql = f"SELECT {opening}first\nGO\nCOMMIT;\nlast{closing} FROM t;"
                self.assertEqual(MSSQL.split_batches(sql + "\nGO\nSELECT 2;", dialect),
                                 [sql, "SELECT 2;"])
                self.assertNotIn("COMMIT", MSSQL._sql_parser_tokens(sql, dialect))
                ctx = {"dialect": dialect}
                for source in (sql, f"SELECT {opening}first\nCOMMIT;"):
                    with mock.patch("builtins.input", side_effect=source.splitlines() + [EOFError()]), \
                         mock.patch.object(MSSQL, "setup_readline"), \
                         mock.patch.object(MSSQL, "execute_sql", return_value=True) as execute, \
                         mock.patch("sys.stdout", new=io.StringIO()):
                        MSSQL.interactive_loop(ctx)
                    if source == sql:
                        execute.assert_called_once_with(sql, ctx)
                    else:
                        execute.assert_not_called()

    def test_import_csv_header_parser_error_closes_resources_without_truncating(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "rows.csv"
            path.write_text("oversized_header\n1\n", encoding="utf-8")
            cursor = FakeCursor([{"rows": [("id", "int", "NO")]}])
            opened = []
            real_open = open
            def track_open(*args, **kwargs):
                stream = real_open(*args, **kwargs)
                opened.append(stream)
                return stream
            with mock.patch.object(MSSQL, "MAX_CSV_IMPORT_FIELD_CHARS", 4), \
                 mock.patch("builtins.open", side_effect=track_open), \
                 mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                MSSQL.import_data(f"{quote_dot_arg(path)} t --truncate", {"conn": FakeConn(cursor)})
            self.assertIn("Error reading", stderr.getvalue())
            self.assertTrue(all(stream.closed for stream in opened))
            self.assertEqual(cursor.close_count, 1)
            self.assertFalse(any(sql.startswith("TRUNCATE") for sql, _ in cursor.executed))

    def test_import_empty_csv_header_preserves_rows_and_transaction(self):
        for contents in ("\n", "\n\n", "\r\n\r\n"):
            for explicit in (False, True):
                for truncate in (False, True):
                    with self.subTest(contents=contents, explicit=explicit, truncate=truncate):
                        ctx = self._transaction_ctx()
                        conn = ctx["conn"]
                        conn.durable = [9]
                        if explicit:
                            self.assertTrue(MSSQL.execute_sql("BEGIN TRAN", ctx))
                        opened = []
                        real_open = open
                        def track_open(*args, **kwargs):
                            stream = real_open(*args, **kwargs)
                            opened.append(stream)
                            return stream
                        with mock.patch("builtins.open", side_effect=track_open):
                            stderr = self._transaction_import(ctx, contents, "--truncate" if truncate else "")
                        self.assertIn("CSV header is empty", stderr)
                        self.assertTrue(all(stream.closed for stream in opened))
                        self.assertEqual(conn.durable, [9])
                        self.assertEqual(conn.pending, [9] if explicit else [])
                        self.assertEqual(conn.depth, int(explicit))
                        self.assertFalse(any(sql.startswith(("INSERT", "TRUNCATE")) for sql, _ in conn.executed))

    def test_streamed_utf8_errors_preserve_prior_batches_and_explicit_transaction(self):
        for fmt in ("csv", "jsonl"):
            for explicit in (False, True):
                with self.subTest(fmt=fmt, explicit=explicit), tempfile.TemporaryDirectory() as tmpdir:
                    path = Path(tmpdir) / ("rows." + fmt)
                    # Put invalid bytes past TextIOWrapper's initial read-ahead.
                    prefix = b"id\n" + b"1\n" * 10000 if fmt == "csv" else b'{"id":1}\n' * 10000
                    path.write_bytes(prefix + b"\xff\n")
                    ctx = self._transaction_ctx()
                    if explicit:
                        MSSQL.execute_sql("BEGIN TRAN", ctx)
                    opened = []
                    real_open = open
                    def track_open(*args, **kwargs):
                        stream = real_open(*args, **kwargs)
                        opened.append(stream)
                        return stream
                    with mock.patch("builtins.open", side_effect=track_open), \
                         mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                        MSSQL.import_data(f"{quote_dot_arg(path)} t --batch 100", ctx)
                    conn = ctx["conn"]
                    self.assertIn("Error reading", stderr.getvalue())
                    self.assertIn("utf-8", stderr.getvalue())
                    self.assertTrue(all(stream.closed for stream in opened))
                    self.assertGreater(len(conn.pending if explicit else conn.durable), 0)
                    self.assertEqual(conn.depth, int(explicit))
                    self.assertEqual(ctx["transaction_depth"], int(explicit))
                    if explicit:
                        self.assertEqual(conn.rollback_count, 0)
                        self.assertTrue(MSSQL.execute_sql("ROLLBACK", ctx))

    def test_repl_output_failure_recovers_for_sql_go_and_dot_commands(self):
        for lines in (["SELECT id FROM t;"], ["SELECT id FROM t", "GO 3"], [".tables"]):
            with self.subTest(lines=lines):
                ctx = self._transaction_ctx()
                conn = ctx["conn"]
                conn.durable = [1]
                MSSQL.execute_sql("BEGIN TRAN", ctx)
                ctx["output"].write = mock.Mock(side_effect=OSError("disk full"))
                with mock.patch("builtins.input", side_effect=lines + [".output -", "COMMIT;", EOFError()]), \
                     mock.patch.object(MSSQL, "setup_readline"), \
                     mock.patch("sys.stdout", new=io.StringIO()) as stdout, \
                     mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL.interactive_loop(ctx)
                    self.assertIs(ctx["output"], stdout)
                self.assertIn("Output error", stderr.getvalue())
                self.assertNotIn("Unknown command", stderr.getvalue())
                self.assertEqual(conn.rollback_count, 0)
                self.assertEqual(conn.durable, [1])
                self.assertEqual(conn.depth, 0)
                if lines[-1] == "GO 3":
                    self.assertEqual(sum(sql == "SELECT id FROM t" for sql, _ in conn.executed), 1)

    def test_main_final_output_flush_error_exits_nonzero(self):
        for interactive in (False, True):
            with self.subTest(interactive=interactive):
                output = io.StringIO()
                output.close = mock.Mock(side_effect=OSError("final flush failed"))
                conn = FakeConn()
                def redirect(ctx):
                    ctx["output"] = output
                argv = ["mssql.py", "-U", "app"] + ([] if interactive else ["-c", "SELECT 1", "-o", "out.json"])
                with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)), \
                     mock.patch.object(MSSQL, "interactive_loop", side_effect=redirect), \
                     mock.patch.object(MSSQL, "execute_sql", return_value=True), \
                     mock.patch("builtins.open", return_value=output), \
                     mock.patch("sys.argv", argv), \
                     mock.patch("sys.stdin.isatty", return_value=interactive), \
                     mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    with self.assertRaises(SystemExit) as error:
                        MSSQL.main()
                self.assertEqual(error.exception.code, 1)
                self.assertTrue(conn.closed)
                self.assertIn("Error closing output file", stderr.getvalue())

    def test_rowcounts_and_timers_do_not_corrupt_json_and_dml_toggle_is_respected(self):
        cursor = FakeCursor([{"description": [("id",)], "rows": [(1,)]}])
        ctx = {"conn": FakeConn(cursor), "output": io.StringIO(), "mode": "json",
               "rowcount": True, "timer": True}
        with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            self.assertTrue(MSSQL.execute_sql("SELECT id FROM t", ctx))
        self.assertEqual(json.loads(ctx["output"].getvalue()), [{"id": 1}])
        self.assertIn("(1 row)", stderr.getvalue())
        self.assertIn("Elapsed:", stderr.getvalue())
        for count in (False, True):
            with self.subTest(rowcount=count):
                ctx = {"conn": FakeConn(FakeCursor([{"rowcount": 2}])),
                       "output": io.StringIO(), "rowcount": count}
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    self.assertTrue(MSSQL.execute_sql("UPDATE t SET id=2", ctx))
                self.assertEqual(ctx["output"].getvalue(), "")
                self.assertEqual(stderr.getvalue(), "(2 rows affected)\n" if count else "")

    def test_json_duplicate_columns_are_rejected_even_for_empty_results(self):
        for rows in ([], [(1, 2)]):
            with self.subTest(rows=rows), self.assertRaisesRegex(MSSQL.ResultFormatError, "alias duplicate"):
                MSSQL.format_json(rows, ["id", "id"])

    def test_export_duplicate_json_columns_preserves_overwrite_and_append_targets(self):
        for fmt, append in (("json", False), ("jsonl", False), ("jsonl", True)):
            with self.subTest(fmt=fmt, append=append), tempfile.TemporaryDirectory() as tmpdir:
                path = Path(tmpdir) / ("rows." + fmt)
                path.write_text("original\n", encoding="utf-8")
                cursor = FakeCursor([{"description": [("id",), ("id",)]}])
                with mock.patch("sys.stderr", new=io.StringIO()) as stderr:
                    MSSQL.export_data(f"t {quote_dot_arg(path)}" + (" --append" if append else ""),
                                      {"conn": FakeConn(cursor)})
                self.assertIn("alias duplicate", stderr.getvalue())
                self.assertEqual(path.read_text(), "original\n")
                self.assertEqual(export_files(tmpdir), [path])
                self.assertEqual(cursor.close_count, 1)

    def test_duplicate_json_output_error_still_commits_completed_dml(self):
        ctx = self._transaction_ctx()
        ctx["mode"] = "json"
        cursor_factory = ctx["conn"].cursor
        def duplicate_columns_cursor():
            cursor = cursor_factory()
            execute = cursor.execute
            def execute_with_duplicates(sql, params=()):
                execute(sql, params)
                if "SELECT id FROM t" in sql:
                    cursor.description = [("id",), ("id",)]
                    cursor.rows = [(1, 2)]
            cursor.execute = execute_with_duplicates
            return cursor
        ctx["conn"].cursor = duplicate_columns_cursor
        with mock.patch("sys.stderr", new=io.StringIO()):
            with self.assertRaisesRegex(MSSQL.ResultFormatError, "alias duplicate"):
                MSSQL.execute_sql("INSERT INTO t VALUES (1); SELECT id FROM t", ctx)
        self.assertEqual(ctx["conn"].durable, [1])
        self.assertEqual(ctx["conn"].depth, 0)
        self.assertEqual(ctx["output"].getvalue(), "")

    def test_repl_duplicate_json_labels_allow_mode_change(self):
        cursor = FakeCursor([{"description": [("id",), ("id",)], "rows": [(1, 2)]}])
        ctx = {"conn": FakeConn(cursor), "mode": "json", "output": io.StringIO()}
        with mock.patch("builtins.input", side_effect=["SELECT 1 AS id, 2 AS id;", ".mode csv", EOFError()]), \
             mock.patch.object(MSSQL, "setup_readline"), \
             mock.patch("sys.stdout", new=io.StringIO()), \
             mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            MSSQL.interactive_loop(ctx)
        self.assertIn("Result format error", stderr.getvalue())
        self.assertEqual(ctx["mode"], "csv")
        self.assertEqual(ctx["conn"].rollback_count, 0)

    def test_main_duplicate_json_labels_exit_with_clean_error(self):
        conn = FakeConn(FakeCursor([{"description": [("id",), ("id",)], "rows": [(1, 2)]}]))
        with mock.patch.object(MSSQL, "build_connection", return_value=(conn, "test", FAKE_DRIVER)), \
             mock.patch("sys.argv", ["mssql.py", "-U", "app", "-c", "SELECT 1 AS id, 2 AS id", "--mode", "json"]), \
             mock.patch("sys.stderr", new=io.StringIO()) as stderr:
            with self.assertRaises(SystemExit) as error:
                MSSQL.main()
        self.assertEqual(error.exception.code, 1)
        self.assertTrue(conn.closed)
        self.assertIn("alias duplicate", stderr.getvalue())

class UsagePdfRegressionTests(unittest.TestCase):
    def test_pdf_failures_preserve_previous_output_and_remove_temporary_files(self):
        failures = {
            "startup": FileNotFoundError,
            "timeout": subprocess.TimeoutExpired,
            "exit": RuntimeError,
            "missing": RuntimeError,
            "empty": RuntimeError,
            "replace": OSError,
        }
        for failure, expected_error in failures.items():
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmpdir:
                target = Path(tmpdir) / "usage.pdf"
                target.write_bytes(b"previous good PDF")
                def run_chrome(command, **kwargs):
                    self.assertEqual(target.read_bytes(), b"previous good PDF")
                    output = Path(next(arg.split("=", 1)[1] for arg in command if arg.startswith("--print-to-pdf=")))
                    self.assertEqual(output.parent.parent, target.parent)
                    self.assertEqual(kwargs["timeout"], 120)
                    if failure == "startup":
                        raise FileNotFoundError("Chrome missing")
                    if failure != "missing":
                        output.write_bytes(b"" if failure == "empty" else b"new PDF")
                    if failure == "timeout":
                        raise subprocess.TimeoutExpired(command, 120)
                    return subprocess.CompletedProcess(command, int(failure == "exit"), stderr="Chrome diagnostic")
                replacement = (mock.patch.object(Path, "replace", side_effect=OSError("replace failed"))
                               if failure == "replace" else nullcontext())
                with mock.patch.object(USAGE_PDF.subprocess, "run", side_effect=run_chrome), replacement:
                    with self.assertRaises(expected_error) as error:
                        USAGE_PDF.print_to_pdf("chrome", Path(tmpdir) / "usage.html", target)
                if expected_error is RuntimeError:
                    self.assertIn(f"Chrome failed to write {target}", str(error.exception))
                    self.assertIn("Chrome diagnostic", str(error.exception))
                self.assertEqual(target.read_bytes(), b"previous good PDF")
                self.assertEqual(list(Path(tmpdir).iterdir()), [target])

    def test_pdf_success_replaces_output_only_after_rendering(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "usage.pdf"
            target.write_bytes(b"previous good PDF")
            def run_chrome(command, **kwargs):
                self.assertEqual(target.read_bytes(), b"previous good PDF")
                output = Path(next(arg.split("=", 1)[1] for arg in command if arg.startswith("--print-to-pdf=")))
                output.write_bytes(b"new PDF")
                return subprocess.CompletedProcess(command, 0, stderr="harmless diagnostic")
            with mock.patch.object(USAGE_PDF.subprocess, "run", side_effect=run_chrome):
                USAGE_PDF.print_to_pdf("chrome", Path(tmpdir) / "usage.html", target)
            self.assertEqual(target.read_bytes(), b"new PDF")
            self.assertEqual(list(Path(tmpdir).iterdir()), [target])


if __name__ == "__main__":
    unittest.main()
