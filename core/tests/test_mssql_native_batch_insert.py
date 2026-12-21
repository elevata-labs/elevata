"""
elevata - Metadata-driven Data Platform Framework
Copyright © 2025-2026 Ilona Tag

This file is part of elevata.

elevata is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of
the License, or (at your option) any later version.

elevata is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with elevata. If not, see <https://www.gnu.org/licenses/>.

Contact: <https://github.com/elevata-labs/elevata>.
"""

import datetime as dt
from decimal import Decimal, getcontext, localcontext
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, PropertyMock, patch

from metadata.ingestion.batches import NativeBatchInsert, insert_raw_batch
from metadata.rendering.dialects import mssql


def batch(names=("id", "amount"), kinds=("INTEGER", "DECIMAL")):
  return NativeBatchInsert("raw", "orders", names, kinds, "parameterized INSERT")


def engine():
  return mssql.MssqlExecutionEngine(SimpleNamespace(
    short_name="mstest", security={"connection_string": "test-only"}))


class MssqlNativeBatchTests(unittest.TestCase):
  def setUp(self):
    self.engine = engine()
    self.connection = MagicMock()
    self.connection.getinfo.return_value = "msodbcsql18.dll"
    self.cursor = self.connection.cursor.return_value
    self.cursor.rowcount = -1
    self.cursor.fast_executemany = False
    self.connect = self.enterContext(patch.object(
      mssql.pyodbc, "connect", return_value=self.connection))

  def test_exact_decimal_text_and_bounded_exponents(self):
    with localcontext() as ctx:
      ctx.prec = 28
      for text, expected in (
        ("9999999999999999999999999999.1234567890", "9999999999999999999999999999.1234567890"),
        ("-9999999999999999999999999999.1234567890", "-9999999999999999999999999999.1234567890"),
        ("1E-38", "0." + "0" * 37 + "1"),
        ("1E+8", "100000000"),
        ("1.235", "1.235"),
        ("-0.00", "-0.00"),
        ("-1E+126", "-1" + "0" * 126),
      ):
        with self.subTest(text=text):
          self.assertEqual(mssql._fast_decimal_text(Decimal(text)), expected)
      for text in ("1E+1000000", "1E-1000000", "-1E+127", "NaN", "Infinity"):
        with self.subTest(text=text):
          self.assertIsNone(mssql._fast_decimal_text(Decimal(text)))
      self.assertEqual(getcontext().prec, 28)

  def test_qualified_values_preserve_order_and_non_decimal_types(self):
    names = ("name", "id", "big", "a", "ratio", "flag", "day", "clock",
             "timestamp", "bytes", "guid", "json", "b", "c")
    kinds = ("STRING", "INTEGER", "BIGINT", "DECIMAL", "FLOAT", "BOOLEAN",
             "DATE", "TIME", "TIMESTAMP", "BINARY", "UUID", "JSON",
             "DECIMAL", "DECIMAL")
    row = ("München 東京 😀", -42, 2 ** 63 - 1, Decimal("1.235"), 1.25, True,
           dt.date(2024, 2, 29), dt.time(12, 34, 56, 123456),
           dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc), b"\x00\xff",
           "9eb7ef00-d197-4d40-9001-a217ddcf4712", '{"x":null}', "1.2300", 42)
    rows = [(None,) * len(row), row]
    expected = list(row)
    expected[3] = "1.235"
    expected[13] = "42"
    prepared, columns = mssql._prepare_fast_batch(batch(names, kinds), rows)
    self.assertEqual(columns, (3, 12, 13))
    self.assertEqual(prepared, [rows[0], tuple(expected)])
    self.assertIsInstance(rows[1][3], Decimal)
    self.connect.assert_not_called()

  def test_fast_dispatch_and_selective_binding(self):
    contract = batch(("a", "id", "clock", "b"), ("DECIMAL", "INTEGER", "TIME", "DECIMAL"))
    clock = dt.time(12, 34, 56, 987654)
    rows = [(None, 1, clock, Decimal("9999999999999999999999999999.1234567890")),
            (Decimal("1.235"), 2, clock, None)]
    expected = [(None, 1, clock, "9999999999999999999999999999.1234567890"),
                ("1.235", 2, clock, None)]
    calls = []

    def write(sql, params):
      calls.append((sql, params, getcontext().prec, self.cursor.fast_executemany))

    self.cursor.executemany.side_effect = write
    self.cursor.rowcount = 2
    with localcontext() as ctx:
      ctx.prec = 28
      self.assertEqual(insert_raw_batch(self.engine, contract, rows), 2)
      self.assertEqual(getcontext().prec, 28)

    self.assertEqual(calls, [(contract.parameterized_sql, expected, 50, True)])
    binding = (mssql.pyodbc.SQL_WVARCHAR, 128, 0)
    self.cursor.setinputsizes.assert_called_once_with([binding, None, None, binding])
    self.connection.getinfo.assert_called_once_with(mssql.pyodbc.SQL_DRIVER_NAME)
    self.connect.assert_called_once_with("test-only", autocommit=False)
    self.connection.commit.assert_called_once_with()
    self.connection.rollback.assert_not_called()
    self.cursor.close.assert_called_once_with()
    self.connection.close.assert_called_once_with()

  def test_non_decimal_batch_does_not_override_input_sizes(self):
    contract = batch(("id", "value"), ("INTEGER", "STRING"))
    rows = [(1, "long " * 1200), (2, None)]
    self.assertIsNone(self.engine.insert_batch(contract, rows))
    self.assertTrue(self.cursor.fast_executemany)
    self.cursor.setinputsizes.assert_not_called()
    self.cursor.executemany.assert_called_once_with(contract.parameterized_sql, rows)

  def test_unqualified_inputs_fall_back_before_connection(self):
    cases = (
      ("DECIMAL", 1.23456789012345), ("DECIMAL", Decimal("Infinity")),
      ("DECIMAL", Decimal("1E+1000000")), ("DECIMAL", "0" * 129),
      ("DECIMAL", "😀" * 65), ("DECIMAL", "\x00"),
      ("DECIMAL", 2 ** 63), ("STRING", 1), ("INTEGER", "42"),
      ("FLOAT", float("nan")), ("FLOAT", Decimal("1.25")),
      ("TIME", dt.time(12, tzinfo=dt.timezone.utc)),
      (None, None), ("UNKNOWN", None),
    )
    for kind, value in cases:
      with self.subTest(kind=kind, value=value):
        contract = batch(("value",), (kind,))
        rows = [(value,)]
        with patch.object(self.engine, "execute_many", return_value=1) as fallback:
          self.assertEqual(self.engine.insert_batch(contract, rows), 1)
          fallback.assert_called_once_with(contract.parameterized_sql, rows)
    self.connect.assert_not_called()

  def test_empty_and_malformed_batches_do_not_write(self):
    with patch.object(self.engine, "execute_many") as fallback:
      self.assertEqual(self.engine.insert_batch(batch(), []), 0)
      with self.assertRaisesRegex(ValueError, "Row width"):
        self.engine.insert_batch(batch(), [(1, Decimal("1.1")), (2,)])
      fallback.assert_not_called()
    self.connect.assert_not_called()

  def test_microsoft_driver_names(self):
    for name in ("msodbcsql18.dll", r"C:\Windows\System32\msodbcsql17.dll",
                 "/usr/lib/libmsodbcsql-18.5.so", "libmsodbcsql.17.dylib"):
      with self.subTest(name=name):
        self.connection.getinfo.return_value = name
        self.assertTrue(mssql._supports_fast_batch(self.connection))
    for name in ("SQLSRV32.DLL", "libtdsodbc.so", "other-msodbcsql18.dll",
                 "msodbcsql190.dll", None):
      with self.subTest(name=name):
        self.connection.getinfo.return_value = name
        self.assertFalse(mssql._supports_fast_batch(self.connection))

  def test_unsupported_driver_uses_original_parameters(self):
    self.connection.getinfo.return_value = "SQLSRV32.DLL"
    rows = [(1, Decimal("1.235"))]
    self.engine.insert_batch(batch(), rows)
    self.assertFalse(self.cursor.fast_executemany)
    self.cursor.setinputsizes.assert_not_called()
    self.cursor.executemany.assert_called_once_with(batch().parameterized_sql, rows)
    self.connection.commit.assert_called_once_with()
    self.connect.assert_called_once_with("test-only", autocommit=False)

  def test_unavailable_driver_info_uses_original_parameters(self):
    self.connection.getinfo.side_effect = mssql.pyodbc.Error("no driver information")
    rows = [(1, Decimal("1.235"))]
    self.engine.insert_batch(batch(), rows)
    self.assertFalse(self.cursor.fast_executemany)
    self.cursor.setinputsizes.assert_not_called()
    self.cursor.executemany.assert_called_once_with(batch().parameterized_sql, rows)
    self.connection.commit.assert_called_once_with()

  def test_write_failure_rolls_back_without_retry_and_restores_context(self):
    def fail(*args):
      self.assertGreaterEqual(getcontext().prec, 50)
      raise RuntimeError("write failed")

    self.cursor.executemany.side_effect = fail
    with localcontext() as ctx, patch.object(self.engine, "execute_many") as fallback:
      ctx.prec = 28
      with self.assertRaisesRegex(RuntimeError, "write failed"):
        self.engine.insert_batch(batch(), [(1, Decimal("1.235"))])
      self.assertEqual(getcontext().prec, 28)
      fallback.assert_not_called()
    self.cursor.executemany.assert_called_once()
    self.connection.rollback.assert_called_once_with()
    self.connection.commit.assert_not_called()
    self.cursor.close.assert_called_once_with()
    self.connection.close.assert_called_once_with()
    self.connect.assert_called_once()

  def test_commit_failure_rolls_back_without_retry(self):
    self.connection.commit.side_effect = RuntimeError("commit failed")
    with patch.object(self.engine, "execute_many") as fallback:
      with self.assertRaisesRegex(RuntimeError, "commit failed"):
        self.engine.insert_batch(batch(), [(1, Decimal("1.235"))])
      fallback.assert_not_called()
    self.cursor.executemany.assert_called_once()
    self.connection.commit.assert_called_once_with()
    self.connection.rollback.assert_called_once_with()
    self.cursor.close.assert_called_once_with()
    self.connection.close.assert_called_once_with()
    self.connect.assert_called_once()

  def test_unavailable_rowcount_does_not_fail_after_commit(self):
    with patch.object(type(self.cursor), "rowcount", new_callable=PropertyMock,
                      create=True) as rowcount:
      rowcount.side_effect = RuntimeError("rowcount unavailable")
      self.assertIsNone(self.engine.insert_batch(batch(), [(1, Decimal("1.235"))]))
    self.connection.commit.assert_called_once_with()
    self.connection.rollback.assert_not_called()

  def test_existing_execute_many_does_not_use_fast_executemany(self):
    rows = [(1, Decimal("1.235"))]
    self.engine.execute_many(batch().parameterized_sql, rows)
    self.assertFalse(self.cursor.fast_executemany)
    self.connection.getinfo.assert_not_called()
    self.cursor.setinputsizes.assert_not_called()
    self.cursor.executemany.assert_called_once_with(batch().parameterized_sql, rows)
