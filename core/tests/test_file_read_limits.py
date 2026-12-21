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

from io import BytesIO
import unittest

from metadata.ingestion.file_read_limits import read_bounded_file_bytes


class FileReadLimitTests(unittest.TestCase):
  def test_reads_below_and_exactly_at_existing_limit(self):
    self.assertEqual(read_bounded_file_bytes(BytesIO(b"a"), max_bytes=4), b"a")
    self.assertEqual(read_bounded_file_bytes(BytesIO(b"1234"), max_bytes=4), b"1234")
    self.assertEqual(read_bounded_file_bytes(BytesIO(b""), max_bytes=0), b"")

  def test_refuses_partial_file(self):
    with self.assertRaisesRegex(ValueError, "refusing partial ingestion"):
      read_bounded_file_bytes(BytesIO(b"12345"), max_bytes=4)

  def test_short_reads_do_not_hide_a_remaining_tail(self):
    class ShortReader(BytesIO):
      def read(self, n):
        return super().read(min(n, 2))
    self.assertEqual(read_bounded_file_bytes(ShortReader(b"1234"), max_bytes=4), b"1234")
    with self.assertRaisesRegex(ValueError, "refusing partial ingestion"):
      read_bounded_file_bytes(ShortReader(b"12345"), max_bytes=4)


def test_native_local_file_reader_stops_on_oversize(tmp_path):
  import pytest
  from metadata.ingestion.native_raw import _read_bytes

  path = tmp_path / "example.csv"
  path.write_bytes(b"1234")
  assert _read_bytes(str(path), max_bytes=4) == b"1234"
  path.write_bytes(b"12345")
  with pytest.raises(ValueError, match="refusing partial ingestion"):
    _read_bytes(str(path), max_bytes=4)


def test_native_http_file_reader_does_not_slice_response(monkeypatch):
  import pytest
  from metadata.ingestion import native_raw

  monkeypatch.setattr(native_raw.urllib.request, "urlopen", lambda *a, **kw: BytesIO(b"1234"))
  assert native_raw._read_bytes("https://example.test/file.csv", max_bytes=4) == b"1234"
  monkeypatch.setattr(native_raw.urllib.request, "urlopen", lambda *a, **kw: BytesIO(b"12345"))
  with pytest.raises(ValueError, match="refusing partial ingestion"):
    native_raw._read_bytes("https://example.test/file.csv", max_bytes=4)
