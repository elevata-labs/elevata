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

from __future__ import annotations


def read_bounded_file_bytes(stream, *, max_bytes: int) -> bytes:
  """Read all bytes within the existing limit, never return a truncated file.

  Probe one byte beyond the limit. A byte count exactly equal to the limit
  is valid only when the stream is exhausted. This works with both local
  file handles and HTTP response streams.
  """
  if type(max_bytes) is not int or max_bytes < 0:
    raise ValueError("File read requires a known nonnegative byte limit.")
  chunks = []
  total = 0
  while total <= max_bytes:
    chunk = stream.read(max_bytes + 1 - total)
    if not isinstance(chunk, bytes):
      raise ValueError("File reader returned invalid byte data.")
    if not chunk:
      if len(chunks) == 1:
        return chunks[0]
      return b"".join(chunks)
    chunks.append(chunk)
    total += len(chunk)
  raise ValueError(f"File exceeds the {max_bytes}-byte read limit; refusing partial ingestion.")
