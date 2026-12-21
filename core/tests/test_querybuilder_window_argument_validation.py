"""Regression tests for fail-closed Window function argument validation."""

from types import SimpleNamespace

import pytest

from metadata.rendering.builder import _build_window_select_items


class _OrderedItems:
  """Minimal queryset-like wrapper used by builder unit tests."""

  def __init__(self, items):
    self._items = list(items)

  def all(self):
    return self

  def filter(self, **kwargs):
    if kwargs.get("active") is True:
      return _OrderedItems([item for item in self._items if getattr(item, "active", True)])
    return self

  def order_by(self, *args):
    return list(self._items)


class _Args(_OrderedItems):
  pass


def _arg(*, arg_type, column_name="", int_value=None, str_value=""):
  return SimpleNamespace(
    arg_type=arg_type,
    column_name=column_name,
    int_value=int_value,
    str_value=str_value,
  )


def _window_column(function, output_name, args):
  return SimpleNamespace(
    function=function,
    output_name=output_name,
    args=_Args(args),
    partition_by=None,
    order_by=None,
    frame_type="",
    frame_start="",
    frame_start_offset=None,
    frame_end="",
    frame_end_offset=None,
    active=True,
  )


def _window_node(*columns):
  return SimpleNamespace(columns=_OrderedItems(columns))


def test_window_sum_without_argument_fails_before_sql_rendering():
  node = _window_node(_window_column("SUM", "running_sum", []))

  with pytest.raises(ValueError, match=r"Window function SUM expects 1\.\.1 args, got 0"):
    _build_window_select_items(node, "u")


def test_window_count_without_argument_remains_valid_count_star_contract():
  node = _window_node(_window_column("COUNT", "row_count", []))

  items = _build_window_select_items(node, "u")

  assert len(items) == 1
  assert items[0].alias == "row_count"
  assert items[0].expr.name == "COUNT"
  assert items[0].expr.args == []


def test_window_sum_requires_column_argument_type():
  node = _window_node(
    _window_column("SUM", "running_sum", [_arg(arg_type="int", int_value=1)])
  )

  with pytest.raises(ValueError, match=r"Window function SUM arg 1 must be one of"):
    _build_window_select_items(node, "u")


def test_window_sum_with_column_argument_is_valid():
  node = _window_node(
    _window_column("SUM", "running_sum", [_arg(arg_type="column", column_name="product_id")])
  )

  items = _build_window_select_items(node, "u")

  assert len(items) == 1
  assert items[0].alias == "running_sum"
  assert items[0].expr.name == "SUM"
  assert len(items[0].expr.args) == 1
  assert items[0].expr.args[0].column_name == "product_id"


def test_incomplete_active_window_is_only_omitted_during_authoring():
  from metadata.generation.window_fn_registry import window_authoring_projection
  column = _window_column("ROW_NUMBER", "row_number", [])
  node = _window_node(column)
  with pytest.raises(ValueError, match="requires ORDER BY"):
    _build_window_select_items(node, "u")
  with window_authoring_projection():
    assert _build_window_select_items(node, "u") == []
  assert column.active
  with pytest.raises(ValueError, match="requires ORDER BY"):
    _build_window_select_items(node, "u")


def test_required_frame_and_argument_guidance_uses_portable_contract():
  from metadata.generation.window_fn_registry import window_column_issues
  column = _window_column("FIRST_VALUE", "first_value", [])
  issues = window_column_issues(column)
  assert any("expects 1..1 args" in issue for issue in issues)
  assert any("requires ORDER BY" in issue for issue in issues)
  assert any("requires an explicit frame" in issue for issue in issues)

@pytest.mark.parametrize("function,datatype,precision,scale,expected", [
  ("SUM", "BIGINT", None, None, "SUM(CAST(u.product_id AS INT64)) OVER ()"),
  ("SUM", "DECIMAL", 29, 4, "SUM(CAST(u.product_id AS NUMERIC)) OVER ()"),
  ("AVG", "DECIMAL", 38, 10, "AVG(CAST(u.product_id AS BIGNUMERIC)) OVER ()"),
])
def test_window_numeric_calculation_respects_synchronized_contract(
  function, datatype, precision, scale, expected, monkeypatch,
):
  from metadata.rendering.dialects.bigquery import BigQueryDialect

  node = _window_node(
    _window_column(function, "result", [_arg(arg_type="column", column_name="product_id")]),
  )
  node.node = SimpleNamespace()
  monkeypatch.setattr(
    "metadata.rendering.builder._aggregate_output_type_contract",
    lambda node, name: {
      "datatype": datatype,
      "precision": precision,
      "scale": scale,
      "max_length": None,
    },
  )
  items = _build_window_select_items(node, "u")
  assert BigQueryDialect().render_expr(items[0].expr) == expected
