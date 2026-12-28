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

from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.urls import reverse

from metadata.models import SemanticDomain


class SemanticCatalogUITests(TestCase):
  def setUp(self):
    self.user = get_user_model().objects.create_superuser(
      username="semantic_editor", email="semantic@example.test", password="test-password",
    )
    self.client.force_login(self.user)

  def test_domain_form_requires_csrf_post_and_saves(self):
    response = self.client.post(reverse("semantic_domain_create"), {
      "name": "Sales Analytics", "description": "Sales reporting", "active": "on",
    })
    self.assertRedirects(response, reverse("semantic_catalog"))
    self.assertTrue(SemanticDomain.objects.filter(name="Sales Analytics").exists())

  @override_settings(ELEVATA_RUNTIME_MODE="promotion_target")
  def test_target_runtime_rejects_metadata_edits(self):
    response = self.client.get(reverse("semantic_domain_create"))
    self.assertEqual(response.status_code, 403)

  def test_catalog_is_accessible_with_view_permissions(self):
    response = self.client.get(reverse("semantic_catalog"))
    self.assertEqual(response.status_code, 200)

  def test_model_form_has_serving_only_fact_dataset_queryset(self):
    from metadata.views_semantic import SemanticModelForm
    form = SemanticModelForm()
    self.assertFalse(form.fields["fact_dataset"].queryset.exclude(
      target_schema__short_name="serving",
    ).exists())

  def test_empty_domain_can_be_deleted_using_post(self):
    domain = SemanticDomain.objects.create(name="Unused Domain")
    url = reverse("semantic_domain_delete", args=[domain.pk])
    catalog = self.client.get(reverse("semantic_catalog"))
    self.assertContains(catalog, url)
    self.assertEqual(self.client.get(url).status_code, 405)
    self.assertRedirects(self.client.post(url), reverse("semantic_catalog"))
    self.assertFalse(SemanticDomain.objects.filter(pk=domain.pk).exists())

  def test_domain_with_semantic_model_cannot_be_deleted(self):
    from metadata.models import SemanticModel, TargetDataset, TargetSchema
    schema = TargetSchema.objects.get(short_name="serving")
    fact = TargetDataset.objects.create(target_schema=schema, target_dataset_name="sv_sales")
    domain = SemanticDomain.objects.create(name="Sales")
    model = SemanticModel.objects.create(domain=domain, name="Sales Model", fact_dataset=fact)
    url = reverse("semantic_domain_delete", args=[domain.pk])
    catalog = self.client.get(reverse("semantic_catalog"))
    self.assertContains(catalog, "Remove assigned Semantic Models before deleting this Domain.")
    self.assertRedirects(self.client.post(url), reverse("semantic_catalog"))
    self.assertTrue(SemanticDomain.objects.filter(pk=domain.pk).exists())
    model.refresh_from_db()
    self.assertEqual(model.domain_id, domain.pk)

  @override_settings(ELEVATA_RUNTIME_MODE="promotion_target")
  def test_domain_delete_forbidden_outside_authoring(self):
    domain = SemanticDomain.objects.create(name="Unused Domain")
    response = self.client.post(reverse("semantic_domain_delete", args=[domain.pk]))
    self.assertEqual(response.status_code, 403)
    self.assertTrue(SemanticDomain.objects.filter(pk=domain.pk).exists())

  def test_domain_delete_requires_delete_permission(self):
    from django.contrib.auth.models import Permission
    domain = SemanticDomain.objects.create(name="Unused Domain")
    self.user.is_superuser = False
    self.user.user_permissions.add(Permission.objects.get(codename="view_semanticdomain"))
    self.user.user_permissions.add(Permission.objects.get(codename="view_semanticmodel"))
    self.user.save(update_fields=["is_superuser"])
    response = self.client.post(reverse("semantic_domain_delete", args=[domain.pk]))
    self.assertEqual(response.status_code, 403)
    self.assertTrue(SemanticDomain.objects.filter(pk=domain.pk).exists())


class SemanticTMDLExportUITests(TestCase):
  @classmethod
  def setUpTestData(cls):
    from metadata.models import (
      DatasetGrain, DatasetGrainComponent, SemanticModel, SemanticMetric,
      TargetDataset, TargetColumn, TargetSchema, System,
    )
    schema, _ = TargetSchema.objects.get_or_create(short_name="serving", defaults={
      "schema_name": "serving", "display_name": "Serving",
    })
    fact = TargetDataset.objects.create(target_schema=schema, target_dataset_name="Export Sales")
    cls.field = TargetColumn.objects.create(target_dataset=fact, target_column_name="Quantity",
      datatype="INTEGER", ordinal_position=1)
    grain = DatasetGrain.objects.create(target_dataset=fact, status="confirmed")
    DatasetGrainComponent.objects.create(grain=grain, target_column=cls.field)
    cls.model = SemanticModel.objects.create(name="Export Sales", fact_dataset=fact)
    cls.metric = SemanticMetric.objects.create(semantic_model=cls.model, name="Total Quantity",
      source_column=cls.field, base_aggregation="sum", format="integer")
    for short, platform, active, is_target in [
      ("msdwh", "mssql", True, True), ("other", "mssql", True, True),
      ("fabric", "fabric_warehouse", True, True), ("dbx", "databricks", True, True), ("duck", "duckdb", True, True),
      ("pg", "postgres", True, True), ("retired", "mssql", False, True),
      ("source", "mssql", True, False),
    ]:
      System.objects.create(short_name=short, name=short, type=platform, target_short_name=short,
        active=active, is_target=is_target)
    cls.user = get_user_model().objects.create_superuser(
      username="tmdl_exporter", email="export@example.test", password="test-password",
    )

  def setUp(self):
    self.client.force_login(self.user)
    self.url = reverse("semantic_model_export_tmdl", args=[self.model.pk])
    from types import SimpleNamespace
    from unittest.mock import patch
    self.binding = {"target_system": "msdwh", "server": "localhost", "database": "msdwh"}
    for name, value in [("resolve_target_system_name", "msdwh"), ("load_profile", SimpleNamespace(name="test")),
                        ("target_binding_defaults", {"server": "localhost", "database": "msdwh"})]:
      mock = patch(f"metadata.views_semantic.{name}", return_value=value)
      mock.start()
      self.addCleanup(mock.stop)

  def review(self):
    return self.client.post(self.url, {**self.binding, "action": "review"})

  def test_model_detail_links_to_export_and_get_shows_binding_form(self):
    self.assertContains(self.client.get(reverse("semantic_model_detail", args=[self.model.pk])), self.url)
    response = self.client.get(self.url)
    self.assertContains(response, "Review export")
    self.assertNotContains(response, "Download TMDL")

  def test_review_and_download_use_same_renderer_with_read_permissions(self):
    from django.contrib.auth.models import Permission
    from metadata.views_semantic import TMDL_EXPORT_PERMISSIONS
    reader = get_user_model().objects.create_user(username="export_reader", password="test-password")
    reader.user_permissions.add(*Permission.objects.filter(
      content_type__app_label="metadata",
      codename__in=[permission.split(".", 1)[1] for permission in TMDL_EXPORT_PERMISSIONS],
    ))
    self.client.force_login(reader)
    from metadata.services.semantic_consumer_contract import build_semantic_consumer_contract
    from metadata.services.semantic_tmdl import render_semantic_tmdl
    review = self.review()
    self.assertContains(review, "Download TMDL")
    response = self.client.post(self.url, {**self.binding, "action": "download",
      "review_fingerprint": review.context["review_fingerprint"]})
    expected = render_semantic_tmdl(build_semantic_consumer_contract(self.model), server="localhost", database="msdwh")
    self.assertEqual(response.content.decode("utf-8"), expected)
    self.assertEqual(response["Content-Disposition"], 'attachment; filename="export-sales.tmdl"')
    self.assertIn("no-store", response["Cache-Control"])

  def test_download_without_current_review_returns_review(self):
    response = self.client.post(self.url, {**self.binding, "action": "download"})
    self.assertContains(response, "Review the current result")
    self.assertFalse(response.has_header("Content-Disposition"))

  def test_binding_drift_requires_new_review(self):
    review = self.review()
    response = self.client.post(self.url, {**self.binding, "database": "other_db",
      "action": "download", "review_fingerprint": review.context["review_fingerprint"]})
    self.assertContains(response, "Review the current result")
    self.assertFalse(response.has_header("Content-Disposition"))

  def test_metadata_drift_requires_new_review(self):
    review = self.review()
    self.metric.name = "New Quantity"
    self.metric.save(update_fields=["name"])
    response = self.client.post(self.url, {**self.binding, "action": "download",
      "review_fingerprint": review.context["review_fingerprint"]})
    self.assertContains(response, "Review the current result")
    self.assertFalse(response.has_header("Content-Disposition"))

  def test_metric_with_currency_and_unit_can_be_downloaded(self):
    self.metric.format = "currency"
    self.metric.unit = "EUR"
    self.metric.save(update_fields=["format", "unit"])
    review = self.review()
    self.assertContains(review, "Download TMDL")
    response = self.client.post(self.url, {**self.binding, "action": "download",
      "review_fingerprint": review.context["review_fingerprint"]})
    self.assertIn('formatString: "#,##0.00"" EUR"""', response.content.decode("utf-8"))
    self.assertTrue(response.has_header("Content-Disposition"))

  def test_dimension_attribute_selection_controls_export_and_review(self):
    from metadata.models import TargetDataset, TargetColumn
    from metadata.services.semantic_dimensions import initialize_semantic_dimension, set_dimension_attributes
    from metadata.services.semantic_relationships import create_semantic_relationship
    from metadata.services.semantic_consumer_contract import build_semantic_consumer_contract

    fact = self.model.fact_dataset
    fk = TargetColumn.objects.create(target_dataset=fact, target_column_name="Customer ID",
      datatype="INTEGER", nullable=False, ordinal_position=2)
    unused_fact = TargetColumn.objects.create(target_dataset=fact, target_column_name="Internal Fact Payload",
      datatype="BINARY", ordinal_position=3)
    customer = TargetDataset.objects.create(target_schema=fact.target_schema, target_dataset_name="Customers")
    key = TargetColumn.objects.create(target_dataset=customer, target_column_name="Customer ID",
      datatype="INTEGER", nullable=False, ordinal_position=1)
    label = TargetColumn.objects.create(target_dataset=customer, target_column_name="Customer Name",
      datatype="STRING", ordinal_position=2)
    unused_attr = TargetColumn.objects.create(target_dataset=customer, target_column_name="Internal Customer Note",
      datatype="STRING", ordinal_position=3)
    dimension = initialize_semantic_dimension(name="Customer", source_dataset=customer,
      key_column_ids=[key.pk], attribute_column_ids=[label.pk])
    create_semantic_relationship(semantic_model=self.model, dimension=dimension, role="",
      cardinality="n_to_1", column_pairs=[(fk.pk, key.pk)])

    contract = build_semantic_consumer_contract(self.model)
    all_fields = {field["name"] for dataset in contract["datasets"] for field in dataset["fields"]}
    self.assertIn(unused_fact.target_column_name, all_fields)
    self.assertIn(unused_attr.target_column_name, all_fields)

    review = self.review()
    self.assertContains(review, "Download TMDL")
    original = self.client.post(self.url, {**self.binding, "action": "download",
      "review_fingerprint": review.context["review_fingerprint"]})
    self.assertContains(original, "column 'Customer Name'")
    self.assertNotContains(original, "Internal Customer Note")
    self.assertNotContains(original, "Internal Fact Payload")

    set_dimension_attributes(dimension, attribute_column_ids=[label.pk, unused_attr.pk])
    changed = self.client.post(self.url, {**self.binding, "action": "download",
      "review_fingerprint": review.context["review_fingerprint"]})
    self.assertContains(changed, "Review the current result")
    self.assertFalse(changed.has_header("Content-Disposition"))
    download = self.client.post(self.url, {**self.binding, "action": "download",
      "review_fingerprint": changed.context["review_fingerprint"]})
    self.assertContains(download, "column 'Internal Customer Note'")

  def test_unit_drift_requires_new_review(self):
    review = self.review()
    self.metric.unit = "kg"
    self.metric.save(update_fields=["unit"])
    response = self.client.post(self.url, {**self.binding, "action": "download",
      "review_fingerprint": review.context["review_fingerprint"]})
    self.assertContains(response, "Review the current result")
    self.assertFalse(response.has_header("Content-Disposition"))

  def test_incompatible_metric_cannot_be_downloaded(self):
    self.metric.unit = 'kg"'
    self.metric.save(update_fields=["unit"])
    response = self.review()
    self.assertContains(response, "unsupported presentation unit")
    self.assertNotContains(response, "Download TMDL")

  def test_invalid_model_cannot_be_downloaded(self):
    self.model.active = False
    self.model.save(update_fields=["active"])
    response = self.review()
    self.assertNotContains(response, "Download TMDL")
    self.assertFalse(response.context["review_fingerprint"])

  def test_declared_range_limitation_is_visible_before_download(self):
    self.field.datatype = "DECIMAL"
    self.field.decimal_precision = 19
    self.field.decimal_scale = 4
    self.field.save(update_fields=["datatype", "decimal_precision", "decimal_scale"])
    response = self.review()
    self.assertContains(response, "922337203685477.5807")
    self.assertContains(response, "Download TMDL")

  def test_model_view_permission_alone_does_not_authorize_export(self):
    from django.contrib.auth.models import Permission
    reader = get_user_model().objects.create_user(username="model_reader", password="test-password")
    reader.user_permissions.add(Permission.objects.get(codename="view_semanticmodel"))
    self.client.force_login(reader)
    self.assertEqual(self.client.get(self.url).status_code, 403)
    self.assertEqual(self.review().status_code, 403)
    self.assertNotContains(self.client.get(reverse("semantic_model_detail", args=[self.model.pk])), self.url)

  def test_post_requires_csrf_token(self):
    from django.test import Client
    client = Client(enforce_csrf_checks=True)
    client.force_login(self.user)
    self.assertEqual(client.post(self.url, self.binding).status_code, 403)


  def test_active_target_preselected_and_default_export(self):
    response = self.client.get(self.url)
    self.assertEqual(response.context["target"].short_name, "msdwh")
    self.assertEqual(response.context["profile_name"], "test")
    self.assertNotContains(response, 'value="retired"')
    self.assertNotContains(response, 'value="source"')
    data = {"target_system": "msdwh", "action": "review"}
    review = self.client.post(self.url, data)
    self.assertContains(review, "Download TMDL")
    download = self.client.post(self.url, {**data, "action": "download",
      "review_fingerprint": review.context["review_fingerprint"]})
    self.assertContains(download, 'Sql.Database("localhost", "msdwh")')

  def test_unsupported_inactive_and_source_targets_fail_closed(self):
    for target in ("pg", "retired", "source", "missing"):
      with self.subTest(target=target):
        response = self.client.post(self.url, {**self.binding, "target_system": target, "action": "download"})
        self.assertNotContains(response, "Download TMDL")
        self.assertFalse(response.has_header("Content-Disposition"))
    self.assertContains(self.client.get(self.url, {"target_system": "pg"}), "not currently supported")

  def test_same_endpoint_different_target_requires_review(self):
    review = self.review()
    response = self.client.post(self.url, {**self.binding, "target_system": "other", "action": "download",
      "review_fingerprint": review.context["review_fingerprint"]})
    self.assertContains(response, "Review the current result")
    self.assertFalse(response.has_header("Content-Disposition"))

  def test_fabric_preview_and_databricks_fields(self):
    from unittest.mock import patch
    response = self.client.get(self.url, {"target_system": "fabric"})
    self.assertContains(response, "Preview.")
    self.assertContains(response, "SQL endpoint")
    with patch("metadata.views_semantic.target_binding_defaults", return_value={
      "server": "workspace.cloud.databricks.com", "http_path": "/sql/1.0/warehouses/abc", "catalog": "warehouse",
    }):
      response = self.client.get(self.url, {"target_system": "dbx"})
      self.assertContains(response, "HTTP path")
      self.assertNotContains(response, "Preview.")
      data = {"target_system": "dbx", "action": "review"}
      review = self.client.post(self.url, data)
      self.assertContains(review, "Download TMDL")
      download = self.client.post(self.url, {**data, "action": "download",
        "review_fingerprint": review.context["review_fingerprint"]})
      self.assertContains(download, "Databricks.Catalogs")

  def test_resolved_connection_drift_requires_review(self):
    from unittest.mock import patch
    review = self.client.post(self.url, {"target_system": "msdwh", "action": "review"})
    with patch("metadata.views_semantic.target_binding_defaults", return_value={"server": "localhost", "database": "changed"}):
      response = self.client.post(self.url, {"target_system": "msdwh", "action": "download",
        "review_fingerprint": review.context["review_fingerprint"]})
    self.assertContains(response, "Review the current result")
    self.assertFalse(response.has_header("Content-Disposition"))


  def test_duckdb_preview_explicit_dsn_review_and_download(self):
    response = self.client.get(self.url, {"target_system": "duck"})
    self.assertContains(response, "DuckDB ODBC DSN")
    self.assertContains(response, "Preview.")
    self.assertContains(response, "cannot verify the DSN configuration")
    data = {"target_system": "duck", "dsn": "elevata_duckdb", "action": "review"}
    review = self.client.post(self.url, data)
    self.assertContains(review, "Download TMDL")
    invalid = self.client.post(self.url, {**data, "dsn": "driver=x;pwd=secret"})
    self.assertNotContains(invalid, "Download TMDL")
    download = self.client.post(self.url, {**data, "action": "download",
      "review_fingerprint": review.context["review_fingerprint"]})
    self.assertContains(download, 'Odbc.Query("dsn=elevata_duckdb;access_mode=read_only"')
    self.assertContains(download, 'SELECT ""Quantity"" FROM ""serving"".""Export Sales""')

  def test_dialect_binding_capabilities(self):
    from metadata.rendering.dialects.dialect_factory import get_active_dialect
    from metadata.services.semantic_tmdl_binding import (
      SqlServerTMDLBinding, FabricWarehouseTMDLBinding, DatabricksTMDLBinding, DuckDBODBCTMDLBinding,
    )
    for name, binding_type in [("mssql", SqlServerTMDLBinding), ("fabric_warehouse", FabricWarehouseTMDLBinding),
                               ("databricks", DatabricksTMDLBinding), ("duckdb", DuckDBODBCTMDLBinding)]:
      with self.subTest(dialect=name):
        self.assertIs(type(get_active_dialect(name).tmdl_binding()), binding_type)
    for name in ("postgres", "snowflake", "bigquery"):
      with self.subTest(dialect=name):
        self.assertIsNone(get_active_dialect(name).tmdl_binding())
