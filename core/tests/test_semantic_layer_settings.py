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
from django.contrib.auth.models import Permission
from django.db import IntegrityError, transaction
from django.test import Client, TestCase, override_settings
from django.urls import NoReverseMatch, reverse

from metadata.models import SemanticLayer
from metadata.promotion.snapshot_builder import build_environment_metadata_snapshot


class SemanticLayerSettingsTests(TestCase):
  def setUp(self):
    self.user = get_user_model().objects.create_superuser(
      username="layer_editor", email="layer@example.test", password="test-password",
    )
    self.client.force_login(self.user)
    self.url = reverse("semantic_layer_settings")

  def test_global_scope_is_unique_and_fixed(self):
    SemanticLayer.objects.all().delete()
    layer = SemanticLayer.objects.create()
    self.assertEqual(layer.scope, "global")
    self.assertFalse(layer.use_consumer_keys)
    for scope in ("global", "other"):
      with self.assertRaises(IntegrityError), transaction.atomic():
        SemanticLayer.objects.create(scope=scope)
    self.assertEqual(SemanticLayer.objects.count(), 1)

  def test_missing_configuration_defaults_to_disabled_without_get_side_effect(self):
    SemanticLayer.objects.all().delete()
    self.assertContains(self.client.get(self.url), "Use Consumer Keys")
    self.assertFalse(SemanticLayer.current().use_consumer_keys)
    self.assertFalse(SemanticLayer.objects.exists())

  def test_enable_disable_persist_on_same_global_configuration(self):
    self.assertRedirects(self.client.post(self.url, {"use_consumer_keys": "on"}), self.url)
    layer = SemanticLayer.objects.get()
    self.assertTrue(layer.use_consumer_keys)
    self.assertTrue(self.client.get(self.url).context["form"]["use_consumer_keys"].value())
    self.assertRedirects(self.client.post(self.url, {}), self.url)
    layer.refresh_from_db()
    self.assertFalse(layer.use_consumer_keys)
    self.assertEqual(SemanticLayer.objects.count(), 1)

  def test_catalog_link_and_no_generic_create_or_delete(self):
    self.assertContains(self.client.get(reverse("semantic_catalog")), self.url)
    for name in ("semanticlayer_create", "semanticlayer_delete"):
      with self.assertRaises(NoReverseMatch):
        reverse(name, args=[1] if name.endswith("_delete") else [])

  def test_catalog_displays_configured_state_without_edit_control(self):
    url = reverse("semantic_catalog")
    self.client.post(self.url, {"use_consumer_keys": "on"})
    response = self.client.get(url)
    self.assertContains(response, "Consumer Keys (configured):")
    self.assertContains(response, '<span class="badge text-bg-success">Enabled</span>', html=True)
    self.assertNotContains(response, 'name="use_consumer_keys"')
    self.client.post(self.url, {})
    self.assertContains(self.client.get(url), '<span class="badge text-bg-secondary">Disabled</span>', html=True)

  def test_catalog_without_layer_view_permission_does_not_expose_state(self):
    reader = get_user_model().objects.create_user(username="catalog_reader")
    reader.user_permissions.add(*Permission.objects.filter(
      content_type__app_label="metadata", codename__in=("view_semanticdomain", "view_semanticmodel"),
    ))
    self.client.force_login(reader)
    response = self.client.get(reverse("semantic_catalog"))
    self.assertEqual(response.status_code, 200)
    self.assertNotContains(response, "Consumer Keys (configured):")
    self.assertNotContains(response, self.url)

  def test_view_permission_and_change_permission_are_separate(self):
    reader = get_user_model().objects.create_user(username="layer_reader")
    self.client.force_login(reader)
    self.assertEqual(self.client.get(self.url).status_code, 403)
    reader.user_permissions.add(Permission.objects.get(
      content_type__app_label="metadata", codename="view_semanticlayer",
    ))
    response = self.client.get(self.url)
    self.assertEqual(response.status_code, 200)
    self.assertTrue(response.context["form"].fields["use_consumer_keys"].disabled)
    before = SemanticLayer.current().use_consumer_keys
    self.assertEqual(self.client.post(self.url, {"use_consumer_keys": "on"}).status_code, 403)
    self.assertEqual(SemanticLayer.current().use_consumer_keys, before)

  @override_settings(ELEVATA_RUNTIME_MODE="promotion_target")
  def test_target_runtime_rejects_configuration_edits(self):
    before = SemanticLayer.current().use_consumer_keys
    self.assertEqual(self.client.post(self.url, {"use_consumer_keys": "on"}).status_code, 403)
    self.assertEqual(SemanticLayer.current().use_consumer_keys, before)

  def test_csrf_required_for_mutation(self):
    client = Client(enforce_csrf_checks=True)
    client.force_login(self.user)
    self.assertEqual(client.post(self.url, {"use_consumer_keys": "on"}).status_code, 403)

  def test_portable_snapshot_contains_setting_with_stable_identity(self):
    layer, _ = SemanticLayer.objects.update_or_create(scope="global", defaults={"use_consumer_keys": False})
    before = build_environment_metadata_snapshot(environment_label="dev")
    layer.use_consumer_keys = True
    layer.save()
    after = build_environment_metadata_snapshot(environment_label="dev")
    before_row = next(row for row in before.metadata.objects if row.model_name == "SemanticLayer")
    after_row = next(row for row in after.metadata.objects if row.model_name == "SemanticLayer")
    self.assertEqual(before_row.object_key, after_row.object_key)
    self.assertEqual(dict(before_row.fields), {"scope": "global", "use_consumer_keys": False})
    self.assertEqual(dict(after_row.fields), {"scope": "global", "use_consumer_keys": True})
    self.assertNotEqual(before.metadata_fingerprint, after.metadata_fingerprint)

  @override_settings(ELEVATA_RUNTIME_MODE="authoring")
  def test_catalog_provisioning_link_only_when_enabled_and_permitted(self):
    catalog = reverse("semantic_catalog")
    link = reverse("architecture_control_consumer_keys")
    layer, _ = SemanticLayer.objects.update_or_create(scope="global", defaults={"use_consumer_keys": False})
    import tempfile
    from unittest.mock import patch
    with tempfile.TemporaryDirectory() as path, patch.dict("os.environ", {"ELEVATA_ARCH_STATE_DIR": path}):
      self.assertNotContains(self.client.get(catalog), link)
    layer.use_consumer_keys = True
    layer.save()
    self.assertContains(self.client.get(catalog), f'href="{link}?source=semantic_catalog"')
    reader = get_user_model().objects.create_user(username="catalog_reader")
    for codename in ("view_semanticdomain", "view_semanticmodel", "view_semanticlayer"):
      reader.user_permissions.add(Permission.objects.get(content_type__app_label="metadata", codename=codename))
    self.client.force_login(reader)
    self.assertNotContains(self.client.get(catalog), link)

  @override_settings(ELEVATA_RUNTIME_MODE="promotion_target")
  def test_catalog_provisioning_link_hidden_on_promotion_target(self):
    SemanticLayer.objects.update_or_create(scope="global", defaults={"use_consumer_keys": True})
    self.assertNotContains(self.client.get(reverse("semantic_catalog")), reverse("architecture_control_consumer_keys"))

  @override_settings(ELEVATA_RUNTIME_MODE="authoring")
  def test_catalog_retains_provisioning_link_for_disabled_applied_fields(self):
    import tempfile
    from unittest.mock import patch
    from metadata.architecture.paths import resolve_architecture_artifact_context
    from metadata.architecture.state import ArchitectureState, DatasetState, ColumnState
    from metadata.architecture.store import ArchitectureStateStore
    SemanticLayer.objects.update_or_create(scope="global", defaults={"use_consumer_keys": False})
    link = reverse("architecture_control_consumer_keys")
    catalog = reverse("semantic_catalog")
    with tempfile.TemporaryDirectory() as path, patch.dict("os.environ", {
        "ELEVATA_ARCH_STATE_DIR": path, "ELEVATA_TARGET_SYSTEM": "ckreview"}):
      self.assertNotContains(self.client.get(catalog), link)
      context = resolve_architecture_artifact_context(target_system_short="ckreview")
      store = ArchitectureStateStore(context=context)
      store.save(ArchitectureState(datasets=(DatasetState(dataset_key="serving.Customer",
        schema_short_name="serving", dataset_name="Customer", materialization_type="view",
        incremental_strategy=None, historize=False, is_hist=False, active=True,
        column_states=(ColumnState(column_name="ck_review", datatype="BIGINT", nullable=True,
          active=True, is_system_managed=True, system_role="consumer_key"),)),)))
      self.assertContains(self.client.get(catalog), f'href="{link}?source=semantic_catalog"')
      # Only a metadata navigation hint; no actual warehouse or credentials.
      store.save(ArchitectureState())
      self.assertNotContains(self.client.get(catalog), link)
