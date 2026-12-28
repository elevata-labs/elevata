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

from types import SimpleNamespace
from unittest.mock import Mock, patch

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from metadata.services.consumer_key_provisioning import ConsumerKeyProvisioningError


class ConsumerKeyProvisioningNavigationTests(TestCase):
  def setUp(self):
    user = get_user_model().objects.create_superuser(
      username="ck_navigation", email="navigation@example.test", password="test-password",
    )
    self.client.force_login(user)
    self.url = reverse("architecture_control_consumer_keys")
    self.catalog_url = reverse("semantic_catalog")
    self.architecture_url = reverse("architecture_control")
    self.catalog_review_url = self.url + "?source=semantic_catalog"
    self.service = Mock()
    self.service.review.return_value = {
      "status": "registration_required", "fingerprint": "reviewed",
      "profile": "dev", "target_system": "dwh", "dialect": "duckdb",
      "target_context": "dev/dwh",
      "semantic_plan": {"mappings": [], "mapping_count": 0,
        "planned_relationship_count": 0, "retained_mapping_count": 0},
      "allocation": None, "issues": [],
    }
    patcher = patch("metadata.views_consumer_key_provisioning.ConsumerKeyProvisioning.current",
      return_value=self.service)
    patcher.start()
    self.addCleanup(patcher.stop)

  def test_default_and_catalog_back_links(self):
    response = self.client.get(self.url)
    self.assertEqual(response.status_code, 200)
    self.assertEqual(response.context["back_url"], self.architecture_url)
    self.assertEqual(response.context["back_label"], "Architecture Control")
    self.assertContains(response, f'action="{self.url}"')
    response = self.client.get(self.catalog_review_url)
    self.assertEqual(response.status_code, 200)
    self.assertEqual(response.context["back_url"], self.catalog_url)
    self.assertEqual(response.context["back_label"], "Semantic Catalog")
    self.assertContains(response, f'action="{self.catalog_review_url}"')
    self.service.confirm.assert_not_called()

  def test_confirmation_retains_catalog_entry_point(self):
    self.service.confirm.return_value = SimpleNamespace(
      status="success", message="Registered", execution_id="navigation-test",
    )
    response = self.client.post(self.catalog_review_url, {
      "phase": "register", "confirmed": "yes", "review_fingerprint": "reviewed",
    })
    self.assertEqual(response.status_code, 200)
    self.assertEqual(response.context["back_url"], self.catalog_url)
    self.assertContains(response, f'action="{self.catalog_review_url}"')
    self.service.confirm.assert_called_once_with(
      phase="register", expected_fingerprint="reviewed", actor="ck_navigation",
    )

  def test_review_again_retains_catalog_entry_point_on_error(self):
    self.service.confirm.side_effect = ConsumerKeyProvisioningError("review changed")
    response = self.client.post(self.catalog_review_url, {
      "phase": "register", "confirmed": "yes", "review_fingerprint": "stale",
    })
    self.assertEqual(response.context["back_url"], self.catalog_url)
    self.assertContains(response, f'href="{self.catalog_review_url}"')
    self.assertContains(response, "Review again")

  def test_unknown_source_cannot_override_return_destination(self):
    response = self.client.get(self.url, {"source": "https://example.test"})
    self.assertEqual(response.context["back_url"], self.architecture_url)
    self.assertEqual(response.context["review_url"], self.url)
    self.assertNotContains(response, "https://example.test")

  def test_provisioning_actions_have_busy_feedback_and_dataset_labels(self):
    response = self.client.get(self.url)
    self.assertContains(response, 'data-ck-busy-label="Registering mapping identities…"')
    review = self.service.review.return_value
    review["status"] = "ready"
    review["semantic_plan"]["mappings"] = [{
      "owner": {"dataset_name": "bc_dim_customer", "column_name": "bc_dim_customer_key"},
      "mapping_key": "mapping", "relationship_keys": ["relationship"],
    }]
    review["allocation"] = {"new_hash_count": 1, "mappings": [{
      "owner": "bc_dim_customer", "mapping_key": "mapping",
    }]}
    review["serving_publication"] = {"status": "ready", "bindings": [{
      "dataset_name": "Customer", "column_name": "Customer ID",
      "proposed_field": "ck_example", "owner": "bc_dim_customer",
    }]}
    response = self.client.get(self.url)
    self.assertContains(response, "<th>Bizcore dataset</th>", count=3)
    self.assertNotContains(response, "<th>Bizcore owner</th>")
    self.assertNotContains(response, "<th>Owner</th>")
    self.assertContains(response, 'data-ck-busy-label="Provisioning Consumer Keys…"')
    self.assertContains(response, 'data-ck-busy-label="Publishing Consumer Keys…"')
    self.assertContains(response, "spinner-border spinner-border-sm me-1")
    self.service.confirm.assert_not_called()
