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

from django.urls import path
from django.apps import apps
from django.conf import settings
from django.views.generic import RedirectView
from django.utils.text import slugify
from generic import GenericCRUDView
# HTMX views for the import
from . import views
from . import views_catalog
from . import views_consumer_key_provisioning
from . import views_semantic
from . import views_semantic_consumer_api
from . import views_grain
from . import views_surrogate_keys
from . import views_key_adoption
from . import views_inline_api
from . import views_promotion
from . import views_promotion_runner
from metadata.models import SourceDataset, System, TargetDataset

from .views_scoped import (
  # Target side
  TargetDatasetInputScopedView,
  TargetColumnScopedView,
  TargetDatasetReferenceScopedView,
  TargetColumnInputScopedView,
  TargetDatasetOwnershipScopedView,
  TargetDatasetReferenceComponentScopedView,
  TargetDatasetJoinScopedView,
  TargetDatasetJoinPredicateScopedView,
  # Query models
  QueryNodeScopedView,
  QuerySelectNodeScopedView,
  QueryAggregateNodeScopedView,
  QueryAggregateGroupKeyScopedView,
  QueryAggregateMeasureScopedView,
  OrderByExpressionScopedView,
  OrderByItemScopedView,
  QueryUnionNodeScopedView,
  QueryUnionOutputColumnScopedView,
  QueryUnionBranchScopedView,
  QueryUnionBranchMappingScopedView,
  QueryWindowNodeScopedView,
  QueryWindowColumnScopedView,
  QueryWindowColumnArgScopedView,
  PartitionByExpressionScopedView,
  PartitionByItemScopedView,
  # Source side
  SourceSystemDatasetScopedView,
  SourceDatasetColumnScopedView,
  SourceDatasetGroupMembershipScopedView,
  SourceDatasetOwnershipScopedView,
  SourceDatasetIncrementPolicyScopedView
)

# ------------------------------------------------------------
# Configuration (optional, read from settings.ELEVATA_CRUD)
# ------------------------------------------------------------
CFG = getattr(settings, "ELEVATA_CRUD", {}).get("metadata", {})
ORDER = CFG.get("order", [])
EXCLUDE = set(CFG.get("exclude", []))
PATHS = CFG.get("paths", {})

DETAIL_CONTEXT_PROVIDERS = {
  SourceDataset: views.source_dataset_detail_context,
  TargetDataset: views_grain.target_dataset_grain_detail_context,
}

# ------------------------------------------------------------
# Helper functions
# ------------------------------------------------------------
def make_view(model):
  """Dynamically create a CRUD view class for the given model."""
  attrs = {
    "model": model,
    "template_list": "generic/list.html",
    "template_form": "generic/form.html",
    "template_confirm_delete": "generic/confirm_delete.html",
  }

  detail_context_provider = DETAIL_CONTEXT_PROVIDERS.get(model)
  if detail_context_provider is not None:
    attrs["detail_context_provider"] = staticmethod(detail_context_provider)

  return type(f"{model.__name__}CRUDView", (GenericCRUDView,), attrs)

def path_segment_for(model):
  """Derive URL segment from config or model verbose_name_plural."""
  custom = PATHS.get(model.__name__)
  return custom.strip("/") if custom else slugify(model._meta.verbose_name_plural)

def sort_models(models):
  """Return models sorted by ORDER, then alphabetically, excluding EXCLUDE."""
  by_name = {m.__name__: m for m in models if m.__name__ not in EXCLUDE}
  ordered = [by_name[n] for n in ORDER if n in by_name]
  remaining = sorted(
    [m for n, m in by_name.items() if n not in set(ORDER)],
    key=lambda m: m._meta.verbose_name_plural.lower(),
  )
  return ordered + remaining

# ------------------------------------------------------------
# Build urlpatterns dynamically
# ------------------------------------------------------------
app_config = apps.get_app_config("metadata")
models_sorted = sort_models(list(app_config.get_models()))

urlpatterns = []

# Optional redirect: /metadata → first model
if models_sorted:
  first_model_name = models_sorted[0]._meta.model_name
  urlpatterns.append(
    path(
      "",
      RedirectView.as_view(pattern_name=f"{first_model_name}_list", permanent=False),
      name="metadata_index",
    )
  )

# CRUD + HTMX routes per model
for model in models_sorted:
  model_name = model._meta.model_name
  seg = path_segment_for(model)
  view_cls = make_view(model)

  urlpatterns += [
    # Standard CRUD
    path(f"{seg}/", view_cls.as_view(action="list"), name=f"{model_name}_list"),
    path(f"{seg}/new/", view_cls.as_view(action="edit"), name=f"{model_name}_create"),
    path(f"{seg}/<int:pk>/edit/", view_cls.as_view(action="edit"), name=f"{model_name}_edit"),
    path(f"{seg}/<int:pk>/delete/", view_cls.as_view(action="delete"), name=f"{model_name}_delete"),

    # Inline (HTMX)
    path(f"{seg}/<int:pk>/row/", view_cls.as_view(action="row"), name=f"{model_name}_row"),
    path(f"{seg}/<int:pk>/row-edit/", view_cls.as_view(action="row_edit"), name=f"{model_name}_row_edit"),
    path(f"{seg}/row-new/", view_cls.as_view(action="row_new"), name=f"{model_name}_row_new"),
    path(f"{seg}/row-create/", view_cls.as_view(action="row_create"), name=f"{model_name}_row_create"),
    path(f"{seg}/<int:pk>/row-delete/", view_cls.as_view(action="row_delete"), name=f"{model_name}_row_delete"),

    # Detail
    path(f"{seg}/<int:pk>/detail/", view_cls.as_view(action="detail"), name=f"{model_name}_detail"),

    # Toggle for given Boolean field (eg. Integrate)
    path(f"{seg}/<int:pk>/row-toggle/", view_cls.as_view(action="row_toggle"), name=f"{model_name}_row_toggle"),
  ]

# Others (once, not per model)
urlpatterns += [
  path("source-type-hint/", views.source_type_hint, name="source_type_hint"),
  path("generate-targets/", views.generate_targets, name="generate_targets"),
  path("api/targetcolumns/upstream-meta/", views.targetcolumn_upstream_meta, name="targetcolumn_upstream_meta"),
  path("api/semantic/v1/models/", views_semantic_consumer_api.semantic_consumer_models, name="semantic_consumer_models"),
  path("api/semantic/v1/models/<uuid:logical_key>/", views_semantic_consumer_api.semantic_consumer_contract, name="semantic_consumer_contract"),
  path("api/semantic/v1/models/<uuid:logical_key>/validation/", views_semantic_consumer_api.semantic_consumer_validation, name="semantic_consumer_validation"),
  path("semantic-catalog/", views_semantic.semantic_catalog, name="semantic_catalog"),
  path("semantic-catalog/settings/", views_semantic.semantic_layer_settings, name="semantic_layer_settings"),
  path("target-datasets/<int:pk>/grain/", views_grain.dataset_grain_editor, name="dataset_grain_editor"),
  path("target-datasets/<int:pk>/adopt-keys/", views_key_adoption.dataset_key_adoption, name="dataset_key_adoption"),
  path("target-datasets/<int:pk>/generate-surrogate-key/", views_surrogate_keys.generate_bizcore_sk, name="generate_bizcore_sk"),
  path("semantic-catalog/calendars/", views_semantic.semantic_calendar_catalog, name="semantic_calendar_catalog"),
  path("semantic-catalog/calendars/new/", views_semantic.semantic_calendar_editor, name="semantic_calendar_create"),
  path("semantic-catalog/calendars/<int:pk>/", views_semantic.semantic_calendar_detail, name="semantic_calendar_detail"),
  path("semantic-catalog/calendars/<int:pk>/edit/", views_semantic.semantic_calendar_editor, name="semantic_calendar_edit"),
  path("semantic-catalog/calendars/<int:pk>/delete/", views_semantic.semantic_calendar_delete, name="semantic_calendar_delete"),
  path("semantic-catalog/dimensions/", views_semantic.semantic_dimension_catalog, name="semantic_dimension_catalog"),
  path("semantic-catalog/dimensions/new/", views_semantic.semantic_dimension_editor, name="semantic_dimension_create"),
  path("semantic-catalog/dimensions/<int:pk>/", views_semantic.semantic_dimension_detail, name="semantic_dimension_detail"),
  path("semantic-catalog/dimensions/<int:pk>/edit/", views_semantic.semantic_dimension_editor, name="semantic_dimension_edit"),
  path("semantic-catalog/dimensions/<int:pk>/delete/", views_semantic.semantic_dimension_delete, name="semantic_dimension_delete"),
  path("semantic-catalog/dimensions/<int:dimension_pk>/hierarchies/new/", views_semantic.semantic_hierarchy_editor, name="semantic_hierarchy_create"),
  path("semantic-catalog/dimensions/<int:dimension_pk>/hierarchies/<int:pk>/edit/", views_semantic.semantic_hierarchy_editor, name="semantic_hierarchy_edit"),
  path("semantic-catalog/hierarchies/<int:pk>/", views_semantic.semantic_hierarchy_detail, name="semantic_hierarchy_detail"),
  path("semantic-catalog/hierarchies/<int:pk>/delete/", views_semantic.semantic_hierarchy_delete, name="semantic_hierarchy_delete"),
  path("semantic-catalog/hierarchies/<int:pk>/levels/<int:level_pk>/edit/", views_semantic.semantic_hierarchy_edit_level, name="semantic_hierarchy_edit_level"),
  path("semantic-catalog/hierarchies/<int:pk>/levels/add/", views_semantic.semantic_hierarchy_add_level, name="semantic_hierarchy_add_level"),
  path("semantic-catalog/hierarchies/<int:pk>/levels/<int:level_pk>/action/", views_semantic.semantic_hierarchy_level_action, name="semantic_hierarchy_level_action"),
  path("semantic-catalog/domains/new/", views_semantic.semantic_domain_editor, name="semantic_domain_create"),
  path("semantic-catalog/domains/<int:pk>/edit/", views_semantic.semantic_domain_editor, name="semantic_domain_edit"),
  path("semantic-catalog/domains/<int:pk>/delete/", views_semantic.semantic_domain_delete, name="semantic_domain_delete"),
  path("semantic-catalog/models/new/", views_semantic.semantic_model_editor, name="semantic_model_create"),
  path("semantic-catalog/models/<int:pk>/edit/", views_semantic.semantic_model_editor, name="semantic_model_edit"),
  path("semantic-catalog/models/<int:pk>/delete/", views_semantic.semantic_model_delete, name="semantic_model_delete"),
  path("semantic-catalog/models/<int:pk>/", views_semantic.semantic_model_detail, name="semantic_model_detail"),
  path("semantic-catalog/models/<int:pk>/export-tmdl/", views_semantic.semantic_model_export_tmdl, name="semantic_model_export_tmdl"),
  path("semantic-catalog/models/<int:model_pk>/relationships/new/", views_semantic.semantic_relationship_editor, name="semantic_relationship_create"),
  path("semantic-catalog/models/<int:model_pk>/relationships/<int:pk>/", views_semantic.semantic_relationship_detail, name="semantic_relationship_detail"),
  path("semantic-catalog/models/<int:model_pk>/relationships/<int:pk>/edit/", views_semantic.semantic_relationship_editor, name="semantic_relationship_edit"),
  path("semantic-catalog/models/<int:model_pk>/relationships/<int:pk>/delete/", views_semantic.semantic_relationship_delete, name="semantic_relationship_delete"),
  path("semantic-catalog/models/<int:model_pk>/metrics/base/new/", views_semantic.semantic_base_metric_editor, name="semantic_base_metric_create"),
  path("semantic-catalog/models/<int:model_pk>/metrics/derived/new/", views_semantic.semantic_derived_metric_editor, name="semantic_derived_metric_create"),
  path("semantic-catalog/models/<int:model_pk>/metrics/<int:pk>/delete/", views_semantic.semantic_metric_delete, name="semantic_metric_delete"),
  path("semantic-catalog/models/<int:model_pk>/metrics/<int:pk>/", views_semantic.semantic_metric_detail, name="semantic_metric_detail"),
  path("semantic-catalog/models/<int:model_pk>/metrics/<int:pk>/edit/", views_semantic.semantic_base_metric_editor, name="semantic_base_metric_edit"),
  path("semantic-catalog/models/<int:model_pk>/metrics/<int:pk>/edit-derived/", views_semantic.semantic_derived_metric_metadata_editor, name="semantic_derived_metric_edit"),
  path("semantic-catalog/models/<int:model_pk>/metrics/<int:pk>/rollup/", views_semantic.semantic_metric_rollup_editor, name="semantic_metric_rollup"),
  path("semantic-catalog/models/<int:model_pk>/metrics/<int:pk>/rollup/<int:override_pk>/edit/", views_semantic.semantic_metric_rollup_editor, name="semantic_metric_rollup_edit"),
  path("semantic-catalog/models/<int:model_pk>/metrics/<int:pk>/rollup/<int:override_pk>/remove/", views_semantic.semantic_metric_rollup_remove, name="semantic_metric_rollup_remove"),
  path("semantic-catalog/models/<int:model_pk>/metrics/<int:pk>/references/<int:node_pk>/edit/", views_semantic.semantic_metric_reference_editor, name="semantic_metric_reference_edit"),
  path("semantic-catalog/models/<int:model_pk>/metrics/<int:pk>/references/<int:node_pk>/context/", views_semantic.semantic_metric_context_editor, name="semantic_metric_context_edit"),
  path("semantic-catalog/models/<int:model_pk>/metrics/<int:pk>/references/<int:node_pk>/time/", views_semantic.semantic_metric_time_editor, name="semantic_metric_time_edit"),
  path("semantic-catalog/models/<int:model_pk>/metrics/<int:pk>/references/<int:node_pk>/time/clear/", views_semantic.semantic_metric_time_clear, name="semantic_metric_time_clear"),
  path("architecture-catalog/", views_catalog.architecture_catalog, name="architecture_catalog"),
  path(
    "architecture-catalog/portfolio/",
    views_catalog.architecture_catalog_portfolio,
    name="architecture_catalog_portfolio",
  ),
  path(
    "architecture-catalog/source-systems/",
    views_catalog.architecture_catalog_source_systems,
    name="architecture_catalog_source_systems",
  ),
  path(
    "architecture-catalog/data-products/",
    views_catalog.architecture_catalog_data_products,
    name="architecture_catalog_data_products",
  ),
  path(
    "architecture-catalog/insights/",
    views_catalog.architecture_catalog_insights,
    name="architecture_catalog_insights",
  ),
  path(
    "architecture-catalog/map/",
    views_catalog.architecture_catalog_map,
    name="architecture_catalog_map",
  ),
  path(
    "architecture-catalog/<int:pk>/quality-review/",
    views_catalog.architecture_catalog_quality_review,
    name="architecture_catalog_quality_review",
  ),
  path(
    "architecture-catalog/<int:pk>/reference-integrity/",
    views_catalog.architecture_catalog_reference_integrity,
    name="architecture_catalog_reference_integrity",
  ),
  path("architecture-catalog/<int:pk>/",
    views_catalog.architecture_catalog_detail,
    name="architecture_catalog_detail",
  ),
  path(
    "environment-promotion/",
    views_promotion.environment_promotion,
    name="environment_promotion",
  ),
  path(
    "environment-promotion/release/create/",
    views_promotion.environment_promotion_release_create,
    name="environment_promotion_release_create",
  ),
  path(
    "environment-promotion/release/<str:release_id>/download/",
    views_promotion.environment_promotion_release_download,
    name="environment_promotion_release_download",
  ),
  path(
    "environment-promotion/target/check/",
    views_promotion.environment_promotion_target_check,
    name="environment_promotion_target_check",
  ),
  path(
    "environment-promotion/history/refresh/",
    views_promotion.environment_promotion_history_refresh,
    name="environment_promotion_history_refresh",
  ),
  path(
    "environment-promotion/plan/",
    views_promotion.environment_promotion_plan,
    name="environment_promotion_plan",
  ),
  path(
    "environment-promotion/approve-package/",
    views_promotion.environment_promotion_approve_package,
    name="environment_promotion_approve_package",
  ),
  path(
    "environment-promotion/package/check/",
    views_promotion.environment_promotion_package_check,
    name="environment_promotion_package_check",
  ),
  path(
    "environment-promotion/package/apply/",
    views_promotion.environment_promotion_package_apply,
    name="environment_promotion_package_apply",
  ),
  path(
    "environment-promotion/package/<str:target_environment>/<str:approval_id>/download/",
    views_promotion.environment_promotion_package_download,
    name="environment_promotion_package_download",
  ),
  path(
    "promotion-runner/health/",
    views_promotion_runner.promotion_runner_health,
    name="promotion_runner_health",
  ),
  path(
    "promotion-runner/snapshot/",
    views_promotion_runner.promotion_runner_snapshot,
    name="promotion_runner_snapshot",
  ),
  path(
    "promotion-runner/check/",
    views_promotion_runner.promotion_runner_check,
    name="promotion_runner_check",
  ),
  path(
    "promotion-runner/apply/",
    views_promotion_runner.promotion_runner_apply,
    name="promotion_runner_apply",
  ),
  path(
    "promotion-runner/history/",
    views_promotion_runner.promotion_runner_history,
    name="promotion_runner_history",
  ),
  path(
    "promotion-runner/history/<str:record_id>/",
    views_promotion_runner.promotion_runner_history_detail,
    name="promotion_runner_history_detail",
  ),
  path("architecture-control/", views.architecture_control, name="architecture_control"),
  path(
    "architecture-control/generation/plan/download/",
    views.architecture_control_generation_plan_download,
    name="architecture_control_generation_plan_download",
  ),
  path(
    "architecture-control/generation/review/download/",
    views.architecture_control_generation_review_download,
    name="architecture_control_generation_review_download",
  ),
  path(
    "architecture-control/generation/approve/",
    views.architecture_control_generation_approve,
    name="architecture_control_generation_approve",
  ),
  path(
    "architecture-control/generation/check/",
    views.architecture_control_generation_approval_check,
    name="architecture_control_generation_approval_check",
  ),
  path(
    "architecture-control/generation/apply/",
    views.architecture_control_generation_apply,
    name="architecture_control_generation_apply",
  ),
  path("architecture-control/report/", views.architecture_control_report, name="architecture_control_report"),
  path("architecture-control/report/download/", views.architecture_control_report_download, name="architecture_control_report_download"),
  path("architecture-control/approve/", views.architecture_control_approve, name="architecture_control_approve"),
  path("architecture-control/check/", views.architecture_control_approval_check, name="architecture_control_approval_check"),
  path("architecture-control/identity-review/", views.architecture_control_identity_review, name="architecture_control_identity_review"),
  path("architecture-control/reconcile/", views.architecture_control_reconcile, name="architecture_control_reconcile"),
  path("architecture-control/initial-load/", views.architecture_control_initial_load, name="architecture_control_initial_load"),
  path("architecture-control/execute/", views.architecture_control_execute, name="architecture_control_execute"),
  path("architecture-control/consumer-keys/", views_consumer_key_provisioning.architecture_control_consumer_keys,
       name="architecture_control_consumer_keys"),
  path(
    "architecture-control/executions/delete-old/",
    views.architecture_execution_record_delete_old,
    name="architecture_execution_record_delete_old",
  ),
  path(
    "architecture-control/executions/<str:execution_id>/",
    views.architecture_execution_record_detail,
    name="architecture_execution_record_detail",
  ),
  path(
    "architecture-control/executions/<str:execution_id>/download/",
    views.architecture_execution_record_download,
    name="architecture_execution_record_download",
  ),
]

# Custom import endpoints (UI-Buttons → HTMX POST)
ds_seg = path_segment_for(SourceDataset)
sys_seg = path_segment_for(System)

urlpatterns += [
  path(f"{ds_seg}/<int:pk>/import/", views.import_dataset_metadata, name="sourcedataset_import_metadata"),
  path(f"{sys_seg}/<int:pk>/import/", views.import_system_metadata, name="sourcesystem_import_metadata"),
]

# ------------------------------------------------------------
# Debug: log models on startup
# ------------------------------------------------------------
# print(
#   f"[elevata] Registered CRUD routes for: "
#   + ", ".join([m.__name__ for m in models_sorted])
# )

# --------------------------------------------------------------------
# Scoped Views for Source and Target Metadata (auto-generated patterns)
# --------------------------------------------------------------------

scoped_views = {
  "targetdataset/<int:parent_pk>/inputs/": (TargetDatasetInputScopedView, "targetdatasetinput"),
  "targetdataset/<int:parent_pk>/columns/": (TargetColumnScopedView, "targetcolumn"),
  "targetdataset/<int:parent_pk>/references/": (TargetDatasetReferenceScopedView, "targetdatasetreference"),
  "targetdatasetreference/<int:parent_pk>/components/": (TargetDatasetReferenceComponentScopedView, "targetdatasetreferencecomponent"),
  "targetcolumn/<int:parent_pk>/inputs/": (TargetColumnInputScopedView, "targetcolumninput"),
  "targetdataset/<int:parent_pk>/ownerships/": (TargetDatasetOwnershipScopedView, "targetdatasetownership"),
  "sourcesystem/<int:parent_pk>/datasets/": (SourceSystemDatasetScopedView, "sourcedataset"),
  "sourcedataset/<int:parent_pk>/columns/": (SourceDatasetColumnScopedView, "sourcecolumn"),
  "sourcedatasetgroup/<int:parent_pk>/memberships/": (SourceDatasetGroupMembershipScopedView, "sourcedatasetgroupmembership"),
  "sourcedataset/<int:parent_pk>/ownerships/": (SourceDatasetOwnershipScopedView, "sourcedatasetownership"),
  "sourcedataset/<int:parent_pk>/increment-policies/": (SourceDatasetIncrementPolicyScopedView, "sourcedatasetincrementpolicy"),
  "targetdataset/<int:parent_pk>/joins/": (TargetDatasetJoinScopedView, "targetdatasetjoin"),
  "targetdatasetjoin/<int:parent_pk>/predicates/": (TargetDatasetJoinPredicateScopedView, "targetdatasetjoinpredicate"),
  # Query models (scoped CRUD)
  "targetdataset/<int:parent_pk>/query/nodes/": (QueryNodeScopedView, "querynode"),
  "querynode/<int:parent_pk>/select/": (QuerySelectNodeScopedView, "queryselectnode"),
  "querynode/<int:parent_pk>/aggregate/": (QueryAggregateNodeScopedView, "queryaggregatenode"),
  "queryaggregatenode/<int:parent_pk>/group-keys/": (QueryAggregateGroupKeyScopedView, "queryaggregategroupkey"),
  "queryaggregatenode/<int:parent_pk>/measures/": (QueryAggregateMeasureScopedView, "queryaggregatemeasure"),
  "targetdataset/<int:parent_pk>/query/order-bys/": (OrderByExpressionScopedView, "orderbyexpression"),
  "orderbyexpression/<int:parent_pk>/items/": (OrderByItemScopedView, "orderbyitem"),
  "querynode/<int:parent_pk>/union/": (QueryUnionNodeScopedView, "queryunionnode"),
  "queryunionnode/<int:parent_pk>/output-columns/": (QueryUnionOutputColumnScopedView, "queryunionoutputcolumn"),
  "queryunionnode/<int:parent_pk>/branches/": (QueryUnionBranchScopedView, "queryunionbranch"),
  "queryunionbranch/<int:parent_pk>/mappings/": (QueryUnionBranchMappingScopedView, "queryunionbranchmapping"),
  "querynode/<int:parent_pk>/window/": (QueryWindowNodeScopedView, "querywindownode"),
  "querywindownode/<int:parent_pk>/columns/": (QueryWindowColumnScopedView, "querywindowcolumn"),
  "querywindowcolumn/<int:parent_pk>/args/": (QueryWindowColumnArgScopedView, "querywindowcolumnarg"),
  "targetdataset/<int:parent_pk>/query/partition-bys/": (PartitionByExpressionScopedView, "partitionbyexpression"),
  "partitionbyexpression/<int:parent_pk>/items/": (PartitionByItemScopedView, "partitionbyitem"),
}

for base_path, (view, prefix) in scoped_views.items():
  urlpatterns += [
    # List of child objects for a certain parent
    path(base_path, view.as_view(action="list"), name=f"{prefix}_list"),
    # Inline-"Add Row": get form row
    path(base_path + "row-new/", view.as_view(action="row_new"), name=f"{prefix}_row_new"),
    # Inline-"Save New Row": send form
    path(base_path + "row-create/", view.as_view(action="row_create"), name=f"{prefix}_row_create"),
    # Inline edit of existing row
    path(base_path + "<int:pk>/row-edit/", view.as_view(action="row_edit"), name=f"{prefix}_row_edit"),
    # Inline delete of existing row
    path(base_path + "<int:pk>/row-delete/", view.as_view(action="row_delete"), name=f"{prefix}_row_delete"),
    # Toggle (boolean switches)
    path(base_path + "<int:pk>/row-toggle/", view.as_view(action="row_toggle"), name=f"{prefix}_row_toggle"),
    path(base_path + "<int:pk>/row/", view.as_view(action="row"), name=f"{prefix}_row")
  ]

# Previews and comfort functions
urlpatterns += [
  path("target-datasets/<int:pk>/sql-preview/", views.targetdataset_sql_preview, name="targetdataset_sql_preview"),
  path("target-datasets/<int:pk>/sql/merge/", views.targetdataset_merge_sql_preview, name="targetdataset_merge_sql_preview"),
  path("target-datasets/<int:pk>/sql/delete/", views.targetdataset_delete_sql_preview, name="targetdataset_delete_sql_preview"),
  path("target-datasets/<int:pk>/lineage/", views.targetdataset_lineage, name="targetdataset_lineage"),
  path("target-datasets/<int:pk>/architecture-review/", views.targetdataset_architecture_review, name="targetdataset_architecture_review"),
  path("target-datasets/<int:pk>/architecture-review/report/", views.targetdataset_architecture_report, name="targetdataset_architecture_report"),
  path("target-datasets/<int:pk>/architecture-review/report/download/", views.targetdataset_architecture_report_download, name="targetdataset_architecture_report_download"),
  path("target-datasets/<int:pk>/architecture-review/approve/", views.targetdataset_architecture_approve, name="targetdataset_architecture_approve"),
  path("target-datasets/<int:pk>/architecture-review/check/", views.targetdataset_architecture_approval_check, name="targetdataset_architecture_approval_check"),
  path("target-datasets/<int:pk>/query-builder/", views.targetdataset_query_builder, name="targetdataset_query_builder"),
  path("target-datasets/<int:pk>/query-builder/create-root/", views.targetdataset_create_query_root, name="targetdataset_create_query_root"),
  path("metadata/target-datasets/<int:pk>/query/reset-root/", views.targetdataset_reset_query_root, name="targetdataset_reset_query_root"),
  path("metadata/target-datasets/<int:pk>/query/add-window/", views.targetdataset_add_window_node, name="targetdataset_add_window_node"),
  path("metadata/target-datasets/<int:pk>/query/add-aggregate/", views.targetdataset_add_aggregate_node, name="targetdataset_add_aggregate_node"),
  path("metadata/target-datasets/<int:pk>/query/add-union/", views.targetdataset_add_union_node, name="targetdataset_add_union_node"),
  path("metadata/target-datasets/<int:pk>/query/add-filter/", views.targetdataset_add_filter_node, name="targetdataset_add_filter_node"),
  path("metadata/target-datasets/<int:pk>/query/move-step/", views.targetdataset_move_query_node, name="targetdataset_move_query_node"),
  path("metadata/target-datasets/<int:pk>/query/remove-step/", views.targetdataset_remove_query_node, name="targetdataset_remove_query_node"),
  path("metadata/query-filter/<int:pk>/edit/", views.queryfilter_edit, name="queryfilter_edit"),
  path("metadata/queryunionnode/<int:parent_pk>/output-columns/copy-schema/", views.queryunion_copy_output_schema_from_branch, name="queryunionoutputcolumn_copy_schema"),
  path("metadata/queryunionnode/<int:parent_pk>/validate/", views.queryunion_validate, name="queryunion_validate"),
  path("metadata/queryunionnode/<int:parent_pk>/set-head/", views.queryunion_set_as_head, name="queryunion_set_as_head"),
  path("metadata/queryunion/<int:pk>/reconciliation/", views.queryunion_reconciliation, name="queryunion_reconciliation"),
  path("metadata/queryunionbranch/<int:parent_pk>/mappings/apply-safe/", views.queryunionbranch_apply_safe_matches, name="queryunionbranch_apply_safe_matches"),
  path("metadata/queryunionbranch/<int:parent_pk>/mappings/auto-map/", views.queryunionbranch_automap_by_name, name="queryunionbranch_automap_by_name"),
  path("target-datasets/<int:pk>/query-contract/", views.targetdataset_query_contract_view, name="targetdataset_query_contract"),
  path("target-datasets/<int:pk>/query-tree/", views.targetdataset_query_tree_view, name="targetdataset_query_tree"),
  path("api/target-datasets/<int:pk>/query-contract/", views.targetdataset_query_contract_json, name="api_targetdataset_query_contract"),
  path("api/target-datasets/<int:pk>/rename/", views_inline_api.targetdataset_rename, name="api_targetdataset_rename"),
  path("api/target-columns/<int:pk>/rename/", views_inline_api.targetcolumn_rename, name="api_targetcolumn_rename"),
  path("targetdataset/<int:parent_pk>/references/<int:pk>/detail/", TargetDatasetReferenceScopedView.as_view(action="detail"), name="targetdatasetreference_detail_scoped"),
]
