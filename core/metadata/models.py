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

import os
import hashlib
import json
import logging
import uuid
from django.db import transaction
from django.db.models import Max, Q
from django.core.exceptions import ValidationError
from django.conf import settings
from django.db import models
from django.utils import timezone
from crum import get_current_user
from generic import display_key
from metadata.generation import naming
from metadata.rendering.builder import build_surrogate_fk_expression

from metadata.constants import (
  TYPE_CHOICES, INGEST_CHOICES, INCREMENT_INTERVAL_CHOICES, DATATYPE_CHOICES, SYSTEM_COLUMN_ROLE_CHOICES,
  MATERIALIZATION_CHOICES, RELATIONSHIP_TYPE_CHOICES, PII_LEVEL_CHOICES, TARGET_DATASET_INPUT_ROLE_CHOICES,
  ACCESS_INTENT_CHOICES, ROLE_CHOICES, SENSITIVITY_CHOICES, ENVIRONMENT_CHOICES, LINEAGE_ORIGIN_CHOICES,
  TARGET_COMBINATION_MODE_CHOICES, BIZ_ENTITY_ROLE_CHOICES, INCREMENTAL_STRATEGY_CHOICES, JOIN_TYPE_CHOICES, 
  OPERATOR_CHOICES, AGGREGATE_MODE_CHOICES, ORDER_BY_DIR_CHOICES, NULLS_PLACEMENT_CHOICES, WINDOW_FUNCTION_CHOICES,
  WINDOW_FRAME_TYPE_CHOICES, WINDOW_FRAME_START_CHOICES, WINDOW_FRAME_END_CHOICES, WINDOW_ARG_TYPE_CHOICES,
  GRAIN_STATUS_CHOICES, GRAIN_PROVENANCE_CHOICES,
  SEMANTIC_METRIC_TYPE_CHOICES, SEMANTIC_AGGREGATION_CHOICES,
  SEMANTIC_ROLLUP_STRATEGY_CHOICES, SEMANTIC_EXPRESSION_NODE_TYPE_CHOICES,
  SEMANTIC_CONTEXT_STATE_CHOICES, SEMANTIC_TIME_RANGE_CHOICES, SEMANTIC_TIME_SHIFT_CHOICES,
  CALENDAR_RANGE_MODE_CHOICES, CALENDAR_RETENTION_CHOICES,
  CALENDAR_HIERARCHY_KIND_CHOICES, CALENDAR_PERIOD_CHOICES)
from metadata.generation.validators import SHORT_NAME_VALIDATOR


class QueryNodeType(models.TextChoices):
  SELECT = "select", "Select"
  AGGREGATE = "aggregate", "Aggregate"
  UNION = "union", "Union"
  WINDOW = "window", "Window"
  FILTER = "filter", "Filter"


class AggregateFunction(models.TextChoices):
  SUM = "SUM", "SUM"
  COUNT = "COUNT", "COUNT"
  MIN = "MIN", "MIN"
  MAX = "MAX", "MAX"
  AVG = "AVG", "AVG"
  STRING_AGG = "STRING_AGG", "STRING_AGG"


class UnionMode(models.TextChoices):
  UNION = "union", "UNION"
  UNION_ALL = "union_all", "UNION ALL"


class AuditFields(models.Model):
  created_at = models.DateTimeField(auto_now_add=True, db_index=True)
  updated_at = models.DateTimeField(auto_now=True, db_index=True)
  created_by = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, editable=False,
    on_delete=models.SET_NULL, related_name="+")
  updated_by = models.ForeignKey(settings.AUTH_USER_MODEL, null=True, blank=True, editable=False,
    on_delete=models.SET_NULL, related_name="+")

  class Meta:
      abstract = True

  def save(self, *args, **kwargs):
    user = get_current_user()
    if user and getattr(user, "is_authenticated", False):
      # created_by only set once during creation
      if not self.pk and not self.created_by:
        self.created_by = user
      self.updated_by = user
    super().save(*args, **kwargs)

logger = logging.getLogger(__name__)

# -------------------------------------------------------------------
# PartialLoad
# -------------------------------------------------------------------
class PartialLoad(AuditFields):
  name = models.CharField(max_length=10, validators=[SHORT_NAME_VALIDATOR], unique=True,
    help_text=(
      "Short code for this named execution scope. Used as the Partial Load name "
      "in execution manifests and scheduler integrations. The name 'full' is reserved "
      "for the implicit full execution scope."
    )
  )
  description = models.CharField(max_length=255, blank=True, null=True,
    help_text="Optional description of the purpose of this Partial Load execution scope."
  )

  class Meta:
    db_table = "partial_load"
    ordering = ["name"]
    verbose_name_plural = "Partial Loads"

  def __str__(self):
    return self.name

# -------------------------------------------------------------------
# Team
# -------------------------------------------------------------------
class Team(AuditFields):
  name = models.CharField(max_length=30, unique=True,
    help_text="Name of the team, eg. Sales, Finance, ..."
  )
  description = models.CharField(max_length=255, blank=True, null=True,
    help_text="Optional description of the team."
  )

  class Meta:
    db_table = "team"
    ordering = ["name"]
    verbose_name_plural = "Teams"

  def __str__(self):
    return self.name

# -------------------------------------------------------------------
# Person
# -------------------------------------------------------------------
class Person(AuditFields):
  email = models.EmailField(unique=True,
    help_text="Email address. Used as the unique identifier of this person."
  )
  name = models.CharField(max_length=200,
    help_text="Full name of the person."
  )
  team = models.ManyToManyField(Team, blank=True, related_name="persons", db_table="team_person",
    help_text="The team(s) the person is assigned to."
  )

  class Meta:
    db_table = "person"
    ordering = ["email"]
    verbose_name_plural = "People"

  def __str__(self):
    return self.email

# -------------------------------------------------------------------
# System
# -------------------------------------------------------------------
class System(AuditFields):
  short_name = models.CharField(max_length=10, validators=[SHORT_NAME_VALIDATOR], unique=True,
    help_text=(
      "Stable modeled system identifier used for metadata relationships and "
      "runtime profile binding. eg. 'sap', 'nav', 'crm', 'ga4', 'dwhdev', 'dwhprod'."
    ),
  )
  name = models.CharField(max_length=50,
    help_text="Identifying name of the system. Does not have technical consequences.",
  )
  description = models.CharField(max_length=255, blank=True, null=True,
    help_text="Business description / semantic meaning of the system.",
  )
  type = models.CharField(max_length=20, choices=TYPE_CHOICES,
    help_text="System type / backend technology. Used for import and adapter logic.",
  )
  target_short_name = models.CharField(max_length=10, validators=[SHORT_NAME_VALIDATOR],
    help_text=(
      "Stable business prefix for stage/rawcore naming (e.g. 'sap', 'crm', 'fi'). "
      "Primarily relevant for source-driven layers."
    ),
  )
  is_source = models.BooleanField(default=True,
    help_text="If checked, this system acts as a source (has datasets, ingestion, etc.).",
  )
  is_target = models.BooleanField(default=False,
    help_text="If checked, this system acts as a target platform (warehouse/lakehouse/etc.).",
  )
  include_ingest = models.CharField(max_length=20, choices=INGEST_CHOICES, default="none",
    help_text=(
      "How/if this system participates in ingestion pipelines. "
      "Only relevant if is_source=True."
    ),
  )
  generate_raw_tables = models.BooleanField(default=False, 
    help_text=(
      "Default policy: create raw landing tables (TargetDatasets in schema 'raw') "
      "for all SourceDatasets in this system. Only relevant if is_source=True."
    ),
  )
  active = models.BooleanField(default=True,
    help_text="System is still considered a live data source / target.",
  )
  retired_at = models.DateTimeField(blank=True, null=True,
    help_text="Automatically set when active is unchecked.",
  )

  class Meta:
    db_table = "system"
    ordering = ["short_name"]
    verbose_name_plural = "Systems"

  def __str__(self):
    return self.short_name

  def save(self, *args, **kwargs):
    # Automatically set retired_at when a row becomes inactive
    if not self.active and self.retired_at is None:
      self.retired_at = timezone.now()
    elif self.active:
      self.retired_at = None
    super().save(*args, **kwargs)


# -------------------------------------------------------------------
# SourceDataset
# -------------------------------------------------------------------
class SourceDataset(AuditFields):
  source_system = models.ForeignKey(System, on_delete=models.CASCADE, related_name="source_datasets",
    help_text="The system this dataset comes from (must have is_source=True).",
    limit_choices_to={"is_source": True},
  )
  schema_name = models.CharField(max_length=50, blank=True, null=True,
    help_text="The schema name this dataset resides on. Can be left empty if it is a default schema (eg. dbo in SQLServer)."
  )
  source_dataset_name = models.CharField(max_length=100,
    help_text="Original name of the source dataset."
  )
  description = models.CharField(max_length=255, blank=True, null=True,
    help_text="Optional description of the business content in this dataset."
  )
  integrate = models.BooleanField(default=True,
    help_text=(
      "Controls whether this source dataset is in scope for integration into the target platform "
      "(stage/rawcore/bizcore/etc.). "
      "Uncheck if the dataset is documented here but not yet ready or intentionally excluded "
      "from automated target generation."
    )
  )
  portable_static_filter = models.JSONField(blank=True, null=True, editable=False,
    help_text=(
      "Filter applied to every extraction from this source dataset. "
      "It can reference columns of this SourceDataset."
    ),
  )
  incremental = models.BooleanField(default=False,
    help_text=(
      "If checked, an incremental load strategy will be applied. "
      "In this case, appropriate increment parameters have to be provided."
    )
  )
  portable_increment_filter = models.JSONField(blank=True, null=True, editable=False,
    help_text=(
      "Filter that defines which rows are included in incremental extraction. "
      "It can reference columns of this SourceDataset and the Delta cutoff runtime value."
    ),
  )
  manual_model = models.BooleanField(default=False,
    help_text="If checked: dataset is manually maintained, not fully auto-generated."
  )
  distinct_select = models.BooleanField(default=False,
    help_text="If checked: SELECT DISTINCT is enforced during generation."
  )
  owner = models.ManyToManyField("Person", blank=True, through="SourceDatasetOwnership", related_name="source_datasets",
    help_text="Declared business / technical owners with roles."
  )
  generate_raw_table = models.BooleanField(default=None, null=True,
    help_text=(
      "If Unknown: inherit the setting on SourceSystem level. "
      "If Yes: force creation of a raw landing TargetDataset for this SourceDataset. "
      "If No: suppress creation of a raw landing TargetDataset."
    )
  )
  ingestion_config = models.JSONField(blank=True, null=True,
    help_text=(
      "Optional config for ingestion from non-relational sources (REST, files, etc.). "
      "This is a contracted JSON structure interpreted by ingestion connectors. "
      "Examples: endpoint path, query template/params, pagination strategy, "
      "record JSON path, archive policy."
    )
  )
  active = models.BooleanField(default=True, 
    help_text=(
      "Indicates whether this dataset is still considered an active source in the originating system. "
      "If unchecked, the dataset is treated as retired (no new loads expected) but it remains "
      "in metadata for lineage, audit, and historical reference."
    )
  )
  retired_at = models.DateTimeField(blank=True, null=True,
    help_text="Auto-set when active is unchecked. Used for lineage and audit."
  )

  class Meta:
    db_table = "source_dataset"
    constraints = [
      models.UniqueConstraint(
        fields=["source_system", "schema_name", "source_dataset_name"],
        name="unique_source_dataset"
      )
    ]
    ordering = ["source_system", "schema_name", "source_dataset_name"]
    verbose_name_plural = "Source Datasets"

  def __str__(self):
    return f"({self.source_system}) {display_key(self.schema_name, self.source_dataset_name)}"

  def clean(self):
    """Normalize persisted portable source predicates without resolving runtime values."""
    super().clean()

    from metadata.rendering.portable_expression import normalize_predicate_contract

    if self.portable_static_filter:
      self.portable_static_filter = normalize_predicate_contract(
        self.portable_static_filter,
      )
    if self.portable_increment_filter:
      self.portable_increment_filter = normalize_predicate_contract(
        self.portable_increment_filter,
        allowed_runtime_values=("delta_cutoff",),
      )

  def save(self, *args, **kwargs):
    # Automatically set retired_at when a row becomes inactive
    if not self.active and self.retired_at is None:
      self.retired_at = timezone.now()
    elif self.active:
      # If reactivated, clear retired_at
      self.retired_at = None
    super().save(*args, **kwargs)

  @property
  def missing_increment_policies(self) -> list[str]:
    """
    Return a list of environments that are considered missing.
    Currently this is only meaningful if *no* active policy exists at all.
    """
    if not getattr(self, "incremental", False):
      return []

    portable_filter = self.portable_increment_filter
    if not portable_filter:
      return []

    from metadata.rendering.portable_expression import expression_runtime_value_names
    uses_delta_cutoff = "delta_cutoff" in expression_runtime_value_names(
      portable_filter,
      allowed_runtime_values=("delta_cutoff",),
    )
    if not uses_delta_cutoff:
      return []

    active_envs = list(
      self.increment_policies
        .filter(active=True)
        .values_list("environment", flat=True)
    )

    # If nothing is defined at all, this is a problem → surface all envs as missing
    if not active_envs:
      return [e[0] for e in ENVIRONMENT_CHOICES]

    # Otherwise: no "missing" by default (non-strict semantics)
    return []

  @property
  def has_no_missing_increment_policies(self) -> bool:
    """
    True if incremental is either not relevant
    or at least one active increment policy exists.
    """
    if not getattr(self, "incremental", False):
      return True

    portable_filter = self.portable_increment_filter
    if not portable_filter:
      return True

    from metadata.rendering.portable_expression import expression_runtime_value_names
    uses_delta_cutoff = "delta_cutoff" in expression_runtime_value_names(
      portable_filter,
      allowed_runtime_values=("delta_cutoff",),
    )
    if not uses_delta_cutoff:
      return True

    return self.increment_policies.filter(active=True).exists()

  @property
  def has_missing_increment_policies(self) -> bool:
    return not self.has_no_missing_increment_policies


  @property
  def has_portable_static_filter(self) -> bool:
    """Return whether a portable static source filter is defined."""
    return self.portable_static_filter is not None

  @property
  def has_portable_increment_filter(self) -> bool:
    """Return whether a portable incremental source filter is defined."""
    return self.portable_increment_filter is not None

  @property
  def portable_static_filter_display(self) -> str:
    """Return a concise user-facing representation of the portable static filter."""
    if not self.portable_static_filter:
      return ""
    from metadata.rendering.portable_expression import format_expression_contract
    return format_expression_contract(self.portable_static_filter)

  @property
  def portable_increment_filter_display(self) -> str:
    """Return a concise user-facing representation of the portable increment filter."""
    if not self.portable_increment_filter:
      return ""
    from metadata.rendering.portable_expression import format_expression_contract
    return format_expression_contract(
      self.portable_increment_filter,
      allowed_runtime_values=("delta_cutoff",),
    )


# -------------------------------------------------------------------
# SourceDatasetIncrementPolicy
# -------------------------------------------------------------------
class SourceDatasetIncrementPolicy(AuditFields):
  source_dataset = models.ForeignKey(SourceDataset, on_delete=models.CASCADE, related_name="increment_policies",
    help_text="The dataset this policy applies to."
  )
  environment = models.CharField(max_length=20, choices=ENVIRONMENT_CHOICES,
    help_text="Environment this policy applies to (e.g. dev, test, prod)."
  )
  increment_interval_length = models.PositiveIntegerField(
    help_text="How far to look back from 'now' for incremental loads in this environment."
  )
  increment_interval_unit = models.CharField(max_length=10, choices=INCREMENT_INTERVAL_CHOICES,
    help_text="Unit for the increment interval length."
  )
  active = models.BooleanField(default=True,
    help_text="If multiple rows exist (history), which one is currently active."
  )

  class Meta:
    db_table = "source_dataset_increment_policy"
    constraints = [
      models.UniqueConstraint(
        fields=["source_dataset", "environment"],
        condition=Q(active=True),
        name="unique_active_increment_policy_per_env",
      )
    ]
    ordering = ["source_dataset", "environment"]

  def __str__(self):
    return f"{self.source_dataset} [{self.environment}] {self.increment_interval_length} {self.increment_interval_unit} back"
  
# -------------------------------------------------------------------
# SourceDatasetGroup
# -------------------------------------------------------------------
class SourceDatasetGroup(AuditFields):
  target_short_name = models.CharField(max_length=10, validators=[SHORT_NAME_VALIDATOR],
    help_text=(
      "Short code used to derive the unified target table prefix. "
      "eg. sap for grouping sap1 and sap2."
    )
  )
  unified_source_dataset_name = models.CharField(max_length=128,
    help_text="Unified name of the source object. May be one of the source datasets which participate in this group."
  )
  description = models.CharField(max_length=255, blank=True, null=True,
    help_text="Optional description why the group was established." 
  )
  owner = models.ManyToManyField(Person, blank=True, related_name="source_dataset_groups",
    help_text="Optional governance owner definition. May be used as default owner for generated TargetDatasets."
  )

  class Meta:
    db_table = "source_dataset_group"
    constraints = [
      models.UniqueConstraint(
        fields=["target_short_name", "unified_source_dataset_name"],
        name="unique_source_dataset_group",
      )
    ]
    ordering = ["target_short_name", "unified_source_dataset_name"]
    verbose_name_plural = "Source Dataset Groups"

  def __str__(self):
    return f"{self.target_short_name}_{self.unified_source_dataset_name}"

# -------------------------------------------------------------------
# SourceDatasetGroupMembership
# -------------------------------------------------------------------
class SourceDatasetGroupMembership(AuditFields):
  group = models.ForeignKey(SourceDatasetGroup, on_delete=models.CASCADE, related_name="memberships",
    help_text="The source dataset group. Only necessary to store if more than one source datasets should be grouped together."
  )
  source_dataset = models.ForeignKey(SourceDataset, on_delete=models.CASCADE, related_name="dataset_groups",
    help_text="The dataset to be assigned to the group."
  )
  is_primary_system = models.BooleanField(default=False,
    help_text="If checked, this dataset is considered the 'golden' / leading source for this group."
  )
  source_identity_id = models.CharField(max_length=30, blank=True, null=True,
    help_text=(
      "Optional identifier used to distinguish rows when multiple source "
      "datasets are grouped (e.g. 'aw1', 'aw2'). "
      "If set, it can be used as additional business key component or "
      "as tie-breaker in incremental logic."
    ),
  )
  source_identity_ordinal = models.PositiveIntegerField(blank=True, null=True,
    help_text=(
      "Optional priority score for this source within the group. "
      "Lower values mean higher priority. "
      "If not set, the default order uses is_primary_system and identity id."
    ),
  )

  class Meta:
    db_table = "source_dataset_group_membership"
    constraints = [models.UniqueConstraint(fields=["group", "source_dataset"], name="unique_group_membership")]
    ordering = ["-is_primary_system", "group", "source_dataset"] # - means descending

# -------------------------------------------------------------------
# SourceDatasetOwnership
# -------------------------------------------------------------------
class SourceDatasetOwnership(AuditFields):
  source_dataset = models.ForeignKey("SourceDataset", on_delete=models.CASCADE, related_name="source_dataset_ownerships",
    help_text="The dataset for which an owner is declared."
  )
  person = models.ForeignKey("Person", on_delete=models.PROTECT, related_name="source_dataset_ownerships",
    help_text="The person who is declared as owner of the dataset."
  )
  role = models.CharField(max_length=20, choices=ROLE_CHOICES,
    help_text="The role which the person has on the dataset."
  )
  is_primary_owner = models.BooleanField(default=False,
    help_text="If checked, this is the primary ownership."
  )
  since = models.DateField(blank=True, null=True,
    help_text="The date from which the ownership will start."
  )
  until = models.DateField(blank=True, null=True,
    help_text="The date on which the ownership will end."
  )
  remark = models.CharField(max_length=255, blank=True, null=True,
    help_text="Optional remarks concerning the ownership."
  )

  class Meta:
    db_table = "source_dataset_ownership"
    constraints = [models.UniqueConstraint(fields=["source_dataset", "person", "role"], name="unique_source_dataset_ownership")]
    ordering = ["-is_primary_owner", "source_dataset", "role", "since"]

  def __str__(self):
    return f"{self.source_dataset} · {self.person} ({self.role})"

# -------------------------------------------------------------------
# SourceColumn
# -------------------------------------------------------------------
class SourceColumn(AuditFields): 
  source_dataset = models.ForeignKey(SourceDataset, on_delete=models.CASCADE, related_name="source_columns",
    help_text="The dataset this column belongs to."
  )
  source_column_name = models.CharField(max_length=100,
    help_text="Original source column name, eg. 'MANDT', 'VBELN'."
  )
  ordinal_position = models.PositiveIntegerField(
    help_text="Column order within the dataset."
  )
  source_datatype_raw = models.CharField(max_length=100, blank=True, null=True,
    help_text=(
      "Raw source datatype as reported by the source introspection (lossless). "
      "Example: 'bit', 'nvarchar(max)', 'decimal(18,2)'."
    )
  )
  datatype = models.CharField(max_length=20, choices=DATATYPE_CHOICES,
    help_text="Logical / normalized datatype."
  )
  max_length = models.PositiveIntegerField(blank=True, null=True,
    help_text="How many characters the field may have."
  )
  decimal_precision = models.PositiveIntegerField(blank=True, null=True,
    help_text="If datatype decimal, the decimal precision of the column."
  )
  decimal_scale = models.PositiveIntegerField(blank=True, null=True,
    help_text="If datatype decimal, the number of decimal places of the column."
  )
  nullable = models.BooleanField(default=True,
    help_text="If checked, this column can be NULL in the source dataset."
  )
  primary_key_column = models.BooleanField(default=False,
    help_text="If checked, this column is part of the natural/business key (not the surrogate key)."
  )
  referenced_source_dataset_name = models.CharField(max_length=100, blank=True, null=True,
    help_text=(
      "Name of the upstream source object this column refers to "
      "(e.g. table 'customer_master', API 'GET /customers'). "
      "Serves for information purposes, does not necessarily have "
      "to be integrated/modeled as a SourceDataset. "
      "Used for lineage suggestions and probable future FK generation."
    )
  )
  json_path = models.CharField(max_length=512, null=True, blank=True,
    help_text="Optional JSON path for semi-structured sources (REST/files), e.g. $.customer.id",
  )
  description = models.CharField(max_length=255, blank=True, null=True,
    help_text="Business description / semantic meaning of the column."
  )
  integrate = models.BooleanField(default=False,
    help_text= (
      "Controls whether this source column is in scope for integration into the target model. "
      "Uncheck, if the column is not (yet) chosen for integration."
    )
  )
  pii_level = models.CharField(max_length=30, choices=PII_LEVEL_CHOICES, default="none",
    help_text="PII classification of this column, if applicable."
  )
  remark = models.CharField(max_length=255, blank=True, null=True,
    help_text="Free-form notes."
  )

  class Meta:
    db_table = "source_column"
    constraints = [models.UniqueConstraint(fields=["source_dataset", "source_column_name"], name="unique_source_column"),
                   models.UniqueConstraint(fields=["source_dataset", "ordinal_position"], name="unique_source_column_position")]
    ordering = ["source_dataset", "ordinal_position"]
    verbose_name_plural = "Source Columns"

  def __str__(self):
    return display_key(self.source_dataset, self.source_column_name)
  
# -------------------------------------------------------------------
# TargetSchema
# -------------------------------------------------------------------
class TargetSchema(AuditFields):
  short_name = models.CharField(max_length=10, validators=[SHORT_NAME_VALIDATOR], unique=True,
    help_text=(
      "Logical layer identifier. Examples: 'raw', 'stage', 'rawcore', 'bizcore', 'serving'. "
      "Defines architectural intent and default behavior."
    )
  )
  display_name = models.CharField(max_length=50, 
    help_text="Human-readable name, e.g. 'Business Core', 'Serving Layer'."
  )
  description = models.CharField(max_length=255, blank=True, null=True,
    help_text="Purpose of this layer and what transformations are allowed here."
  )
  schema_name = models.CharField(max_length=10, validators=[SHORT_NAME_VALIDATOR],
    help_text= (
      "Physical schema / namespace on the destination platform. "
      "Defaults to short_name, but can differ if platform naming conventions require it."
    )
  )
  physical_prefix = models.CharField(max_length=10, validators=[SHORT_NAME_VALIDATOR], blank=True, null=True,
    help_text=(
      "Optional physical naming prefix for datasets in this schema, "
      "eg. 'raw', 'stg', 'rc'. Will be prepended like '<prefix>_<sys>_<obj>'. "
      "If empty, no prefix will be added."
    )
  )
  generate_layer = models.BooleanField(
    default=True,
    help_text=(
      "If checked, datasets for this layer are generated automatically "
      "from source metadata (e.g. raw, stage, rawcore). "
      "Uncheck for curated layers (e.g. bizcore, serving)."
    )
  )
  is_user_visible = models.BooleanField(default=True, 
    help_text=(
      "Whether end users can actively model new datasets in this layer. "
      "If unchecked, this layer is internal/technical and hidden in normal UIs."
    )
  )
  # Default technical behavior for datasets in this schema
  default_materialization_type = models.CharField(max_length=30, choices=MATERIALIZATION_CHOICES, default="table",
    help_text="Default materialization strategy for datasets in this layer."
  )
  default_historize = models.BooleanField(default=False, 
    help_text="Default historize value assigned when a dataset is created in this layer."
  )
  incremental_strategy_default = models.CharField(max_length=20, choices=INCREMENTAL_STRATEGY_CHOICES, default="full",
    help_text=(
      "Default incremental loading strategy for datasets in this schema "
      "when the source is incremental. For non-incremental sources, "
      "a full refresh is always used."
    ),
  )
  # Governance defaults
  sensitivity_default = models.CharField(max_length=30, choices=SENSITIVITY_CHOICES, default="public",
    help_text="Default sensitivity classification for datasets in this schema (e.g. public, confidential)."
  )
  access_intent_default = models.CharField(max_length=30, choices=ACCESS_INTENT_CHOICES, blank=True, null=True,
    help_text="Default usage intent for governance purposes: analytics, finance_reporting, operations, ml_feature_store, etc."
  )
  # Surrogate key policy for this layer
  surrogate_keys_enabled = models.BooleanField(default=True,
    help_text=(
      "If checked, this layer is expected to generate deterministic surrogate keys "
      "for its primary entities. If unchecked, no surrogate keys will be generated."
    )
  )
  surrogate_key_algorithm = models.CharField(max_length=20, default="sha256",
    help_text="Hash algorithm used for deterministic surrogate keys in this layer."
  )
  surrogate_key_null_token = models.CharField(max_length=50, default="null_replaced",
    help_text="Token to use instead of NULL in natural key components."
  )
  surrogate_key_pair_separator = models.CharField(max_length=5, default="~",
    help_text="Separator between field name and value within one component."
  )
  surrogate_key_component_separator = models.CharField(max_length=5, default="|",
    help_text="Separator between components in the natural key string."
  )
  pepper_strategy = models.CharField(max_length=50, default="runtime_pepper",
    help_text="How pepper is injected at runtime. No pepper value is stored in metadata."
  )
  is_system_managed = models.BooleanField(default=False,
    help_text="If checked, this schema is managed by the system and core attributes are locked."
  )

  class Meta:
    db_table = "target_schema"
    ordering = ["short_name"]
    verbose_name_plural = "Target Schemas"

  def __str__(self):
    return f"{self.short_name} ({self.schema_name})"

# -------------------------------------------------------------------
# TargetDataset
# -------------------------------------------------------------------
class TargetDataset(AuditFields):
  target_schema = models.ForeignKey(TargetSchema, on_delete=models.PROTECT, related_name="target_datasets",
    help_text=(
      "Which architecture layer / physical schema this dataset belongs to. "
      "Defines schema-level defaults, materialization and governance expectations."
    )
  )
  # Logical / business-facing name of the dataset in the target platform
  # NOTE: Naming rules are enforced in forms.py (schema-dependent) and in health/validators.
  # Model field validators are static and cannot depend on target_schema.
  target_dataset_name = models.CharField(max_length=63,
    help_text=(
      "Final dataset (table/view) name, snake_case inc. layer prefix. eg. 'rc_sap_customer', 'rc_sap_sales_order'."
    )
  )
  description = models.CharField(max_length=255, blank=True, null=True,
    help_text="Business description / semantic meaning of the dataset."
  )
  handle_deletes = models.BooleanField(default=False, 
    help_text=(
      "Enables delete detection during merge loads. Full refreshes replace the current dataset independently of this setting. "
      "Rawcore uses incremental delete detection; Bizcore requires a complete authoritative source projection and passes delete safety checks."
    )
  )
  historize = models.BooleanField(default=False,
    help_text="Whether this dataset uses the history capability available for its layer."
  )
  source_datasets = models.ManyToManyField(SourceDataset, through="TargetDatasetInput", 
    through_fields=("target_dataset", "source_dataset"), related_name="target_datasets", blank=True,
    help_text=(
      "Which source datasets feed this target dataset. "
      "Used for multi-source consolidation, staging, rawcore integration, etc."
    )
  )
  upstream_datasets = models.ManyToManyField("self", through="TargetDatasetInput",
    through_fields=("target_dataset", "upstream_target_dataset"), symmetrical=False,
    related_name="downstream_datasets", blank=True,
    help_text=(
      "Which other target dataset feed this target dataset as upstream "
      "instead of source datasets."
    )
  )
  combination_mode = models.CharField(max_length=20, choices=TARGET_COMBINATION_MODE_CHOICES, default="single",
    help_text=(
      "How multiple upstream datasets are combined in the pipeline. "
      "'single' = one upstream, 'union' = append all upstreams."
    ),
  )
  # --- BizCore semantics (mainly used when target_schema.short_name == 'bizcore') ---
  biz_entity_role = models.CharField( max_length=30, choices=BIZ_ENTITY_ROLE_CHOICES, blank=True, null=True,
    help_text=(
      "Semantic role of this dataset in the BizCore model. "
      "Examples: core_entity, fact, dimension, reference."
    ),
  )
  incremental_strategy = models.CharField(max_length=20, choices=INCREMENTAL_STRATEGY_CHOICES, default="full",
    help_text=(
      "How this dataset is loaded.\n"
      "- full: always full refresh (truncate + reload)\n"
      "- append: append-only incremental load\n"
      "- merge: upsert by business key and handle deletes\n"
      "- snapshot: periodic snapshots by watermark/date\n"
      "- historize: SCD2 history dataset (system-managed history load)"
    ),
  )
  incremental_source = models.ForeignKey(SourceDataset, on_delete=models.SET_NULL, null=True, blank=True, related_name="incremental_targets",
    help_text=(
      "If set, this target dataset inherits incremental window logic and delete detection scope "
      "from the referenced SourceDataset. Its increment filter defines which records "
      "are in scope for delta loading and delete detection."
    )
  )
  manual_model = models.BooleanField(default=False,
    help_text="If checked: dataset is manually maintained, not fully auto-generated."
  )
  distinct_select = models.BooleanField(default=False,
    help_text="If checked: SELECT DISTINCT is enforced during generation."
  )
  query_root = models.ForeignKey("QueryNode", on_delete=models.SET_NULL, null=True, blank=True, related_name="+",
    help_text="Optional query-tree root. If empty, dataset uses the classic select/joins definition.",
  )
  query_head = models.ForeignKey("QueryNode", on_delete=models.SET_NULL, null=True, blank=True, related_name="+",
    help_text=(
      "Optional query-tree head (leaf): the final node that represents the dataset output. "
      "query_root stays stable (Base select); query_head moves when adding wrapper nodes "
      "(aggregate/window/union). If null while query_root is set, treat query_root as head."
    ),
  )
  partial_load = models.ManyToManyField("PartialLoad", blank=True, related_name="datasets", db_table="target_dataset_partial_load",
    help_text=(
      "Optional Partial Loads for which this dataset is an explicit execution root. "
      "Required upstream dependencies and mandatory system-managed companions are "
      "resolved automatically. System-managed history datasets must not be assigned "
      "as explicit roots."
    )
  )
  owner = models.ManyToManyField("Person", blank=True, through="TargetDatasetOwnership", related_name="target_datasets",
    help_text="Declared business / technical owners with roles."
  )
  materialization_type = models.CharField(max_length=30, choices=MATERIALIZATION_CHOICES, blank=True, null=True,
    help_text=(
      "If set, overrides target_schema.default_materialization_type for this dataset. "
      "If null, dataset inherits the schema default."
    )
  )
  sensitivity = models.CharField(max_length=30, choices=SENSITIVITY_CHOICES, default="public",
    help_text="Confidentiality / sensitivity level for this dataset."
  )
  access_intent = models.CharField(max_length=30, choices=ACCESS_INTENT_CHOICES, blank=True, null=True,
    help_text="Intended usage for governance purposes, e.g. analytics, finance_reporting, ml_feature_store."
  )
  active = models.BooleanField(default=True, 
    help_text=(
      "If unchecked, this dataset is deprecated. It remains in metadata for lineage "
      "and documentation but should not be generated, deployed, or used for new models."
    )
  )
  retired_at = models.DateTimeField(blank=True, null=True,
    help_text=(
      "Optional timestamp when this dataset was marked as inactive. "
      "Automatically set when active gets unchecked."
    )
  )
  lineage_key = models.CharField(max_length=255, null=True, blank=True, db_index=True,
    help_text=(
      "Stable technical key used by the generator to identify this dataset "
      "by its source lineage instead of its physical name. "
      "Ensures that renaming target_dataset_name does not create duplicates."
    ),
  )
  former_names = models.JSONField(
    blank=True, default=list, help_text=(
      "List of previous physical dataset names for this TargetDataset. "
      "Used by materialization sync to detect renames and emit RENAME TABLE/VIEW "
      "instead of creating a new object. Technical governance field; do not edit manually."
    ),
  )
  is_system_managed = models.BooleanField(default=False,
    help_text="If checked, this dataset is managed by the system and core attributes are locked."
  )

  class Meta:
    db_table = "target_dataset"
    constraints = [
      models.UniqueConstraint(
        fields=["target_schema", "target_dataset_name"],
        name="unique_target_dataset_per_schema",
      )
    ]
    ordering = ["target_schema", "target_dataset_name"]
    verbose_name_plural = "Target Datasets"

  def __str__(self):
    return self.target_dataset_name
  
  @property
  def effective_materialization_type(self):
    # Application-level helper, not stored in DB.
    return self.materialization_type or self.target_schema.default_materialization_type
  
  @property
  def can_author_merge_delete_policy(self):
    """Whether the configured delete policy applies to this authoring context."""
    if not self.pk or self.incremental_strategy != "merge":
      return False
    layer = getattr(getattr(self, "target_schema", None), "short_name", None)
    if layer not in {"rawcore", "bizcore"} or self.effective_materialization_type != "table":
      return False
    if layer == "rawcore":
      return True
    return bool(self.active and not self.is_system_managed and self.incremental_source_id is None)

  @property
  def is_incremental(self):
    """
    Returns True if this dataset uses any incremental loading strategy.
    Full refresh ('full') is treated as non-incremental.
    """
    return self.incremental_strategy in {"append", "merge", "snapshot"}

  @property
  def is_hist(self) -> bool:
    return (
      getattr(self.target_schema, "short_name", None) == "rawcore"
      and self.incremental_strategy == "historize"
    )

  @property
  def natural_key_fields(self):
    """
    Returns sorted list of target_column names that are marked as business key column.
    """
    qs = (
      self.target_columns
      .filter(system_role="business_key", active=True)
      .values_list("target_column_name", flat=True)
    )
    return sorted(list(qs))
  
  def _active_input_links_qs(self):
    qs = getattr(self, "input_links", None)
    if qs is None:
      return self.input_links.none()
    qs = qs.select_related("source_dataset", "upstream_target_dataset")
    if hasattr(qs.model, "active"):
      qs = qs.filter(active=True)
    return qs.order_by("role", "id")

  def _active_joins_qs(self):
    qs = getattr(self, "joins", None)
    if qs is None:
      return []
    qs = qs.all()
    if hasattr(qs.model, "active"):
      qs = qs.filter(active=True)
    return qs

  @property
  def missing_join_inputs(self) -> list[str]:
    """Structural JOIN issues shown on dataset details and in the catalog."""
    if getattr(getattr(self, "target_schema", None), "short_name", None) not in {"bizcore", "serving"}:
      return []
    from metadata.generation.join_contract import assess_join_structure
    inputs = self._active_input_links_qs()
    joins = self._active_joins_qs().prefetch_related("predicates")
    return [issue.message for issue in assess_join_structure(inputs, joins).issues]

  @property
  def has_incomplete_joins(self) -> bool:
    return bool(self.missing_join_inputs)

  def build_natural_key_string(self, record_dict):
    """
    Build the concatenated string that represents the natural key,
    BEFORE pepper and hashing.

    Example output:
    "customer_id~4711 | mandant~100"
    """
    null_token = self.target_schema.surrogate_key_null_token  # e.g. "null_replaced"
    pair_sep = self.target_schema.surrogate_key_pair_separator
    comp_sep = f" {self.target_schema.surrogate_key_component_separator} "

    parts = []
    for field in self.natural_key_fields:
      value = record_dict.get(field, null_token)
      if value is None:
        value = null_token
      parts.append(f"{field}{pair_sep}{value}")
    # join components using ' | '
    return comp_sep.join(parts)
  
  def get_runtime_pepper(self):
    """
    Return the runtime pepper for deterministic surrogate key hashing.
    Priority:
    1. Environment variable 'ELEVATA_PEPPER'
    2. Profile-specific variable 'SEC_<PROFILE>_PEPPER'
    3. Django settings fallback
    """
    # 1. direct runtime override
    pepper = os.environ.get("ELEVATA_PEPPER")

    # 2. support profile-specific style (e.g. SEC_DEV_PEPPER)
    if not pepper:
      profile = os.environ.get("ELEVATA_PROFILE", "DEV").upper()
      env_key = f"SEC_{profile}_PEPPER"
      pepper = os.environ.get(env_key)

    # 3. fallback to settings
    if not pepper and hasattr(settings, "ELEVATA_PEPPER"):
      pepper = settings.ELEVATA_PEPPER

    if not pepper:
      raise ValueError(
        "No runtime pepper configured. Set ELEVATA_PEPPER or SEC_<PROFILE>_PEPPER in environment."
      )

    return pepper

  def preview_surrogate_key(self, record_dict):
    """
    Return a deterministic surrogate key (hash hex string) for a single logical record.
    This is for preview/diagnostics, not for bulk processing.
    """
    # Step 1: base natural key string (no pepper)
    base_key = self.build_natural_key_string(record_dict)

    # Step 2: add pepper
    pepper = self.get_runtime_pepper()
    key_with_pepper = f"{base_key}::{pepper}"

    # Step 3: hash using layer policy
    algo = self.target_schema.surrogate_key_algorithm  # e.g. "sha256"
    try:
      hash_func = getattr(hashlib, algo)
    except AttributeError:
      raise ValueError(f"Unsupported hash algorithm '{algo}'")

    return hash_func(key_with_pepper.encode("utf-8")).hexdigest()
  
  def save(self, *args, **kwargs):
    """
    Override save to keep surrogate key column names in sync with
    target_dataset_name for this dataset.

    If the dataset name changes, automatically rename all surrogate key
    columns in this dataset to "<target_dataset_name>_key".
    """
    # Automatically set retired_at when a row becomes inactive
    if not self.active and self.retired_at is None:
      self.retired_at = timezone.now()
    elif self.active:
      # If reactivated, clear retired_at
      self.retired_at = None

    old_name = None
    if self.pk:
      try:
        old = TargetDataset.objects.get(pk=self.pk)
        old_name = old.target_dataset_name
      except TargetDataset.DoesNotExist:
        old_name = None

    # normal save first
    super().save(*args, **kwargs)

    # if the dataset has been renamed, update surrogate key columns
    if old_name and old_name != self.target_dataset_name:
      # build new surrogate key name
      new_sk_name = naming.build_surrogate_key_name(self.target_dataset_name)

      # Update all surrogate key columns of this dataset
      # Only system-generated keys follow the dataset naming convention.
      # A curated key merely marked as an adopted SK retains its output name.
      sk_columns = TargetColumn.objects.filter(
        target_dataset=self,
        system_role="surrogate_key",
        is_system_managed=True,
      )
      if self.target_schema.short_name == "rawcore":
        sk_columns.update(target_column_name=new_sk_name)
      elif self.target_schema.short_name == "bizcore":
        sk_columns.exclude(surrogate_expression__isnull=True).exclude(
          surrogate_expression=""
        ).update(target_column_name=new_sk_name)

      # If this dataset is referenced by other datasets, their FK column names depend on
      # the parent dataset name. Re-sync all inbound references so planner can rename FK columns.
      for ref in self.incoming_references.select_related("referencing_dataset").all():
        try:
          with transaction.atomic():
            ref.sync_child_fk_column()
        except Exception:
          pass


# -------------------------------------------------------------------
# QueryNode
# -------------------------------------------------------------------
class QueryNode(AuditFields):
  """
  Query tree node owned by a single TargetDataset.
  Base/root is referenced from TargetDataset.query_root; the current leaf/head is TargetDataset.query_head.  
  """
  target_dataset = models.ForeignKey("TargetDataset", on_delete=models.CASCADE, related_name="query_nodes",
    help_text="Owning dataset (lifecycle/permissions scope).",
  )
  node_type = models.CharField(max_length=16, choices=QueryNodeType.choices,
    help_text="Type of query operator represented by this node.",
  )
  logical_key = models.UUIDField(default=uuid.uuid4, unique=True, editable=False,
    help_text=(
      "Stable transport identity for this query node. "
      "The value is independent of local database IDs."
    ),
  )
  name = models.CharField(max_length=128, blank=True, default="",
    help_text="Optional label for UI (e.g. 'Base Select', 'Agg: Daily', 'Union: Sources').",
  )
  active = models.BooleanField(default=True,
    help_text="Enable/disable this query node. Disabled nodes are ignored by the builder.",
  )

  class Meta:
    db_table = "query_node"
    indexes = [
      models.Index(fields=["target_dataset", "node_type"]),
    ]

  def __str__(self) -> str:
    """
    Human-friendly label for dropdowns/UI:
    include target dataset name so users don't have to know node IDs.
    """
    try:
      td = getattr(self, "target_dataset", None)
      td_name = getattr(td, "target_dataset_name", None) or "?"
    except Exception:
      td_name = "?"

    nt = (getattr(self, "node_type", "") or "").strip() or "node"
    nm = (getattr(self, "name", "") or "").strip()

    # Example: "bc_dim_customer_other · union · UNION (node#25)"
    label = f"{td_name} · {nt}"
    if nm:
      label += f" · {nm}"
    label += f" (node#{self.pk})"
    return label


# -------------------------------------------------------------------
# QueryFilterNode
# -------------------------------------------------------------------
class QueryFilterNode(AuditFields):
  """
  Query-tree operator that keeps rows matching one portable predicate.

  The predicate is stored as a versioned portable expression contract. SQL syntax
  is not persisted here; dialect rendering remains responsible for platform SQL.
  """
  node = models.OneToOneField(
    QueryNode,
    on_delete=models.CASCADE,
    related_name="filter",
    limit_choices_to={"node_type": QueryNodeType.FILTER},
    help_text="Query node header for this FILTER operator.",
  )
  input_node = models.ForeignKey(
    QueryNode,
    on_delete=models.PROTECT,
    related_name="used_as_filter_input",
    help_text="Input query node providing rows to filter (wrapped as a subquery).",
  )
  predicate = models.JSONField(
    help_text="Versioned portable predicate contract evaluated against the input node output.",
  )

  class Meta:
    db_table = "query_filter_node"
    verbose_name = "Query filter node"
    verbose_name_plural = "Query filter nodes"

  def __str__(self) -> str:
    node = getattr(self, "node", None)
    if node is not None:
      return str(node)
    return f"filter#{self.pk}"


# -------------------------------------------------------------------
# QuerySelectNode
# -------------------------------------------------------------------
class QuerySelectNode(AuditFields):
  node = models.OneToOneField(QueryNode, on_delete=models.CASCADE, related_name="select",
    limit_choices_to={"node_type": QueryNodeType.SELECT},
    help_text="Query node header for this SELECT operator.",  
  )
  use_dataset_definition = models.BooleanField(default=True,
    help_text=(
      "When true, build the SELECT from the owning TargetDataset definition, including joins, "
      "columns, and expressions."
    ),
  )

  class Meta:
    db_table = "query_select_node"
    verbose_name = "Query select node"
    verbose_name_plural = "Query select nodes"

  def __str__(self) -> str:
    node = getattr(self, "node", None)
    if node is not None:
      return str(node)
    return f"select#{self.pk}"


# -------------------------------------------------------------------
# QueryAggregateNode
# -------------------------------------------------------------------
class QueryAggregateNode(AuditFields):
  node = models.OneToOneField(QueryNode, on_delete=models.CASCADE, related_name="aggregate",
    limit_choices_to={"node_type": QueryNodeType.AGGREGATE},
    help_text="Query node header for this AGGREGATE operator.",
  )
  input_node = models.ForeignKey(QueryNode, on_delete=models.PROTECT, related_name="used_as_aggregate_input",
    help_text="Input query node providing rows to aggregate (wrapped as subquery).",
  )
  mode = models.CharField(max_length=16, choices=AGGREGATE_MODE_CHOICES, default="grouped",
    help_text="Grouped requires group keys; Global allows measures without group keys.",
  )

  class Meta:
    db_table = "query_aggregate_node"
    verbose_name = "Query aggregate node"
    verbose_name_plural = "Query aggregate nodes"

  def __str__(self) -> str:
    node = getattr(self, "node", None)
    if node is not None:
      return str(node)
    return f"aggregate#{self.pk}"


# -------------------------------------------------------------------
# QueryAggregateNodeGroupKey
# -------------------------------------------------------------------
class QueryAggregateGroupKey(AuditFields):
  aggregate_node = models.ForeignKey(QueryAggregateNode, on_delete=models.CASCADE, related_name="group_keys",
    help_text="Aggregate operator this group key belongs to.",
  )
  # Start minimal: reference by column name from the input projection.
  # Later: FK to a QueryExpression table.
  input_column_name = models.CharField(max_length=255,
    help_text="Column name exposed by input node to group by.",
  )
  output_name = models.CharField(max_length=255, blank=True, default="",
    help_text="Optional alias in the aggregate output (defaults to input_column_name).",
  )
  ordinal_position = models.PositiveIntegerField(default=0,
    help_text="Ordering of group keys in UI and generated SQL.",
  )

  class Meta:
    db_table = "query_aggregate_node_group_key"
    unique_together = [("aggregate_node", "ordinal_position")]

  def __str__(self) -> str:
    col = (getattr(self, "input_column_name", "") or "").strip()
    out = (getattr(self, "output_name", "") or "").strip()
    ordpos = getattr(self, "ordinal_position", None)
    bits = []
    if ordpos is not None:
      bits.append(f"#{ordpos}")
    if col:
      bits.append(col)
    if out and out != col:
      bits.append(f"→ {out}")
    return " ".join(bits) if bits else f"group_key#{self.pk}"


# -------------------------------------------------------------------
# QueryAggregateMeasure
# -------------------------------------------------------------------
class QueryAggregateMeasure(AuditFields):
  aggregate_node = models.ForeignKey(QueryAggregateNode, on_delete=models.CASCADE, related_name="measures",
    help_text="Aggregate operator this measure belongs to.",
  )
  output_name = models.CharField(max_length=255,
    help_text="Output column name (can be friendly in serving).",
  )
  function = models.CharField(max_length=32, choices=AggregateFunction.choices,
    help_text="Aggregate function.",
  )
  # Minimal: one arg column.
  # Later: allow expression args via QueryExpression / AST serialization.
  input_column_name = models.CharField(max_length=255, blank=True, default="",
    help_text="Input column used as argument (empty for COUNT(*)).",
  )
  delimiter = models.CharField(max_length=64, blank=True, default=",",
    help_text="Delimiter used by STRING_AGG (ignored for other aggregate functions).",
  )
  order_by = models.ForeignKey("OrderByExpression", null=True, blank=True, on_delete=models.PROTECT,
    help_text='Optional reusable ORDER BY definition used inside the aggregate function (e.g., STRING_AGG).',
  )  
  distinct = models.BooleanField(default=False,
    help_text="If true, applies DISTINCT on the argument when supported (e.g., COUNT(DISTINCT x)).",
  )
  ordinal_position = models.PositiveIntegerField(default=0,
    help_text="Ordering of measures in UI and generated SQL.",
  )

  class Meta:
    db_table = "query_aggregate_measure"
    unique_together = [("aggregate_node", "ordinal_position")]

  def __str__(self) -> str:
    out = (getattr(self, "output_name", "") or "").strip()
    fn = (getattr(self, "function", "") or "").strip()
    col = (getattr(self, "input_column_name", "") or "").strip()
    ordpos = getattr(self, "ordinal_position", None)
    sig = fn
    if col:
      sig = f"{fn}({col})"
    elif fn.upper() == "COUNT":
      sig = "COUNT(*)"
    bits = []
    if ordpos is not None:
      bits.append(f"#{ordpos}")
    if out:
      bits.append(out)
    if sig:
      bits.append(sig)
    return " · ".join(bits) if bits else f"measure#{self.pk}"

# -------------------------------------------------------------------
# OrderByExpression
# -------------------------------------------------------------------
class OrderByExpression(AuditFields):
  """
  Reusable ORDER BY definition (multi-key) for aggregates/windows.
  Scoped to a TargetDataset so validation/UX stays intuitive.
  """
  target_dataset = models.ForeignKey("TargetDataset", on_delete=models.CASCADE, related_name="order_by_expressions",
    help_text="Owning dataset (permissions / lifecycle scope).",
  )
  name = models.CharField(max_length=128,
    help_text="Label used in the UI (e.g. 'By Date Desc', 'By Customer, Date').",
  )
  active = models.BooleanField(default=True,
    help_text="Whether this ORDER BY definition is active and used by referencing expressions.",
  )

  class Meta:
    db_table = "order_by_expression"
    unique_together = [("target_dataset", "name")]
    indexes = [
      models.Index(fields=["target_dataset", "active"]),
    ]

  def __str__(self) -> str:
    return (getattr(self, "name", "") or "").strip() or f"orderby#{self.pk}"


# -------------------------------------------------------------------
# OrderByItem
# -------------------------------------------------------------------
class OrderByItem(AuditFields):
  """
  One sort key of an OrderByExpression.
  References columns by name from the *input projection*.
  """
  order_by = models.ForeignKey(OrderByExpression, on_delete=models.CASCADE, related_name="items",
    help_text="ORDER BY definition this item belongs to.",
  )
  input_column_name = models.CharField(max_length=255,
    help_text="Column name exposed by the input node to order by.",
  )
  direction = models.CharField(max_length=4, choices=ORDER_BY_DIR_CHOICES, default="ASC",
    help_text="Sort direction.",
  )
  nulls_placement = models.CharField(max_length=5, choices=NULLS_PLACEMENT_CHOICES, blank=True, default="",
    help_text="NULLS placement if supported by dialect.",
  )
  ordinal_position = models.PositiveIntegerField(default=0,
    help_text="Position of this item inside the ORDER BY list (0..n).",
  )

  class Meta:
    db_table = "order_by_item"
    unique_together = [("order_by", "ordinal_position")]

  def __str__(self) -> str:
    col = (getattr(self, "input_column_name", "") or "").strip()
    direction = (getattr(self, "direction", "") or "").strip() or "ASC"
    nulls = (getattr(self, "nulls_placement", "") or "").strip()
    ordpos = getattr(self, "ordinal_position", None)
    bits = []
    if ordpos is not None:
      bits.append(f"#{ordpos}")
    if col:
      bits.append(f"{col} {direction}")
    else:
      bits.append(direction)
    if nulls:
      bits.append(f"NULLS {nulls}")
    return " ".join(bits) if bits else f"order_item#{self.pk}"


# -------------------------------------------------------------------
# QueryUnionNode
# -------------------------------------------------------------------
class QueryUnionNode(AuditFields):
  node = models.OneToOneField(QueryNode, on_delete=models.CASCADE, related_name="union",
    limit_choices_to={"node_type": QueryNodeType.UNION},
    help_text="Query node header for this UNION operator.",
  )
  mode = models.CharField(max_length=16, choices=UnionMode.choices, default=UnionMode.UNION_ALL,
    help_text="UNION removes duplicates, UNION ALL keeps duplicates (faster).",
  )

  class Meta:
    db_table = "query_union_node"
    verbose_name = "Query union node"
    verbose_name_plural = "Query union nodes"

  def __str__(self) -> str:
    node = getattr(self, "node", None)
    if node is not None:
      return str(node)
    return f"union#{self.pk}"


# -------------------------------------------------------------------
# QueryUnionOutputColumn
# -------------------------------------------------------------------
class QueryUnionOutputColumn(AuditFields):
  union_node = models.ForeignKey(QueryUnionNode, on_delete=models.CASCADE, related_name="output_columns",
    help_text="Union operator this output column belongs to (schema contract).",
  )
  output_name = models.CharField(max_length=255,
    help_text="Output column name of the UNION schema contract.",
  )
  ordinal_position = models.PositiveIntegerField(default=0,
    help_text="Ordering of output columns in the UNION schema contract.",
  )
  datatype = models.CharField(max_length=20, choices=DATATYPE_CHOICES, blank=True, null=True,
    help_text="Optional logical datatype of the UNION output column.",
  )
  max_length = models.IntegerField(blank=True, null=True,
    help_text="Optional length parameter (e.g., VARCHAR(100))."
  )
  decimal_precision = models.IntegerField(blank=True, null=True,
    help_text="Optional precision for DECIMAL/NUMERIC (e.g., DECIMAL(18,2))."
  )
  decimal_scale = models.IntegerField(blank=True, null=True,
    help_text="Optional scale for DECIMAL/NUMERIC (e.g., DECIMAL(18,2))."
  )

  class Meta:
    db_table = "query_union_output_column"
    unique_together = [("union_node", "ordinal_position")]

  def __str__(self) -> str:
    name = (getattr(self, "output_name", "") or "").strip()
    ordpos = getattr(self, "ordinal_position", None)
    bits = []
    if ordpos is not None:
      bits.append(f"#{ordpos}")
    if name:
      bits.append(name)
    return " ".join(bits) if bits else f"union_col#{self.pk}"

  def clean(self):
    super().clean()

    # If datatype is set, validate required parameters for common types.
    dt = (self.datatype or "").strip().lower()
    if not dt:
      return

    # Very lightweight normalization (avoid dialect-specific overreach).
    is_decimal = dt.startswith("decimal") or dt.startswith("numeric")
    is_varchar = dt.startswith("varchar") or dt.startswith("char") or dt.startswith("nvarchar") or dt.startswith("nchar")

    if is_decimal:
      if self.decimal_precision is None or self.decimal_scale is None:
        raise ValidationError({
          "decimal_precision": "Required when datatype is DECIMAL/NUMERIC.",
          "decimal_scale": "Required when datatype is DECIMAL/NUMERIC.",
        })
      if self.decimal_precision is not None and self.decimal_precision <= 0:
        raise ValidationError({"decimal_precision": "Must be > 0."})
      if self.decimal_scale is not None and self.decimal_scale < 0:
        raise ValidationError({"decimal_scale": "Must be >= 0."})
      if (self.decimal_precision is not None and self.decimal_scale is not None
          and self.decimal_scale > self.decimal_precision):
        raise ValidationError({"decimal_scale": "Scale must be <= precision."})

    if is_varchar:
      if self.max_length is None:
        raise ValidationError({"max_length": "Required when datatype is a character type (VARCHAR/CHAR/...)." })
      if self.max_length is not None and self.max_length <= 0:
        raise ValidationError({"max_length": "Must be > 0."})



# -------------------------------------------------------------------
# QueryUnionBranch
# -------------------------------------------------------------------
class QueryUnionBranch(AuditFields):
  union_node = models.ForeignKey(QueryUnionNode, on_delete=models.CASCADE, related_name="branches",
    help_text="Union operator this branch belongs to.",
  )
  input_node = models.ForeignKey(QueryNode, on_delete=models.PROTECT, related_name="used_as_union_branch",
    help_text="Branch query node producing rows to union.",
  )
  ordinal_position = models.PositiveIntegerField(default=0,
    help_text="Ordering of UNION branches in UI and generated SQL.",
  )

  class Meta:
    db_table = "query_union_branch"
    unique_together = [("union_node", "ordinal_position")]

  def __str__(self) -> str:
    # Human-friendly label used in dropdowns and lists.
    node = getattr(self, "input_node", None)
    node_name = getattr(node, "name", None) or getattr(node, "node_type", None) or "node"
    td = getattr(node, "target_dataset", None)
    td_name = getattr(td, "target_dataset_name", None) or ""
    ord_pos = getattr(self, "ordinal_position", None)
    prefix = f"Branch #{ord_pos}" if ord_pos is not None else "Branch"
    if td_name:
      return f"{prefix}: {node_name} · {td_name}"
    return f"{prefix}: {node_name}"


# -------------------------------------------------------------------
# QueryUnionBranchMapping
# -------------------------------------------------------------------
class QueryUnionBranchMapping(AuditFields):
  branch = models.ForeignKey(QueryUnionBranch, on_delete=models.CASCADE, related_name="mappings",
    help_text="Branch this mapping belongs to.",
  )
  output_column = models.ForeignKey(QueryUnionOutputColumn, on_delete=models.CASCADE, related_name="branch_mappings",
    help_text="Output column of the UNION schema contract that is being populated.",
  )
  # Branch mappings align existing branch output columns only.
  # Transformations belong in the branch query definition before UNION alignment.
  input_column_name = models.CharField(max_length=255,
    help_text="Column name exposed by branch input node.",
  )

  class Meta:
    db_table = "query_union_branch_mapping"
    unique_together = [("branch", "output_column")]

  def __str__(self) -> str:
    out = getattr(self, "output_column", None)
    out_name = (getattr(out, "output_name", "") or "").strip() if out is not None else ""
    inp = (getattr(self, "input_column_name", "") or "").strip()
    if out_name and inp:
      return f"{out_name} ← {inp}"
    return out_name or inp or f"mapping#{self.pk}"


# -------------------------------------------------------------------
# QueryWindowNode
# -------------------------------------------------------------------
class QueryWindowNode(AuditFields):
  node = models.OneToOneField(QueryNode, on_delete=models.CASCADE, related_name="window",
    limit_choices_to={"node_type": QueryNodeType.WINDOW},
    help_text="Query node holding window function definitions.",
  )
  input_node = models.ForeignKey(QueryNode, on_delete=models.PROTECT, related_name="used_as_window_input",
    help_text="Input query node providing rows for window functions (wrapped as subquery).",
  )

  class Meta:
    db_table = "query_window_node"
    verbose_name = "Query window node"
    verbose_name_plural = "Query window nodes"

  def __str__(self) -> str:
    node = getattr(self, "node", None)
    if node is not None:
      return str(node)
    return f"window#{self.pk}"


# -------------------------------------------------------------------
# PartitionByExpression
# -------------------------------------------------------------------
class PartitionByExpression(AuditFields):
  target_dataset = models.ForeignKey("TargetDataset", on_delete=models.CASCADE, related_name="partition_by_expressions",
    help_text="Owning dataset (permissions / lifecycle scope).",
  )
  name = models.CharField(max_length=128,
    help_text="Label used in the UI (e.g. 'By Customer', 'By Customer + Day').",
  )
  active = models.BooleanField(default=True,
    help_text="Controls whether this PARTITION BY definition can be selected and used in queries.",
  )

  class Meta:
    db_table = "partition_by_expression"
    unique_together = [("target_dataset", "name")]
    indexes = [models.Index(fields=["target_dataset", "active"])]

  def __str__(self) -> str:
    name = (getattr(self, "name", "") or "").strip()
    return name or f"partition_by#{self.pk}"


# -------------------------------------------------------------------
# PartitionByItem
# -------------------------------------------------------------------
class PartitionByItem(AuditFields):
  partition_by = models.ForeignKey(PartitionByExpression, on_delete=models.CASCADE, related_name="items",
    help_text="PARTITION BY definition this item belongs to.",
  )
  input_column_name = models.CharField(max_length=255,
    help_text="Column name exposed by the input node to partition by.",
  )
  ordinal_position = models.PositiveIntegerField(default=0,
    help_text="Position of this partition key within the PARTITION BY clause.",
  )

  class Meta:
    db_table = "partition_by_item"
    unique_together = [("partition_by", "ordinal_position")]

  def __str__(self) -> str:
    col = (getattr(self, "input_column_name", "") or "").strip()
    ordpos = getattr(self, "ordinal_position", None)
    if ordpos is not None and col:
      return f"#{ordpos} {col}"
    return col or f"partition_item#{self.pk}"


# -------------------------------------------------------------------
# QueryWindowColumn
# -------------------------------------------------------------------
class QueryWindowColumn(AuditFields):
  @property
  def configuration_issues(self):
    if not self.active:
      return []
    from metadata.generation.window_fn_registry import window_column_issues
    from metadata.generation.query_contract import infer_query_node_contract, query_node_selectable_input_columns
    window = self.window_node
    contract = infer_query_node_contract(window.input_node)
    names = query_node_selectable_input_columns(window.node, window.input_node, contract)
    return window_column_issues(self, {name.lower() for name in names})

  @property
  def configuration_guidance(self):
    from metadata.generation.window_fn_registry import get_window_fn_spec
    spec = get_window_fn_spec(self.function)
    if not spec:
      return ""
    arguments = ("No arguments required" if not spec.max_args else
                 f"Arguments: {spec.min_args}–{spec.max_args}")
    ordering = "ORDER BY required" if spec.requires_order_by else "ORDER BY optional"
    frame = spec.frame_policy
    if frame == "optional" and self.order_by_id:
      frame = "required"
    return f"{arguments} · {ordering} · PARTITION BY optional · Frame {frame}"

  window_node = models.ForeignKey(QueryWindowNode, on_delete=models.CASCADE, related_name="columns",
    help_text="Window operator this output column belongs to.",
  )
  output_name = models.CharField(max_length=255,
    help_text="Output column name (can be friendly in serving).",
  )
  function = models.CharField(max_length=32, choices=WINDOW_FUNCTION_CHOICES,
    help_text='Window function. After saving, use Arguments for functions that take values such as LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTILE, and window aggregates.',
  )
  partition_by = models.ForeignKey(PartitionByExpression, null=True, blank=True, on_delete=models.PROTECT,
    help_text='Optional reusable PARTITION BY definition for this dataset.',
  )
  order_by = models.ForeignKey(OrderByExpression, null=True, blank=True, on_delete=models.PROTECT,
    help_text='Optional reusable ORDER BY definition for this dataset. Recommended for deterministic results.',
  )
  frame_type = models.CharField(max_length=5, choices=WINDOW_FRAME_TYPE_CHOICES, blank=True, default="",
    help_text="Optional explicit window frame type. Leave empty only when the function does not require an explicit frame.",
  )
  frame_start = models.CharField(max_length=24, choices=WINDOW_FRAME_START_CHOICES, blank=True, default="",
    help_text="Start boundary of the explicit window frame.",
  )
  frame_start_offset = models.PositiveIntegerField(null=True, blank=True,
    help_text="Non-negative offset used when the frame start is n PRECEDING or n FOLLOWING.",
  )
  frame_end = models.CharField(max_length=24, choices=WINDOW_FRAME_END_CHOICES, blank=True, default="",
    help_text="End boundary of the explicit window frame.",
  )
  frame_end_offset = models.PositiveIntegerField(null=True, blank=True,
    help_text="Non-negative offset used when the frame end is n PRECEDING or n FOLLOWING.",
  )
  ordinal_position = models.PositiveIntegerField(default=0,
    help_text="Position of this window output column in the projection.",
  )
  active = models.BooleanField(default=True,
    help_text="Whether this window output column is enabled (included in SQL rendering).",
  )

  class Meta:
    db_table = "query_window_column"
    unique_together = [("window_node", "ordinal_position")]

  def __str__(self) -> str:
    out = (getattr(self, "output_name", "") or "").strip()
    fn = (getattr(self, "function", "") or "").strip()
    ordpos = getattr(self, "ordinal_position", None)
    if ordpos is not None and out and fn:
      return f"#{ordpos} {out} · {fn}"
    if out and fn:
      return f"{out} · {fn}"
    return out or fn or f"window_col#{self.pk}"


class QueryWindowColumnArg(AuditFields):
  """
  Ordered arguments for window functions (e.g. NTILE(4), LAG(col, 1, 'n/a')).
  Stored in a normalized form so the UI can evolve without schema changes.
  """
  window_column = models.ForeignKey(QueryWindowColumn,  on_delete=models.CASCADE, related_name="args",
    help_text="Window column this argument belongs to.",
  )
  arg_type = models.CharField(max_length=8, choices=WINDOW_ARG_TYPE_CHOICES,
    help_text="Argument type.",
  )
  column_name = models.CharField(max_length=255, blank=True, default="",
    help_text="Input column name (required when arg_type='column').",
  )
  int_value = models.IntegerField(null=True, blank=True,
    help_text="Integer literal (required when arg_type='int').",
  )
  str_value = models.CharField(max_length=255, blank=True, default="",
    help_text="String literal (required when arg_type='str').",
  )
  ordinal_position = models.PositiveIntegerField(default=0,
    help_text="Position of this argument in the function call.",
  )

  class Meta:
    db_table = "query_window_column_arg"
    unique_together = [("window_column", "ordinal_position")]

  def __str__(self) -> str:
    arg_type = (getattr(self, "arg_type", "") or "").strip()
    col = (getattr(self, "column_name", "") or "").strip()
    ival = getattr(self, "int_value", None)
    sval = (getattr(self, "str_value", "") or "").strip()
    ordpos = getattr(self, "ordinal_position", None)

    value = ""
    if arg_type == "column":
      value = col
    elif arg_type == "int" and ival is not None:
      value = str(ival)
    elif arg_type == "str" and sval:
      value = f"'{sval}'"
    else:
      value = col or (str(ival) if ival is not None else "") or (f"'{sval}'" if sval else "")

    if ordpos is not None and value:
      return f"#{ordpos}: {value}"
    return value or f"arg#{self.pk}"


# -------------------------------------------------------------------
# TargetDatasetInput
# -------------------------------------------------------------------
class TargetDatasetInput(AuditFields):
  target_dataset = models.ForeignKey(TargetDataset, on_delete=models.CASCADE, related_name="input_links",
    help_text="The stage/rawcore/bizcore dataset being built."
  )
  source_dataset = models.ForeignKey(SourceDataset, null=True, blank=True, related_name="output_links", on_delete=models.PROTECT, 
    help_text="The source dataset contributing to this target dataset."
  )
  upstream_target_dataset = models.ForeignKey(TargetDataset, null=True, blank=True, related_name="downstream_input_links", on_delete=models.PROTECT,
    help_text="If set, this target dataset is used as upstream instead of a source dataset."
  )
  role = models.CharField(max_length=50, choices=TARGET_DATASET_INPUT_ROLE_CHOICES,
    help_text=(
      "How this source contributes to the target: "
      "primary (golden source), enrichment (same entity extra attrs), "
      "reference_lookup (dim/code join), or audit_only (technical metadata)."
    ),
  )
  active = models.BooleanField(default=True,
    help_text="If unchecked, this mapping is retained for lineage/audit but is no longer used for load."
  )

  class Meta:
    db_table = "target_dataset_input"
    constraints = [
      models.UniqueConstraint(
        fields=["target_dataset", "source_dataset", "upstream_target_dataset"],
        name="unique_source_per_target_dataset",
      ),
      models.CheckConstraint(
        name="td_input_exactly_one_upstream",
        condition=(
          models.Q(source_dataset__isnull=False, upstream_target_dataset__isnull=True) |
          models.Q(source_dataset__isnull=True, upstream_target_dataset__isnull=False)
        ),
      )
    ]

  def clean(self):
    """Reject active target-to-target dependencies that would create a cycle."""
    super().clean()

    target_id = getattr(self, "target_dataset_id", None)
    upstream_id = getattr(self, "upstream_target_dataset_id", None)
    if not getattr(self, "active", True) or not target_id or not upstream_id:
      return

    path = target_dataset_dependency_path(
      upstream_id,
      target_id,
      exclude_input_id=getattr(self, "pk", None),
    )
    if not path:
      return

    labels = _target_dataset_labels(path)
    readable_path = " -> ".join(labels.get(dataset_id, str(dataset_id)) for dataset_id in path)
    raise ValidationError({
      "upstream_target_dataset": (
        "This upstream dependency would create a dataset cycle: "
        + readable_path
        + "."
      )
    })

  def __str__(self):
    """
    Human-readable representation of this dataset-level lineage.

    - If we have a source_dataset, show that.
    - Otherwise, if we have an upstream_target_dataset, show that.
    - Otherwise, show a dash.
    """
    if getattr(self, "source_dataset_id", None):
      src_label = str(self.source_dataset)
    elif hasattr(self, "upstream_target_dataset") and getattr(self, "upstream_target_dataset_id", None):
      src_label = str(self.upstream_target_dataset)
    else:
      src_label = "—"

    role = getattr(self, "role", "") or ""
    role_part = f"{role} · " if role else ""
    return f"{role_part}{src_label} -> {self.target_dataset}"

def target_dataset_dependency_path(
  start_dataset_id: int,
  target_dataset_id: int,
  *,
  exclude_input_id: int | None = None,
) -> tuple[int, ...]:
  """Return an active upstream path from start to target, or an empty tuple."""
  start_id = int(start_dataset_id)
  target_id = int(target_dataset_id)
  if start_id == target_id:
    return (start_id, target_id)

  parents: dict[int, int | None] = {start_id: None}
  frontier = [start_id]

  while frontier:
    current_ids = tuple(frontier)
    frontier = []
    links = TargetDatasetInput.objects.filter(
      active=True,
      target_dataset_id__in=current_ids,
      upstream_target_dataset__isnull=False,
    )
    if exclude_input_id:
      links = links.exclude(pk=exclude_input_id)

    for downstream_id, upstream_id in links.values_list(
      "target_dataset_id",
      "upstream_target_dataset_id",
    ):
      if upstream_id in parents:
        continue
      parents[upstream_id] = downstream_id
      if upstream_id == target_id:
        path = [target_id]
        cursor = target_id
        while parents[cursor] is not None:
          cursor = parents[cursor]
          path.append(cursor)
        path.reverse()
        return tuple(path)
      frontier.append(upstream_id)

  return ()


def target_dataset_downstream_ids(target_dataset_id: int) -> set[int]:
  """Return active transitive downstream TargetDataset ids."""
  root_id = int(target_dataset_id)
  visited = {root_id}
  downstream: set[int] = set()
  frontier = [root_id]

  while frontier:
    child_ids = set(
      TargetDatasetInput.objects.filter(
        active=True,
        upstream_target_dataset_id__in=frontier,
      ).values_list("target_dataset_id", flat=True)
    )
    child_ids.difference_update(visited)
    if not child_ids:
      break
    downstream.update(child_ids)
    visited.update(child_ids)
    frontier = list(child_ids)

  return downstream


def _target_dataset_labels(dataset_ids: tuple[int, ...]) -> dict[int, str]:
  """Return deterministic schema.dataset labels for dataset ids."""
  labels = {}
  rows = TargetDataset.objects.filter(pk__in=set(dataset_ids)).select_related("target_schema")
  for dataset in rows:
    schema = getattr(getattr(dataset, "target_schema", None), "short_name", "") or ""
    name = getattr(dataset, "target_dataset_name", "") or str(dataset.pk)
    labels[dataset.pk] = f"{schema}.{name}".strip(".")
  return labels


# -------------------------------------------------------------------
# TargetDatasetJoin
# -------------------------------------------------------------------
class TargetDatasetJoin(AuditFields):
  """
  Represents an explicit JOIN edge between two TargetDatasetInputs of the same
  TargetDataset (typically for Bizcore/Serving multi-upstream enrichment).
  """
  target_dataset = models.ForeignKey("TargetDataset", on_delete=models.CASCADE, related_name="joins",
    help_text=(
      "The dataset that will be built (Bizcore/Serving). "
      "This join defines how multiple upstream inputs are combined."
    ),
  )
  left_input = models.ForeignKey("TargetDatasetInput", on_delete=models.CASCADE, related_name="as_left_join",
    help_text=(
      "Left side of the join (primary input). "
      "This is typically the 'main entity' input (e.g. person). "
      "In generated SQL, this becomes the main FROM source."
    ),
  )
  right_input = models.ForeignKey("TargetDatasetInput", on_delete=models.CASCADE, related_name="as_right_join",
    help_text=(
      "Right side of the join (enrichment / lookup input). "
      "In generated SQL, this becomes the JOINed source."
    ),
  )
  join_type = models.CharField(max_length=10, choices=JOIN_TYPE_CHOICES, default="left",
    help_text=(
      "Join type.\n"
      "Typical patterns:\n"
      "  - LEFT: keep all rows from the left input and enrich from the right\n"
      "  - INNER: only rows that match on the join condition\n"
      "  - CROSS: no condition, creates a Cartesian product (date spine etc.)\n\n"
      "Note: CROSS JOIN must not have predicates."
    ),
  )
  relationship_type = models.CharField(max_length=20, choices=RELATIONSHIP_TYPE_CHOICES, blank=True, null=True,
    help_text=(
      "Cardinality between the left and right inputs. Used as structural evidence "
      "for Grain analysis. Leave empty when the cardinality is not known. "
      "CROSS joins derive their multiplicity from join_type and must leave this field empty."
    ),
  )
  join_order = models.PositiveIntegerField(default=1,
    help_text=(
      "Deterministic ordering when multiple joins exist. "
      "If you join multiple inputs (A join B join C), elevata applies joins in this order."
    ),
  )
  description = models.TextField(blank=True, default="",
    help_text=(
      "Explain the business intent of this join.\n"
      "Example: 'Enrich customers with their latest known address.'\n"
      "This text can be shown in details/snapshots for explainability."
    ),
  )

  class Meta:
    db_table = "target_dataset_join"
    ordering = ["join_order", "id"]
    constraints = [
      models.UniqueConstraint(
        fields=["target_dataset", "join_order"],
        name="uniq_targetdataset_join_order",
      ),
      models.UniqueConstraint(
        fields=["target_dataset", "left_input", "right_input"],
        name="uniq_targetdataset_join_edge",
      ),
      models.CheckConstraint(
        condition=~Q(join_type="cross") | Q(relationship_type__isnull=True),
        name="cross_join_has_no_relationship_type",
      ),
    ]

  @property
  def has_missing_predicates(self) -> bool:
    """
    True if this join requires ON predicates but none are defined.
    CROSS joins do not require predicates.
    """
    join_type = (getattr(self, "join_type", "") or "").lower().strip()
    if join_type == "cross":
      return False

    preds = getattr(self, "predicates", None)
    if preds is None:
      # be conservative: if we cannot inspect predicates, do not claim it's missing
      return False

    qs = preds.all()
    # if Predicate model has active flag, respect it
    try:
      if qs.model and hasattr(qs.model, "active"):
        qs = qs.filter(active=True)
    except Exception:
      pass

    try:
      return not qs.exists()
    except Exception:
      return len(list(qs)) == 0

  def clean(self):
    # Ensure both inputs belong to the same target_dataset.
    if self.left_input_id and self.left_input.target_dataset_id != self.target_dataset_id:
      raise ValidationError({"left_input": "left_input must belong to the same target_dataset."})

    if self.right_input_id and self.right_input.target_dataset_id != self.target_dataset_id:
      raise ValidationError({"right_input": "right_input must belong to the same target_dataset."})

    # Prevent self-joins on the same input.
    if self.left_input_id and self.right_input_id and self.left_input_id == self.right_input_id:
      raise ValidationError({"right_input": "right_input must differ from left_input."})

    # CROSS join multiplicity is already defined by the Cartesian join itself.
    # Do not duplicate that fact in relationship_type.
    if (self.join_type or "").lower().strip() == "cross" and self.relationship_type:
      raise ValidationError({
        "relationship_type": "CROSS joins must not define a relationship type."
      })

    # CROSS join must not have predicates (enforced in predicate.clean too, but nice to keep here).
    # Note: At clean() time predicates might not be saved yet; builder should enforce as well.
    return super().clean()

  def __str__(self):
    def _upstream_name(inp):
      # For TargetDatasetInput: prefer upstream_target_dataset, then source_dataset
      utd = getattr(inp, "upstream_target_dataset", None)
      if utd is not None:
        return utd.target_dataset_name
      sd = getattr(inp, "source_dataset", None)
      if sd is not None:
        return sd.source_dataset_name
      # Fallback: if __str__ is "X -> Y", take left part
      s = str(inp)
      if "->" in s:
        return s.split("->", 1)[0].strip()
      return s

    left = _upstream_name(self.left_input) if self.left_input_id else "?"
    right = _upstream_name(self.right_input) if self.right_input_id else "?"
    return f"{self.join_type} join ({left} -> {right})"


# -------------------------------------------------------------------
# TargetDatasetJoinPredicate
# -------------------------------------------------------------------
class TargetDatasetJoinPredicate(AuditFields):
  """
  Structured join predicate to support intuitive authoring without requiring
  deep SQL knowledge.

  Expressions may be:
    - column references (e.g. country_code)
    - constants (e.g. 'DE', 1)
    - DSL blocks (e.g. {{ lower(country_code) }})
    - function expressions (e.g. lower(country_code))
  """
  join = models.ForeignKey("TargetDatasetJoin", on_delete=models.CASCADE, related_name="predicates",
  )
  ordinal_position = models.PositiveIntegerField(default=1,
    help_text=(
      "Predicate ordering. Predicates are combined with AND in this order (MVP).\n"
      "Example: 1) id equality, 2) valid_from <= date, 3) date < valid_to."
    ),
  )
  left_expr = models.TextField(
    help_text=(
      "Left-side expression.\n"
      "You can enter:\n"
      "  - a column name (recommended): address_id\n"
      "  - a constant: 'DE'\n"
      "  - a simple expression: lower(country_code)\n"
      "  - DSL block: {{ coalesce(country_code, 'DE') }}\n\n"
      "Tip: Usually you do NOT need to add table aliases. elevata can qualify references "
      "based on your configured upstream inputs."
    ),
  )
  operator = models.CharField(max_length=20, choices=OPERATOR_CHOICES, default="=",
    help_text=(
      "Comparison operator.\n"
      "Rules:\n"
      "  - BETWEEN uses right_expr (lower) + right_expr_2 (upper)\n"
      "  - IS NULL / IS NOT NULL do not use right_expr\n"
      "  - All other operators use right_expr\n\n"
      "Examples:\n"
      "  - customer_id = person_id\n"
      "  - country_code = 'DE'\n"
      "  - valid_from <= d.date\n"
      "  - d.date BETWEEN valid_from AND valid_to"
    ),
  )
  right_expr = models.TextField(blank=True, null=True,
    help_text=(
      "Right-side expression (required for most operators).\n"
      "Examples:\n"
      "  - a column name: person_id\n"
      "  - a constant: 'DE', 1\n"
      "  - a function call: date_trunc('day', ts)\n"
      "  - DSL block: {{ date_trunc('day', ts) }}\n"
    ),
  )
  right_expr_2 = models.TextField(blank=True, null=True,
    help_text=(
      "Second right-side expression (only for BETWEEN).\n"
      "Example:\n"
      "  d.date BETWEEN valid_from AND valid_to"
    ),
  )

  class Meta:
    db_table = "target_dataset_join_predicate"
    ordering = ["ordinal_position", "id"]
    constraints = [
      models.UniqueConstraint(
        fields=["join", "ordinal_position"],
        name="uniq_join_predicate_order",
      ),
    ]

  def clean(self):
    # CROSS joins must not have predicates.
    if self.join_id and self.join.join_type == "cross":
      raise ValidationError("CROSS JOIN must not define predicates.")

    op = self.operator

    unary_ops = {"IS NULL", "IS NOT NULL"}
    between_ops = {"BETWEEN"}
    binary_ops = {
      "=", "!=", "<", "<=", ">", ">=", "LIKE", "IN"
    }

    if op in unary_ops:
      if self.right_expr or self.right_expr_2:
        raise ValidationError({"right_expr": "Unary operator must not have right_expr."})

    if op in binary_ops:
      if not (self.right_expr and str(self.right_expr).strip()):
        raise ValidationError({"right_expr": "Binary operator requires right_expr."})
      if self.right_expr_2:
        raise ValidationError({"right_expr_2": "Binary operator must not have right_expr_2."})

    if op in between_ops:
      if not (self.right_expr and str(self.right_expr).strip()):
        raise ValidationError({"right_expr": "BETWEEN requires right_expr (lower bound)."})
      if not (self.right_expr_2 and str(self.right_expr_2).strip()):
        raise ValidationError({"right_expr_2": "BETWEEN requires right_expr_2 (upper bound)."})

    if self.join_id:
      from metadata.generation.join_contract import authored_join_predicate_errors
      errors = authored_join_predicate_errors(self)
      if errors:
        raise ValidationError(errors)

    return super().clean()

  def __str__(self):
    return f"{self.join_id}: {self.left_expr} {self.operator} {self.right_expr or ''}".strip()


# -------------------------------------------------------------------
# TargetDatasetOwnership
# -------------------------------------------------------------------
class TargetDatasetOwnership(AuditFields):
  target_dataset = models.ForeignKey("TargetDataset", on_delete=models.CASCADE, related_name="target_dataset_ownerships",
    help_text="The dataset for which an owner is declared."
  )
  person = models.ForeignKey("Person", on_delete=models.PROTECT, related_name="target_dataset_ownerships",
    help_text="The person who has the ownership for the dataset."
  )
  role = models.CharField(max_length=20, choices=ROLE_CHOICES,
    help_text="The role which the person has on the dataset."
  )
  is_primary_owner = models.BooleanField(default=False,
    help_text="If checked, this is the primary ownership."
  )
  since = models.DateField(blank=True, null=True,
    help_text="The date from which the ownership will start."
  )
  until = models.DateField(blank=True, null=True,
    help_text="The date on which the ownership will end."
  )
  remark = models.CharField(max_length=255, blank=True, null=True,
    help_text="Optional remarks concerning the ownership."
  )

  class Meta:
    db_table = "target_dataset_ownership"
    constraints = [models.UniqueConstraint(fields=["target_dataset", "person", "role"], name="unique_target_dataset_ownership")]
    ordering = ["-is_primary_owner", "target_dataset", "role", "since"]

  def __str__(self):
    return f"{self.target_dataset} · {self.person} ({self.role})"

# -------------------------------------------------------------------
# TargetColumn
# -------------------------------------------------------------------
class TargetColumn(AuditFields):
  target_dataset = models.ForeignKey(TargetDataset, on_delete=models.CASCADE, related_name="target_columns",
    help_text="The dataset this column belongs to."
  )
  # NOTE: Naming rules are enforced in forms.py (schema-dependent) and in health/validators.
  # Model field validators are static and cannot depend on target_schema.
  target_column_name = models.CharField(max_length=63,
    help_text="Final column name in snake_case. eg. 'customer_name', 'order_created_tms'."
  )
  ordinal_position = models.PositiveIntegerField(
    help_text="Column order within the dataset."
  )
  source_columns = models.ManyToManyField("SourceColumn", through="TargetColumnInput", 
    through_fields=("target_column", "source_column"), related_name="mapped_target_columns", blank=True,
    help_text="Which source columns contribute to this target column."
  )
  upstream_columns = models.ManyToManyField("self", through="TargetColumnInput",
    through_fields=("target_column", "upstream_target_column"), symmetrical=False,
    related_name="downstream_columns", blank=True,
    help_text=(
      "Which other target columns feed this target column as upstream "
      "instead of source columns."
    )
  )
  datatype = models.CharField(max_length=20, choices=DATATYPE_CHOICES,
    help_text="Logical / normalized datatype."
  )
  max_length = models.PositiveIntegerField(blank=True, null=True,
    help_text="How many characters the field may have."
  )
  decimal_precision = models.PositiveIntegerField(blank=True, null=True,
    help_text="If datatype decimal The decimal precision of the column."
  )
  decimal_scale = models.PositiveIntegerField(blank=True, null=True,
    help_text="If datatype decimal, the number of decimal places of the column."
  )
  nullable = models.BooleanField(default=True,
    help_text="Whether this column can be NULL in the final target dataset."
  )

  # NOTE:
  # system_role is the single source of truth for all system-managed columns
  # (surrogate keys, entity keys, row_hash, technical and versioning columns).
  # Do not infer semantics from naming conventions.
  system_role = models.CharField(max_length=30, choices=SYSTEM_COLUMN_ROLE_CHOICES, blank=True, default="",
    help_text=(
      'Semantic role for system-managed columns or declared business and adopted surrogate keys. Used to render technical columns reliably without relying on naming conventions and to support forensics. Declaring a key role does not generate a key or verify its uniqueness.'
    ),
  )
  portable_expression = models.JSONField(blank=True, null=True, editable=False,
    help_text=(
      "Expression used to calculate this target column. Its result becomes the target column value "
      "and replaces the original input value."
    ),
  )
  description = models.CharField(max_length=255, blank=True, null=True,
    help_text="Business description / semantic meaning of the column."
  )
  pii_level = models.CharField(max_length=30, choices=PII_LEVEL_CHOICES, default="none",
    help_text="PII classification of this column, if applicable."
  )
  remark = models.CharField(max_length=255, blank=True, null=True,
    help_text="Free-form notes."
  )
  sensitivity = models.CharField(max_length=30, choices=SENSITIVITY_CHOICES, default="public",
    help_text="Sensitivity classification for this column (e.g. public, confidential, restricted)."
  )
  lineage_origin = models.CharField(max_length=20, choices=LINEAGE_ORIGIN_CHOICES, default="direct",
    help_text="How this column is derived: direct source field, derived calculation, lookup join, constant, etc."
  )
  surrogate_expression = models.TextField(blank=True, null=True,
    help_text="Platform-neutral expression used to generate the surrogate key (e.g. hash256)."
  )
  profiling_stats = models.JSONField(blank=True, null=True, 
    help_text=(
      "Optional summarized profiling statistics for this column, stored as JSON. "
      "Use valid JSON syntax (key-value pairs). Example: "
      '{"null_rate": 0.02, "distinct_count": 123, "top_values": ["A", "B", "C"]}'
    )
  )
  active = models.BooleanField(default=True, 
    help_text=(
      "If unchecked, this column is deprecated. It remains in metadata for lineage "
      "and documentation but should not be generated, deployed, or used for new models."
    )
  )
  retired_at = models.DateTimeField(blank=True, null=True,
    help_text=(
      "Optional timestamp when this column was marked as inactive. "
      "Automatically set when active is unchecked."
    )
  )
  lineage_key = models.CharField(max_length=255, null=True, blank=True, db_index=True,
    help_text=(
      "Stable technical key used by the generator to identify this column "
      "by its source lineage instead of its physical name. "
      "Ensures that renaming target_column_name does not create duplicates."
    ),
  )
  former_names = models.JSONField(blank=True, default=list,
    help_text=(
      "List of previous physical column names for this TargetColumn. "
      "Used by materialization sync to detect renames and emit RENAME COLUMN "
      "instead of ADD COLUMN. Technical governance field; do not edit manually."
    ),
  )
  is_system_managed = models.BooleanField(default=False,
    help_text="If checked, this column is managed by the system and core attributes are locked."
  )

  class Meta:
    db_table = "target_column"
    constraints = [
      models.UniqueConstraint(
        fields=["target_dataset", "target_column_name"],
        name="unique_target_column"
      ),
      models.UniqueConstraint(
        fields=["target_dataset", "ordinal_position"],
        name="unique_target_column_position"
      ),
    ]
    ordering = ["target_dataset", "ordinal_position"]
    verbose_name_plural = "Target Columns"

  @property
  def is_protected_name(self) -> bool:
    """Lock system-generated technical names, not declared curated key roles."""
    if not self.is_system_managed:
      return False
    return (self.system_role or "") in {
      "surrogate_key", "foreign_key", "entity_key", "row_hash",
      "load_run_id", "loaded_at", "version_started_at", "version_ended_at",
      "version_state", "inferred_member", "default_member",
    }

  @property
  def has_portable_expression(self) -> bool:
    """Return whether a portable expression contract is defined."""
    return self.portable_expression is not None

  @property
  def portable_expression_display(self) -> str:
    """Return a concise user-facing representation of the portable expression."""
    if not self.portable_expression:
      return ""
    from metadata.rendering.portable_expression import format_expression_contract
    return format_expression_contract(self.portable_expression)

  def __str__(self):
    return display_key(self.target_dataset, self.target_column_name)

  def save(self, *args, **kwargs):
    # Only set an ordinal_position if neither pk exists nor a value is set.
    if not self.pk and not self.ordinal_position:
      max_ord = (
        TargetColumn.objects
        .filter(target_dataset=self.target_dataset)
        .aggregate(m=Max("ordinal_position"))
        .get("m") or 0
      )
      self.ordinal_position = max_ord + 1

    # handle retired_at
    if not self.active and self.retired_at is None:
      self.retired_at = timezone.now()
    elif self.active:
      self.retired_at = None

    # A BK role change or rename changes the input contract of an optional
    # generated Bizcore SK. Do not affect Rawcore or adopted SKs.
    previous = None
    if self.pk:
      previous = TargetColumn.objects.filter(pk=self.pk).values(
        "system_role", "active", "target_column_name", "nullable"
      ).first()
    update_fields = kwargs.get("update_fields")
    if (previous and previous["nullable"] is False and self.nullable
        and (update_fields is None or "nullable" in update_fields)
        and self.target_dataset.target_schema.short_name == "serving"):
      from metadata.services.semantic_nullability import validate_semantic_column_nullability
      validate_semantic_column_nullability(self)
    was_bk = bool(previous and previous["system_role"] == "business_key" and previous["active"])
    is_bk = self.system_role == "business_key" and self.active
    previous_name = previous["target_column_name"] if previous else None
    relevant = (was_bk != is_bk) or (was_bk and is_bk and previous_name != self.target_column_name)
    layer = self.target_dataset.target_schema.short_name if relevant else None
    if relevant and layer == "bizcore":
      from metadata.services.bizcore_surrogate_keys import reconcile_generated_bizcore_sk
      with transaction.atomic():
        super().save(*args, **kwargs)
        reason = None
        if was_bk and not is_bk:
          reason = (
            "Removing this Business Key component"
            if self.system_role != "business_key"
            else "Deactivating this Business Key column"
          )
        reconcile_generated_bizcore_sk(
          self.target_dataset_id, lost_bk=was_bk and not is_bk, removal_reason=reason,
        )
    else:
      super().save(*args, **kwargs)

  def delete(self, *args, **kwargs):
    # Used by ordinary CRUD. Query Builder bulk deletion explicitly reconciles
    # in the same transaction (QuerySet.delete() skips the model override).
    from metadata.services.bizcore_surrogate_keys import reconcile_generated_bizcore_sk
    was_bk = self.active and self.system_role == "business_key"
    layer = self.target_dataset.target_schema.short_name if was_bk else None
    if was_bk and layer == "bizcore":
      with transaction.atomic():
        reconcile_generated_bizcore_sk(
          self.target_dataset_id, lost_bk=True,
          removal_reason="Deleting this Business Key column",
        )
        return super().delete(*args, **kwargs)
    return super().delete(*args, **kwargs)

  def clean(self):
    if self.pk and self.nullable and self.target_dataset_id and self.target_dataset.target_schema.short_name == "serving":
      from metadata.services.semantic_nullability import validate_semantic_column_nullability
      validate_semantic_column_nullability(self)
    role = (self.system_role or "").strip()
    if role and not self.is_system_managed:
      # Curated roles are explicit declarations on existing output columns.
      # All other technical roles remain owned by the generator.
      schema = getattr(getattr(self, "target_dataset", None), "target_schema", None)
      layer = getattr(schema, "short_name", None)
      if role not in {"business_key", "surrogate_key"} or layer not in {"bizcore", "serving"} or not self.pk:
        raise ValidationError(
          "system_role can only be set on system-managed columns."
        )
      if role == "surrogate_key" and (self.surrogate_expression or "").strip():
        raise ValidationError({"surrogate_expression": "An adopted surrogate key must not define a generation expression."})
    if role == "surrogate_key" and self.active and self.target_dataset_id:
      other_keys = TargetColumn.objects.filter(
        target_dataset_id=self.target_dataset_id, system_role="surrogate_key", active=True,
      )
      if self.pk:
        other_keys = other_keys.exclude(pk=self.pk)
      if other_keys.exists():
        raise ValidationError({"system_role": "Only one active surrogate key is permitted per dataset."})
    if self.portable_expression is not None:
      from metadata.rendering.portable_expression import (
        PortableExpressionError,
        normalize_expression_contract,
      )
      try:
        self.portable_expression = normalize_expression_contract(self.portable_expression)
      except PortableExpressionError as exc:
        raise ValidationError({"portable_expression": str(exc)}) from exc


# -------------------------------------------------------------------
# DatasetGrain
# -------------------------------------------------------------------
class DatasetGrain(AuditFields):
  target_dataset = models.OneToOneField(
    TargetDataset,
    on_delete=models.CASCADE,
    related_name="grain_contract",
    help_text=(
      "Structured analytical Grain Contract for this TargetDataset. "
      "Grain remains optional until a semantic capability requires a confirmed contract."
    ),
  )
  name = models.CharField(max_length=100, blank=True, default="",
    help_text=(
      "Business name of the analytical observation level, for example 'Order Line'. "
      "Migrated descriptive notes do not automatically define a Grain name."
    ),
  )
  description = models.CharField(max_length=255, blank=True, default="",
    help_text="Optional business description of the dataset Grain.",
  )
  status = models.CharField(max_length=20, choices=GRAIN_STATUS_CHOICES, default="undefined",
    help_text=(
      "Lifecycle state of the structured Grain Contract: undefined, suggested, confirmed, "
      "or needs review."
    ),
  )
  provenance = models.CharField(max_length=20, choices=GRAIN_PROVENANCE_CHOICES, default="manual",
    help_text=(
      "How this Grain Contract originated: manual, inherited, derived, or migrated from "
      "the former descriptive Grain note."
    ),
  )

  class Meta:
    db_table = "dataset_grain"
    ordering = ["target_dataset"]
    verbose_name = "Dataset Grain"
    verbose_name_plural = "Dataset Grains"

  def __str__(self):
    label = (self.name or "").strip()
    if label:
      return f"{self.target_dataset} · {label}"
    return f"{self.target_dataset} · Grain"


# -------------------------------------------------------------------
# DatasetGrainComponent
# -------------------------------------------------------------------
class DatasetGrainComponent(AuditFields):
  grain = models.ForeignKey(
    DatasetGrain,
    on_delete=models.CASCADE,
    related_name="components",
    help_text="Dataset Grain Contract this component belongs to.",
  )
  target_column = models.ForeignKey(
    TargetColumn,
    on_delete=models.PROTECT,
    related_name="grain_components",
    help_text=(
      "TargetColumn participating in the analytical Grain. Component display order follows "
      "the canonical TargetColumn ordinal position."
    ),
  )

  class Meta:
    db_table = "dataset_grain_component"
    constraints = [
      models.UniqueConstraint(
        fields=["grain", "target_column"],
        name="unique_dataset_grain_component",
      ),
    ]
    ordering = ["target_column__ordinal_position", "target_column__id"]
    verbose_name = "Dataset Grain Component"
    verbose_name_plural = "Dataset Grain Components"

  def clean(self):
    super().clean()
    if (
      self.grain_id
      and self.target_column_id
      and self.grain.target_dataset_id != self.target_column.target_dataset_id
    ):
      raise ValidationError({
        "target_column": "Grain components must belong to the Grain TargetDataset."
      })

  def __str__(self):
    return f"{self.grain} · {self.target_column.target_column_name}"




# -------------------------------------------------------------------
# CalendarDefinition
# -------------------------------------------------------------------
class CalendarDefinition(AuditFields):
  logical_key = models.UUIDField(default=uuid.uuid4, unique=True, editable=False,
    help_text="Stable portable identity of the generated Calendar definition.",
  )
  name = models.CharField(max_length=100, unique=True)
  description = models.CharField(max_length=255, blank=True, default="")
  range_mode = models.CharField(
    max_length=20, choices=CALENDAR_RANGE_MODE_CHOICES, default="rolling",
  )
  past_years = models.PositiveSmallIntegerField(null=True, blank=True, default=10)
  future_years = models.PositiveSmallIntegerField(null=True, blank=True, default=3)
  start_year = models.PositiveSmallIntegerField(null=True, blank=True)
  end_year = models.PositiveSmallIntegerField(null=True, blank=True)
  retention = models.CharField(
    max_length=20, choices=CALENDAR_RETENTION_CHOICES, default="keep_history",
  )
  fiscal_enabled = models.BooleanField(default=False)
  fiscal_start_month = models.PositiveSmallIntegerField(null=True, blank=True)
  generated_dataset = models.OneToOneField(
    TargetDataset, on_delete=models.PROTECT, null=True, blank=True,
    related_name="calendar_definition",
    help_text="Existing Bizcore Dimension dataset owned by this Calendar definition.",
  )
  active = models.BooleanField(default=True)
  retired_at = models.DateTimeField(null=True, blank=True)

  class Meta:
    db_table = "calendar_definition"
    ordering = ["name"]
    constraints = [
      models.CheckConstraint(
        condition=(
          Q(range_mode="rolling", past_years__isnull=False, future_years__isnull=False,
            start_year__isnull=True, end_year__isnull=True)
          | Q(range_mode="fixed", start_year__isnull=False, end_year__isnull=False,
            past_years__isnull=True, future_years__isnull=True)
        ), name="calendar_definition_range_fields",
      ),
      models.CheckConstraint(
        condition=(
          Q(fiscal_enabled=False, fiscal_start_month__isnull=True)
          | Q(fiscal_enabled=True, fiscal_start_month__gte=1, fiscal_start_month__lte=12)
        ), name="calendar_definition_fiscal_fields",
      ),
    ]

  def __str__(self):
    return self.name

  def clean(self):
    super().clean()
    errors = {}
    if self.range_mode == "rolling":
      if self.past_years is None or self.future_years is None:
        errors["range_mode"] = "Rolling Calendar requires past and future years."
      if self.start_year is not None or self.end_year is not None:
        errors["start_year"] = "Clear fixed years for Rolling Calendar."
    elif self.range_mode == "fixed":
      if self.start_year is None or self.end_year is None:
        errors["range_mode"] = "Fixed Calendar requires start and end years."
      elif self.start_year > self.end_year:
        errors["end_year"] = "End year must not precede start year."
      if self.past_years is not None or self.future_years is not None:
        errors["past_years"] = "Clear rolling years for Fixed Calendar."
    else:
      errors["range_mode"] = "Choose Rolling or Fixed Calendar."
    if self.fiscal_enabled and (self.fiscal_start_month is None or not 1 <= self.fiscal_start_month <= 12):
      errors["fiscal_start_month"] = "Choose a fiscal start month from 1 to 12."
    if not self.fiscal_enabled and self.fiscal_start_month is not None:
      errors["fiscal_start_month"] = "Disable fiscal month when fiscal Calendar is off."
    if self.generated_dataset_id and (
        self.generated_dataset.target_schema.short_name != "bizcore"
        or self.generated_dataset.biz_entity_role != "dimension"):
      errors["generated_dataset"] = "Choose an existing Bizcore Dimension TargetDataset."
    if errors:
      raise ValidationError(errors)

  def save(self, *args, **kwargs):
    if not self.active and self.retired_at is None:
      self.retired_at = timezone.now()
    elif self.active:
      self.retired_at = None
    super().save(*args, **kwargs)


# -------------------------------------------------------------------
# SemanticLayer
# -------------------------------------------------------------------
class SemanticLayer(AuditFields):
  """One portable configuration for the entire Semantic Layer."""

  GLOBAL_SCOPE = "global"
  scope = models.CharField(max_length=16, default=GLOBAL_SCOPE, unique=True, editable=False)
  use_consumer_keys = models.BooleanField(default=False,
    help_text="Request integer Consumer Keys for eligible Semantic Layer relationships.",
  )

  class Meta:
    db_table = "semantic_layer"
    verbose_name = "Semantic Layer"
    verbose_name_plural = "Semantic Layers"
    default_permissions = ("view", "change")
    constraints = [
      models.CheckConstraint(condition=Q(scope="global"), name="semantic_layer_global_scope"),
    ]

  def __str__(self):
    return "Semantic Layer"

  @classmethod
  def current(cls):
    # A missing row (e.g. following an older portable snapshot) is disabled.
    # This accessor is deliberately read-only.
    return cls.objects.filter(scope=cls.GLOBAL_SCOPE).first() or cls()


# -------------------------------------------------------------------
# ConsumerKeyMapping
# -------------------------------------------------------------------
class ConsumerKeyMapping(AuditFields):
  """Durable identity of a Bizcore-owned Consumer Key mapping.

  The row is a portable architecture definition, not an allocation ledger.
  Demand and warehouse readiness are deliberately not persisted here.
  """
  logical_key = models.UUIDField(default=uuid.uuid4, unique=True, editable=False,
    help_text="Stable portable identity of this Consumer Key Mapping.")
  owner_column = models.OneToOneField(
    TargetColumn, on_delete=models.SET_NULL, null=True, blank=True,
    related_name="consumer_key_mapping", editable=False,
    help_text="Owning Bizcore Surrogate Key. A detached mapping is retained and never reassigned by the planner.",
  )
  active = models.BooleanField(default=True,
    help_text="Architecture lifecycle flag, independent of current Semantic Layer demand.")
  retired_at = models.DateTimeField(blank=True, null=True,
    help_text="Time when this mapping definition was retired by the architecture lifecycle.")

  class Meta:
    db_table = "consumer_key_mapping"
    verbose_name = "Consumer Key Mapping"
    verbose_name_plural = "Consumer Key Mappings"
    default_permissions = ("view",)
    ordering = ["logical_key"]

  def __str__(self):
    return str(self.logical_key)

  def clean(self):
    super().clean()
    if self.owner_column_id and self.owner_column.target_dataset.target_schema.short_name != "bizcore":
      raise ValidationError({"owner_column": "A Consumer Key Mapping must belong to a Bizcore field."})

  def save(self, *args, **kwargs):
    if self.pk:
      previous = type(self).objects.filter(pk=self.pk).values("logical_key", "owner_column_id").first()
      if previous:
        if previous["logical_key"] != self.logical_key:
          raise ValidationError("A Consumer Key Mapping identity is immutable.")
        if self.owner_column_id is not None and previous["owner_column_id"] != self.owner_column_id:
          raise ValidationError("A Consumer Key Mapping cannot be assigned to a different owner.")
    if not self.active and self.retired_at is None:
      self.retired_at = timezone.now()
    elif self.active:
      self.retired_at = None
    super().save(*args, **kwargs)


# -------------------------------------------------------------------
# SemanticDomain
# -------------------------------------------------------------------
class SemanticDomain(AuditFields):
  logical_key = models.UUIDField(default=uuid.uuid4, unique=True, editable=False,
    help_text="Stable portable identity of this Semantic Domain.",
  )
  name = models.CharField(max_length=100, unique=True,
    help_text="Business name of the analysis area.",
  )
  description = models.CharField(max_length=255, blank=True, default="",
    help_text="Optional explanation of this analysis area.",
  )
  active = models.BooleanField(default=True,
    help_text="Whether this Semantic Domain is active.",
  )
  retired_at = models.DateTimeField(blank=True, null=True,
    help_text="Set when the Semantic Domain is retired; cleared on reactivation.",
  )

  class Meta:
    db_table = "semantic_domain"
    ordering = ["name"]
    verbose_name = "Semantic Domain"
    verbose_name_plural = "Semantic Domains"

  def __str__(self):
    return self.name

  def save(self, *args, **kwargs):
    if not self.active and self.retired_at is None:
      self.retired_at = timezone.now()
    elif self.active:
      self.retired_at = None
    super().save(*args, **kwargs)


# -------------------------------------------------------------------
# SemanticModel
# -------------------------------------------------------------------
class SemanticModel(AuditFields):
  logical_key = models.UUIDField(default=uuid.uuid4, unique=True, editable=False,
    help_text="Stable portable identity of this Semantic Model.",
  )
  domain = models.ForeignKey(
    SemanticDomain,
    on_delete=models.SET_NULL,
    null=True,
    blank=True,
    related_name="semantic_models",
    help_text="Optional business analysis area containing this model.",
  )
  fact_dataset = models.ForeignKey(
    TargetDataset,
    on_delete=models.PROTECT,
    related_name="fact_semantic_models",
    help_text="One Serving dataset providing this model's facts and confirmed Grain.",
  )
  name = models.CharField(max_length=100,
    help_text="Business name of this single-fact Semantic Model.",
  )
  description = models.CharField(max_length=255, blank=True, default="",
    help_text="Optional explanation of the analytical context.",
  )
  active = models.BooleanField(default=True,
    help_text="Whether this Semantic Model is active (semantic validity is validated separately).",
  )
  retired_at = models.DateTimeField(blank=True, null=True,
    help_text="Set when the Semantic Model is inactive; cleared on activation.",
  )

  class Meta:
    db_table = "semantic_model"
    ordering = ["name"]
    verbose_name = "Semantic Model"
    verbose_name_plural = "Semantic Models"
    constraints = [
      models.UniqueConstraint(
        fields=["domain", "name"],
        condition=Q(domain__isnull=False),
        name="unique_semantic_model_domain_name",
      ),
      models.UniqueConstraint(
        fields=["name"],
        condition=Q(domain__isnull=True),
        name="unique_semantic_model_unassigned_name",
      ),
    ]

  def __str__(self):
    return self.name

  def save(self, *args, **kwargs):
    if not self.active and self.retired_at is None:
      self.retired_at = timezone.now()
    elif self.active:
      self.retired_at = None
    super().save(*args, **kwargs)


# -------------------------------------------------------------------
# SemanticDimension
# -------------------------------------------------------------------
class SemanticDimension(AuditFields):
  logical_key = models.UUIDField(default=uuid.uuid4, unique=True, editable=False,
    help_text="Stable identity for environment promotion and renaming.",
  )
  name = models.CharField(max_length=100, unique=True,
    help_text="Reusable business dimension name.",
  )
  description = models.CharField(max_length=255, blank=True, default="")
  source_dataset = models.ForeignKey(
    TargetDataset, on_delete=models.PROTECT, related_name="semantic_dimensions",
    help_text="Serving dataset publishing the Dimension's physical fields.",
  )
  label_column = models.ForeignKey(
    TargetColumn, on_delete=models.PROTECT, null=True, blank=True,
    related_name="semantic_dimension_labels",
    help_text="Optional field used to represent dimension members by a readable name or business identifier.",
  )
  active = models.BooleanField(default=True)
  retired_at = models.DateTimeField(blank=True, null=True)

  class Meta:
    db_table = "semantic_dimension"
    ordering = ["name"]
    constraints = [
      models.UniqueConstraint(
        fields=["source_dataset"], name="unique_sem_dimension_dataset",
        violation_error_message="This Serving dataset already has a Semantic Dimension.",
      ),
    ]

  def __str__(self):
    return self.name

  def save(self, *args, **kwargs):
    if not self.active and self.retired_at is None:
      self.retired_at = timezone.now()
    elif self.active:
      self.retired_at = None
    super().save(*args, **kwargs)

  def clean(self):
    super().clean()
    if self.label_column_id and self.source_dataset_id:
      if self.label_column.target_dataset_id != self.source_dataset_id:
        raise ValidationError({"label_column": "Select a field from this Dimension's Serving dataset."})
    if self.pk:
      from metadata.services.semantic_relationships import relationship_name_issues
      for model_id in self.relationships.filter(role="").values_list("semantic_model_id", flat=True).distinct():
        rows = [(r.dimension_id, self.name if r.dimension_id == self.pk else r.dimension.name, r.role)
                for r in SemanticRelationship.objects.filter(semantic_model_id=model_id).select_related("dimension")]
        if relationship_name_issues(rows):
          raise ValidationError({"name": "This name would conflict with an analytical Relationship name."})


# -------------------------------------------------------------------
# SemanticDimensionKeyComponent
# -------------------------------------------------------------------
class SemanticDimensionKeyComponent(AuditFields):
  dimension = models.ForeignKey(
    SemanticDimension, on_delete=models.CASCADE, related_name="key_components",
  )
  target_column = models.ForeignKey(
    TargetColumn, on_delete=models.PROTECT, related_name="semantic_dimension_key_components",
  )

  class Meta:
    db_table = "semantic_dimension_key_component"
    ordering = ["target_column__ordinal_position", "target_column__id"]
    constraints = [
      models.UniqueConstraint(fields=["dimension", "target_column"], name="unique_sem_dimension_key_component"),
    ]

  def clean(self):
    super().clean()
    if self.dimension_id and self.target_column_id:
      if self.dimension.source_dataset_id != self.target_column.target_dataset_id:
        raise ValidationError({"target_column": "Dimension keys must belong to the Dimension Serving dataset."})
    if self.target_column_id:
      from metadata.services.semantic_nullability import semantic_key_nullability_issue
      issue = semantic_key_nullability_issue(self.target_column, "Dimension key")
      if issue:
        raise ValidationError({"target_column": issue})


# -------------------------------------------------------------------
# SemanticDimensionAttribute
# -------------------------------------------------------------------
class SemanticDimensionAttribute(AuditFields):
  dimension = models.ForeignKey(
    SemanticDimension, on_delete=models.CASCADE, related_name="attributes",
  )
  target_column = models.ForeignKey(
    TargetColumn, on_delete=models.PROTECT, related_name="semantic_dimension_attributes",
  )

  class Meta:
    db_table = "semantic_dimension_attribute"
    ordering = ["target_column__ordinal_position", "target_column__id"]
    constraints = [
      models.UniqueConstraint(fields=["dimension", "target_column"], name="unique_sem_dimension_attribute"),
    ]

  def clean(self):
    super().clean()
    if self.dimension_id and self.target_column_id:
      if self.dimension.source_dataset_id != self.target_column.target_dataset_id:
        raise ValidationError({"target_column": "Dimension attributes must belong to the Dimension Serving dataset."})


# -------------------------------------------------------------------
# SemanticHierarchy
# -------------------------------------------------------------------
class SemanticHierarchy(AuditFields):
  logical_key = models.UUIDField(default=uuid.uuid4, unique=True, editable=False)
  dimension = models.ForeignKey(
    SemanticDimension, on_delete=models.CASCADE, related_name="hierarchies",
  )
  name = models.CharField(max_length=100)
  description = models.CharField(max_length=255, blank=True, default="")
  calendar_kind = models.CharField(
    max_length=20, choices=CALENDAR_HIERARCHY_KIND_CHOICES, blank=True, default="",
    help_text="Explicit Calendar hierarchy kind; empty for ordinary business hierarchies.",
  )

  class Meta:
    db_table = "semantic_hierarchy"
    ordering = ["dimension", "name"]
    constraints = [
      models.UniqueConstraint(fields=["dimension", "name"], name="unique_sem_hierarchy_dimension_name"),
    ]

  def __str__(self):
    return f"{self.dimension.name} · {self.name}"


# -------------------------------------------------------------------
# SemanticHierarchyLevel
# -------------------------------------------------------------------
class SemanticHierarchyLevel(AuditFields):
  logical_key = models.UUIDField(default=uuid.uuid4, unique=True, editable=False)
  hierarchy = models.ForeignKey(
    SemanticHierarchy, on_delete=models.CASCADE, related_name="levels",
  )
  name = models.CharField(max_length=100)
  label_column = models.ForeignKey(
    TargetColumn, on_delete=models.PROTECT, null=True, blank=True,
    related_name="semantic_hierarchy_level_labels",
  )
  ordinal_position = models.PositiveIntegerField(
    help_text="Ordered from detail (1) to coarser levels. Managed by the Hierarchy service.",
  )
  calendar_period = models.CharField(
    max_length=24, choices=CALENDAR_PERIOD_CHOICES, blank=True, default="",
    help_text="Typed Calendar period; empty for ordinary business hierarchy levels.",
  )

  class Meta:
    db_table = "semantic_hierarchy_level"
    ordering = ["hierarchy", "ordinal_position", "id"]
    constraints = [
      models.UniqueConstraint(fields=["hierarchy", "ordinal_position"], name="unique_sem_hierarchy_level_position"),
      models.UniqueConstraint(fields=["hierarchy", "name"], name="unique_sem_hierarchy_level_name"),
    ]

  def clean(self):
    super().clean()
    if self.hierarchy_id and self.label_column_id:
      if self.label_column.target_dataset_id != self.hierarchy.dimension.source_dataset_id:
        raise ValidationError({"label_column": "Select a label from this Hierarchy's Dimension Serving dataset."})


# -------------------------------------------------------------------
# SemanticHierarchyLevelKeyComponent
# -------------------------------------------------------------------
class SemanticHierarchyLevelKeyComponent(AuditFields):
  hierarchy_level = models.ForeignKey(
    SemanticHierarchyLevel, on_delete=models.CASCADE, related_name="key_components",
  )
  target_column = models.ForeignKey(
    TargetColumn, on_delete=models.PROTECT, related_name="semantic_hierarchy_level_key_components",
  )

  class Meta:
    db_table = "semantic_hierarchy_level_key_component"
    ordering = ["target_column__ordinal_position", "target_column__id"]
    constraints = [
      models.UniqueConstraint(fields=["hierarchy_level", "target_column"], name="unique_sem_hierarchy_level_key"),
    ]

  def clean(self):
    super().clean()
    if self.hierarchy_level_id and self.target_column_id:
      if self.target_column.target_dataset_id != self.hierarchy_level.hierarchy.dimension.source_dataset_id:
        raise ValidationError({"target_column": "Hierarchy level keys must belong to the Dimension Serving dataset."})
    if self.target_column_id:
      from metadata.services.semantic_nullability import semantic_key_nullability_issue
      issue = semantic_key_nullability_issue(self.target_column, "Hierarchy level key")
      if issue:
        raise ValidationError({"target_column": issue})


# -------------------------------------------------------------------
# SemanticRelationship
# -------------------------------------------------------------------
class SemanticRelationship(AuditFields):
  logical_key = models.UUIDField(default=uuid.uuid4, unique=True, editable=False,
    help_text="Stable portable identity of this Model-to-Dimension Relationship Role.",
  )
  semantic_model = models.ForeignKey(
    SemanticModel, on_delete=models.CASCADE, related_name="relationships",
    help_text="Semantic Model whose Fact Dataset supplies the source keys.",
  )
  dimension = models.ForeignKey(
    SemanticDimension, on_delete=models.PROTECT, related_name="relationships",
    help_text="Reusable Dimension being joined to the Fact Dataset.",
  )
  role = models.CharField(max_length=100, blank=True, default="",
    help_text="Specify a business role when the Dimension is used in different contexts within the same Semantic Model, for example Order Date or Delivery Date.",
  )
  cardinality = models.CharField(max_length=20, choices=RELATIONSHIP_TYPE_CHOICES,
    help_text="Multiplicity from Fact Dataset (source) to Dimension (target).",
  )

  class Meta:
    db_table = "semantic_relationship"
    ordering = ["semantic_model", "role", "id"]
    constraints = [
      models.UniqueConstraint(fields=["semantic_model", "role"],
        condition=~models.Q(role=""), name="unique_sem_relationship_model_role"),
      models.UniqueConstraint(fields=["semantic_model", "dimension"],
        condition=models.Q(role=""), name="unique_sem_relationship_unroled_dimension"),
    ]

  @property
  def analytical_name(self):
    return self.role or self.dimension.name

  def __str__(self):
    return f"{self.semantic_model.name} · {self.analytical_name}"

  def clean(self):
    super().clean()
    if self.semantic_model_id and self.semantic_model.fact_dataset.target_schema.short_name != "serving":
      raise ValidationError({"semantic_model": "The Semantic Model must publish a Serving Fact Dataset."})
    if self.dimension_id and self.dimension.source_dataset.target_schema.short_name != "serving":
      raise ValidationError({"dimension": "A Semantic Relationship must target a Serving Dimension."})
    self.role = (self.role or "").strip()
    if self.semantic_model_id and self.dimension_id:
      from metadata.services.semantic_relationships import relationship_name_issues
      peers = SemanticRelationship.objects.filter(semantic_model_id=self.semantic_model_id).exclude(pk=self.pk).select_related("dimension")
      rows = [(r.dimension_id, r.dimension.name, r.role) for r in peers]
      rows.append((self.dimension_id, self.dimension.name, self.role))
      issues = relationship_name_issues(rows)
      if issues:
        raise ValidationError({"role": issues})


# -------------------------------------------------------------------
# SemanticRelationshipComponent
# -------------------------------------------------------------------
class SemanticRelationshipComponent(AuditFields):
  relationship = models.ForeignKey(
    SemanticRelationship, on_delete=models.CASCADE, related_name="components",
  )
  source_column = models.ForeignKey(
    TargetColumn, on_delete=models.PROTECT,
    related_name="semantic_relationship_source_components",
    help_text="Column of the Semantic Model's Serving Fact Dataset.",
  )
  target_column = models.ForeignKey(
    TargetColumn, on_delete=models.PROTECT,
    related_name="semantic_relationship_target_components",
    help_text="Corresponding column of the Dimension's Serving Dataset.",
  )

  class Meta:
    db_table = "semantic_relationship_component"
    ordering = ["target_column__ordinal_position", "target_column__id"]
    constraints = [
      models.UniqueConstraint(fields=["relationship", "source_column"],
        name="unique_sem_rel_source_component"),
      models.UniqueConstraint(fields=["relationship", "target_column"],
        name="unique_sem_rel_target_component"),
    ]

  def clean(self):
    super().clean()
    if not self.relationship_id:
      return
    if self.source_column_id and self.source_column.target_dataset_id != self.relationship.semantic_model.fact_dataset_id:
      raise ValidationError({"source_column": "Select a column from this Model's Serving Fact Dataset."})
    if self.target_column_id and self.target_column.target_dataset_id != self.relationship.dimension.source_dataset_id:
      raise ValidationError({"target_column": "Select a column from this Relationship's Serving Dimension."})
    if self.target_column_id:
      from metadata.services.semantic_nullability import semantic_key_nullability_issue
      issue = semantic_key_nullability_issue(self.target_column, "Dimension-side Relationship key")
      if issue:
        raise ValidationError({"target_column": issue})


# -------------------------------------------------------------------
# SemanticMetric
# -------------------------------------------------------------------
class SemanticMetric(AuditFields):
  logical_key = models.UUIDField(default=uuid.uuid4, unique=True, editable=False,
    help_text="Stable portable identity of this Semantic Metric.",
  )
  semantic_model = models.ForeignKey(
    SemanticModel, on_delete=models.CASCADE, related_name="metrics",
    help_text="Semantic Model that owns the Metric.",
  )
  name = models.CharField(max_length=100,
    help_text="Business name of the Metric within its Semantic Model.",
  )
  description = models.CharField(max_length=255, blank=True, default="",
    help_text="Business definition of the Metric.",
  )
  metric_type = models.CharField(max_length=20, choices=SEMANTIC_METRIC_TYPE_CHOICES, default="base",
    help_text="Base Metrics aggregate a Serving column; Derived Metrics reference Metrics.",
  )
  source_column = models.ForeignKey(
    TargetColumn, on_delete=models.PROTECT, null=True, blank=True,
    related_name="semantic_metrics",
    help_text="Source Serving column for a Base Metric; blank for Derived Metrics.",
  )
  base_aggregation = models.CharField(
    max_length=30, choices=SEMANTIC_AGGREGATION_CHOICES, blank=True, default="",
    help_text="Structured aggregation for a Base Metric; blank for Derived Metrics.",
  )
  format = models.CharField(max_length=50, blank=True, default="",
    help_text="Consumer display format (for example, currency, percentage, or number).",
  )
  unit = models.CharField(max_length=50, blank=True, default="",
    help_text="Unit of measure, where applicable.",
  )
  active = models.BooleanField(default=True,
    help_text="Whether this Metric remains active. Semantic validity is evaluated separately.",
  )
  retired_at = models.DateTimeField(null=True, blank=True,
    help_text="Set on retirement and cleared on reactivation.",
  )

  class Meta:
    db_table = "semantic_metric"
    ordering = ["semantic_model", "name", "id"]
    constraints = [
      models.UniqueConstraint(fields=["semantic_model", "name"], name="unique_semantic_metric_model_name"),
      models.CheckConstraint(
        condition=(
          Q(metric_type="base", source_column__isnull=False) & ~Q(base_aggregation="")
          | Q(metric_type="derived", source_column__isnull=True, base_aggregation="")
        ),
        name="semantic_metric_type_fields_consistent",
      ),
    ]

  def __str__(self):
    return f"{self.semantic_model.name} · {self.name}"

  def clean(self):
    super().clean()
    if self.metric_type == "base":
      if not self.source_column_id:
        raise ValidationError({"source_column": "Choose a Serving source column for a Base Metric."})
      if not self.base_aggregation:
        raise ValidationError({"base_aggregation": "Choose the Base Metric aggregation."})
      if self.semantic_model_id and self.source_column.target_dataset_id != self.semantic_model.fact_dataset_id:
        raise ValidationError({"source_column": "Choose a column from this Model's Fact Dataset."})
    elif self.metric_type == "derived":
      if self.source_column_id or self.base_aggregation:
        raise ValidationError("Derived Metrics reference other Metrics and cannot use a physical source or aggregation.")

  def save(self, *args, **kwargs):
    if not self.active and self.retired_at is None:
      self.retired_at = timezone.now()
    elif self.active:
      self.retired_at = None
    super().save(*args, **kwargs)


# -------------------------------------------------------------------
# SemanticMetricRollupBehavior
# -------------------------------------------------------------------
class SemanticMetricRollupBehavior(AuditFields):
  metric = models.ForeignKey(
    SemanticMetric, on_delete=models.CASCADE, related_name="rollup_behaviors",
  )
  relationship = models.ForeignKey(
    SemanticRelationship, on_delete=models.CASCADE, related_name="metric_rollup_behaviors",
  )
  strategy = models.CharField(max_length=30, choices=SEMANTIC_ROLLUP_STRATEGY_CHOICES,
    help_text="Rollup behavior for this Metric along this Relationship Role.",
  )

  class Meta:
    db_table = "semantic_metric_rollup_behavior"
    ordering = ["metric", "relationship", "id"]
    constraints = [
      models.UniqueConstraint(fields=["metric", "relationship"], name="unique_sem_metric_role_rollup"),
    ]

  def __str__(self):
    return f"{self.metric} · {self.relationship.analytical_name}: {self.strategy}"

  def clean(self):
    super().clean()
    if self.metric_id and self.relationship_id:
      if self.metric.semantic_model_id != self.relationship.semantic_model_id:
        raise ValidationError({"relationship": "Choose a Relationship Role from the Metric's Model."})
      if self.metric.metric_type != "base":
        raise ValidationError({"metric": "Relationship Rollup Behavior belongs to a Base Metric."})


# -------------------------------------------------------------------
# SemanticMetricExpressionNode
# -------------------------------------------------------------------
class SemanticMetricExpressionNode(AuditFields):
  logical_key = models.UUIDField(default=uuid.uuid4, unique=True, editable=False,
    help_text="Stable identity of this expression node across promotions and edits.",
  )
  metric = models.ForeignKey(
    SemanticMetric, on_delete=models.CASCADE, related_name="expression_nodes",
    help_text="Derived Metric whose expression contains this node.",
  )
  parent = models.ForeignKey(
    "self", on_delete=models.CASCADE, null=True, blank=True, related_name="children",
    help_text="Parent operator; blank only for the expression root.",
  )
  ordinal_position = models.PositiveIntegerField(default=1,
    help_text="Operand order within one operator; managed by the expression service.",
  )
  node_type = models.CharField(max_length=30, choices=SEMANTIC_EXPRESSION_NODE_TYPE_CHOICES)
  referenced_metric = models.ForeignKey(
    SemanticMetric, on_delete=models.PROTECT, null=True, blank=True,
    related_name="referenced_by_expression_nodes",
  )
  literal_value = models.DecimalField(
    max_digits=38, decimal_places=12, null=True, blank=True,
  )

  class Meta:
    db_table = "semantic_metric_expression_node"
    ordering = ["metric", "parent_id", "ordinal_position", "id"]
    constraints = [
      models.UniqueConstraint(
        fields=["metric"], condition=Q(parent__isnull=True),
        name="unique_sem_metric_expr_root",
      ),
      models.UniqueConstraint(
        fields=["parent", "ordinal_position"],
        condition=Q(parent__isnull=False),
        name="unique_sem_metric_expr_operand",
      ),
      models.CheckConstraint(
        condition=(
          Q(node_type="metric_reference", referenced_metric__isnull=False, literal_value__isnull=True)
          | Q(node_type="literal", referenced_metric__isnull=True, literal_value__isnull=False)
          | Q(node_type__in=["add", "subtract", "multiply", "divide", "negate"],
              referenced_metric__isnull=True, literal_value__isnull=True)
        ),
        name="sem_metric_expr_payload",
      ),
    ]

  def clean(self):
    super().clean()
    if self.metric_id and self.metric.metric_type != "derived":
      raise ValidationError({"metric": "Expression nodes belong to a Derived Metric."})
    if self.parent_id:
      if self.parent_id == self.pk:
        raise ValidationError({"parent": "An expression node cannot parent itself."})
      if self.metric_id and self.parent.metric_id != self.metric_id:
        raise ValidationError({"parent": "Choose an expression parent from the same Metric."})
    if self.node_type == "metric_reference":
      if not self.referenced_metric_id or self.literal_value is not None:
        raise ValidationError("Metric References require a Metric and cannot contain a literal.")
    elif self.node_type == "literal":
      if self.literal_value is None or self.referenced_metric_id:
        raise ValidationError("Numeric Literals require a value and cannot reference a Metric.")
    elif self.node_type in {"add", "subtract", "multiply", "divide", "negate"}:
      if self.referenced_metric_id or self.literal_value is not None:
        raise ValidationError("Operators cannot contain a Metric reference or literal payload.")


# -------------------------------------------------------------------
# SemanticMetricContextOverride
# -------------------------------------------------------------------
class SemanticMetricContextOverride(AuditFields):
  metric_reference = models.ForeignKey(
    SemanticMetricExpressionNode, on_delete=models.CASCADE, related_name="context_overrides",
    help_text="Metric Reference whose evaluation context is overridden.",
  )
  relationship = models.ForeignKey(
    SemanticRelationship, on_delete=models.PROTECT, related_name="+",
    help_text="Relationship Role being preserved, coarsened, or removed.",
  )
  state = models.CharField(max_length=20, choices=SEMANTIC_CONTEXT_STATE_CHOICES)
  hierarchy = models.ForeignKey(
    SemanticHierarchy, on_delete=models.PROTECT, null=True, blank=True, related_name="+",
  )
  target_level = models.ForeignKey(
    SemanticHierarchyLevel, on_delete=models.PROTECT, null=True, blank=True, related_name="+",
  )

  class Meta:
    db_table = "semantic_metric_context_override"
    ordering = ["metric_reference", "relationship", "id"]
    constraints = [
      models.UniqueConstraint(fields=["metric_reference", "relationship"],
        name="unique_sem_metric_ref_role_ctx"),
      models.CheckConstraint(
        condition=(
          Q(state="roll_up", hierarchy__isnull=False, target_level__isnull=False)
          | Q(state__in=["current", "remove"], hierarchy__isnull=True, target_level__isnull=True)
        ),
        name="sem_metric_ctx_target_fields",
      ),
    ]

  def clean(self):
    super().clean()
    if self.metric_reference_id and self.metric_reference.node_type != "metric_reference":
      raise ValidationError({"metric_reference": "Context Overrides apply only to Metric Reference nodes."})
    if self.metric_reference_id and self.relationship_id:
      if self.metric_reference.metric.semantic_model_id != self.relationship.semantic_model_id:
        raise ValidationError({"relationship": "Choose a Relationship Role from the Derived Metric's Model."})
    if self.state == "roll_up":
      if not self.hierarchy_id or not self.target_level_id:
        raise ValidationError("ROLL_UP requires a Hierarchy and a target Level.")
      if self.hierarchy_id and self.relationship_id and self.hierarchy.dimension_id != self.relationship.dimension_id:
        raise ValidationError({"hierarchy": "Choose a Hierarchy belonging to the Relationship's Dimension."})
      if self.target_level_id and self.hierarchy_id and self.target_level.hierarchy_id != self.hierarchy_id:
        raise ValidationError({"target_level": "Choose a Level from the selected Hierarchy."})
    elif self.state in {"current", "remove"} and (self.hierarchy_id or self.target_level_id):
      raise ValidationError("CURRENT and REMOVE must not declare a Hierarchy or target Level.")



# -------------------------------------------------------------------
# SemanticMetricTimeContext
# -------------------------------------------------------------------
class SemanticMetricTimeContext(AuditFields):
  metric_reference = models.OneToOneField(
    SemanticMetricExpressionNode, on_delete=models.CASCADE, related_name="time_context",
    help_text="Metric Reference to be evaluated in a specific Calendar time context.",
  )
  relationship = models.ForeignKey(
    SemanticRelationship, on_delete=models.PROTECT, related_name="+",
    help_text="Calendar Relationship Role for this Metric Reference.",
  )
  hierarchy = models.ForeignKey(
    SemanticHierarchy, on_delete=models.PROTECT, related_name="+",
    help_text="Selected Calendar hierarchy (for example, Gregorian or Fiscal).",
  )
  range_strategy = models.CharField(
    max_length=30, choices=SEMANTIC_TIME_RANGE_CHOICES, default="current",
  )
  shift_strategy = models.CharField(
    max_length=30, choices=SEMANTIC_TIME_SHIFT_CHOICES, default="none",
  )
  rolling_count = models.PositiveIntegerField(null=True, blank=True,
    help_text="Number of Calendar periods for ROLLING.",
  )
  rolling_level = models.ForeignKey(
    SemanticHierarchyLevel, on_delete=models.PROTECT, null=True, blank=True,
    related_name="+", help_text="Calendar period level used by ROLLING.",
  )

  class Meta:
    db_table = "semantic_metric_time_context"
    ordering = ["metric_reference", "id"]
    constraints = [
      models.CheckConstraint(
        condition=(
          Q(range_strategy="rolling", rolling_count__gt=0, rolling_level__isnull=False)
          | (~Q(range_strategy="rolling") & Q(rolling_count__isnull=True, rolling_level__isnull=True))
        ),
        name="sem_metric_time_rolling_fields",
      ),
    ]

  def clean(self):
    super().clean()
    errors = {}
    if self.metric_reference_id and self.metric_reference.node_type != "metric_reference":
      errors["metric_reference"] = "Time Context applies only to Metric Reference nodes."
    if self.metric_reference_id and self.relationship_id:
      if self.metric_reference.metric.semantic_model_id != self.relationship.semantic_model_id:
        errors["relationship"] = "Choose a Relationship Role from the Derived Metric's Model."
    if self.relationship_id and self.hierarchy_id:
      if self.hierarchy.dimension_id != self.relationship.dimension_id:
        errors["hierarchy"] = "Choose a Hierarchy belonging to the Relationship's Dimension."
    if self.range_strategy == "rolling":
      if not self.rolling_count or not self.rolling_level_id:
        errors["rolling_count"] = "ROLLING requires a positive period count and a Calendar Level."
      elif self.hierarchy_id and self.rolling_level.hierarchy_id != self.hierarchy_id:
        errors["rolling_level"] = "Choose a rolling Level from the selected Calendar Hierarchy."
    elif self.rolling_count is not None or self.rolling_level_id:
      errors["rolling_count"] = "Only ROLLING uses a period count or Level."
    if errors:
      raise ValidationError(errors)


# -------------------------------------------------------------------
# TargetColumnInput
# -------------------------------------------------------------------
class TargetColumnInput(AuditFields):
  target_column = models.ForeignKey(TargetColumn, on_delete=models.CASCADE, related_name="input_links",
    help_text="The target column being populated."
  )
  # Either a direct source column...
  source_column = models.ForeignKey(SourceColumn, on_delete=models.PROTECT, null=True, blank=True, related_name="output_links",
    help_text="The original source column feeding this target column."
  )
  # ...or an upstream target column (Raw -> Stage -> Rawcore).
  upstream_target_column = models.ForeignKey(TargetColumn, on_delete=models.PROTECT, null=True, blank=True, related_name="downstream_column_inputs",
    help_text="If set, this target column is fed from another target column instead of a raw source column."
  )
  portable_expression = models.JSONField(blank=True, null=True, editable=False,
    help_text=(
      "Expression used to calculate this target column for this specific input mapping. "
      "Its result replaces the value from this input and takes precedence over the target column expression."
    ),
  )
  ordinal_position = models.PositiveIntegerField(default=1, 
    help_text=(
      "Priority / fallback order when multiple source systems "
      "feed the same target column. 1 = highest priority."
    )
  )
  active = models.BooleanField(default=True,
    help_text="If unchecked, kept for lineage/history but ignored going forward."
  )

  class Meta:
    db_table = "target_column_input"
    constraints = [
      models.UniqueConstraint(
        fields=["target_column", "source_column", "upstream_target_column"],
        name="unique_target_column_input_source"
      ),
      models.CheckConstraint(
        name="td_input_exactly_one_column_upstream",
        condition=(
          models.Q(source_column__isnull=False, upstream_target_column__isnull=True) |
          models.Q(source_column__isnull=True, upstream_target_column__isnull=False)
        ),
      )
    ]
    ordering = ["target_column", "ordinal_position"]

  def clean(self):
    if self.portable_expression is not None:
      from metadata.rendering.portable_expression import (
        PortableExpressionError,
        normalize_expression_contract,
      )
      try:
        self.portable_expression = normalize_expression_contract(self.portable_expression)
      except PortableExpressionError as exc:
        raise ValidationError({"portable_expression": str(exc)}) from exc

  @property
  def portable_expression_display(self) -> str:
    """Return a concise user-facing representation of the portable expression."""
    if not self.portable_expression:
      return ""
    from metadata.rendering.portable_expression import format_expression_contract
    return format_expression_contract(self.portable_expression)

  def __str__(self):
    """
    Human-readable representation of this column-level lineage.

    - If we have a source_column, show that.
    - Otherwise, if we have an upstream_target_column, show that.
    - Otherwise, show a dash.
    """
    if getattr(self, "source_column_id", None):
      src_label = str(self.source_column)
    elif getattr(self, "upstream_target_column_id", None):
      src_label = str(self.upstream_target_column)
    else:
      src_label = "—"
    return f"{src_label} -> {self.target_column}"


# -------------------------------------------------------------------
# TargetDatasetReference
# -------------------------------------------------------------------
class TargetDatasetReference(AuditFields):
  referencing_dataset = models.ForeignKey(TargetDataset, on_delete=models.CASCADE, related_name="outgoing_references",
    help_text="Child dataset that holds the foreign key."
  )
  referenced_dataset = models.ForeignKey(TargetDataset, on_delete=models.CASCADE, related_name="incoming_references",
    help_text="Parent dataset that defines the business entity / surrogate PK."
  )
  reference_prefix = models.CharField(max_length=10, blank=True, null=True, validators=[SHORT_NAME_VALIDATOR],
    help_text=(
      "If provided, forms the FK name in the child as <prefix>_<referenced_dataset>_key. "
      "Example: prefix 'billing' + referenced 'sap_customer' -> 'billing_sap_customer_key'."
    )
  )
  relationship_type = models.CharField(max_length=20, choices=RELATIONSHIP_TYPE_CHOICES, default="n_to_1",
    help_text="Type of relationship of this reference."
  )
  join_condition_hint = models.CharField(max_length=255, blank=True, null=True,
    help_text=(
      "Human/machine-readable join hint for lineage visualization. "
      "Example: 'child.billing_sap_customer_key = parent.sap_customer_key'."
    )
  )
  inferred_members_enabled = models.BooleanField(default=False,
    help_text=(
      "If enabled, controlled load execution may create inferred parent members "
      "for non-null child reference values that do not yet exist in the referenced "
      "dataset. Disabled by default because this mutates parent data during child "
      "loads."
    )
  )
  default_member_fallback_enabled = models.BooleanField(default=False,
    help_text=(
      "If enabled, controlled load execution may map unresolved child reference "
      "keys to the referenced dataset's default member. This keeps modeled "
      "references joinable for null, empty, incomplete, or otherwise unresolved "
      "child reference values. When inferred members are enabled, this fallback "
      "is automatically enabled as a modeling default, but it can be disabled "
      "explicitly afterwards."
    )
  )

  class Meta:
    db_table = "target_dataset_reference"
    constraints = [
      models.UniqueConstraint(
        fields=["referencing_dataset", "reference_prefix", "referenced_dataset"],
        name="unique_target_dataset_reference"
      )
    ]
    ordering = ["referencing_dataset", "reference_prefix", "referenced_dataset"]
    verbose_name_plural = "Target Dataset References"

  def __str__(self):
    parts = [
      f"{self.referencing_dataset} -> {self.referenced_dataset}",
      self.relationship_type,
    ]
    prefix = str(self.reference_prefix or "").strip()
    if prefix:
      parts.append(f"prefix: {prefix}")
    return " · ".join(parts)

  @staticmethod
  def _dataset_transport_key(dataset: TargetDataset) -> str:
    """
    Return the stable transport key for a target dataset.

    Generated datasets normally provide lineage_key. Manually modeled datasets
    fall back to their schema and physical dataset name. Local database IDs are
    intentionally excluded.
    """
    lineage_key = str(getattr(dataset, "lineage_key", "") or "").strip()
    if lineage_key:
      return lineage_key

    target_schema = getattr(dataset, "target_schema", None)
    schema_short_name = str(
      getattr(target_schema, "short_name", "") or ""
    ).strip()
    dataset_name = str(
      getattr(dataset, "target_dataset_name", "") or ""
    ).strip()
    return f"{schema_short_name}.{dataset_name}"

  @property
  def transport_key(self) -> str:
    """
    Return the canonical logical identity of this reference.
    """
    child_key = self._dataset_transport_key(self.referencing_dataset)
    parent_key = self._dataset_transport_key(self.referenced_dataset)
    prefix = str(self.reference_prefix or "").strip()
    return json.dumps(
      {
        "referencing_dataset": child_key,
        "reference_prefix": prefix,
        "referenced_dataset": parent_key,
      },
      sort_keys=True,
      ensure_ascii=False,
      separators=(",", ":"),
    )

  @property
  def child_fk_lineage_key(self) -> str:
    """
    Return the deterministic lineage key of the generated child FK column.
    """
    digest = hashlib.sha256(
      self.transport_key.encode("utf-8")
    ).hexdigest()
    return f"fk:{digest}"
  
  @property
  def missing_bk_components(self) -> list[str]:
    """
    Return parent BK column names that are not covered by any key component.

    This only checks the FK mapping coverage (components),
    not Stage lineage or expressions.
    """
    # All active BK columns on the parent dataset, in key order
    parent_bk_cols = list(
      self.referenced_dataset.target_columns
      .filter(system_role="business_key", active=True)
      .order_by("ordinal_position", "id")
      .values_list("target_column_name", flat=True)
    )

    # All parent BK columns that are actually mapped by components
    mapped_parent_cols = set(
      self.key_components
      .filter(to_column__isnull=False)
      .values_list("to_column__target_column_name", flat=True)
    )

    # Those parent BK columns that do not appear in the mapping
    return [name for name in parent_bk_cols if name not in mapped_parent_cols]

  @property
  def has_incomplete_bk_components(self) -> bool:
    """
    True if at least one parent BK column has no mapping component.
    """
    return bool(self.missing_bk_components)
  
  def validate_key_components(self) -> list[str]:
    """
    Return a list of missing parent BK column names.

    If empty, the mapping is complete.
    This method does NOT use an 'active' flag on components,
    because components are either present or deleted.
    """
    # All BK columns on the parent, in defined order
    parent_bk_names = list(
      self.referenced_dataset.target_columns
      .filter(system_role="business_key")
      .order_by("ordinal_position", "id")
      .values_list("target_column_name", flat=True)
    )

    # To-Columns that are mapped by components
    mapped_parent_bk_names = set(
      self.key_components
      .values_list("to_column__target_column_name", flat=True)
    )

    # Missing = parent BKs that are not mapped
    missing = [name for name in parent_bk_names if name not in mapped_parent_bk_names]
    return missing
  
  def get_child_fk_name(self) -> str:
    """
    Compute the FK column name on the child dataset.

    Convention:
      - Base name derived from the parent dataset (surrogate key name)
      - Optional prefix: <prefix>_<base_name>
    """
    # Parent dataset holds the surrogate key
    parent_ds = self.referenced_dataset

    # Base FK name like "<parent>_key"
    base_fk_name = naming.build_surrogate_key_name(
      parent_ds.target_dataset_name
    )

    # Optional prefix, e.g. "billing_sap_customer_key"
    if self.reference_prefix:
      return f"{self.reference_prefix}_{base_fk_name}"

    return base_fk_name

  def sync_child_fk_column(self):
    """
    Ensure the FK surrogate column exists and is up-to-date.

    Logic:
      1) Check if all required BK components exist
      2) If complete → build expression via builder (single source of truth)
      3) Create or update the FK column
      4) Mark as system-managed + foreign key column
    """

    reference = self
    child = reference.referencing_dataset

    # ----------------------------------------------------------------------
    # 1) Check BK completeness
    # ----------------------------------------------------------------------
    if self.has_incomplete_bk_components:
      return None

    # ----------------------------------------------------------------------
    # 2) Build final FK expression via central builder method
    # ----------------------------------------------------------------------
    fk_expression_sql = build_surrogate_fk_expression(reference)
    # builder returns either RawSql(...) or a ConcatExpression with correct .sql

    # ----------------------------------------------------------------------
    # 3) Determine FK column name
    # ----------------------------------------------------------------------
    fk_name = reference.get_child_fk_name()

    # Stable identity for the FK column, independent of renames.
    fk_lineage_key = reference.child_fk_lineage_key

    # Prefer lookup by lineage_key to avoid ambiguity when a child has multiple references.
    fk_col = TargetColumn.objects.filter(
      target_dataset=child,
      lineage_key=fk_lineage_key,
    ).first()

    if fk_col is None:
      # Prefer adopting an existing column with the target FK name.
      # This avoids duplicates when legacy data/tests pre-create the FK column.
      by_name = list(TargetColumn.objects.filter(
        target_dataset=child,
        target_column_name=fk_name,
      )[:2])

      if len(by_name) == 1:
        fk_col = by_name[0]
        fk_col.lineage_key = fk_lineage_key

      elif len(by_name) > 1:
        logger.warning(
          "FK sync ambiguous: multiple columns with fk_name; ref_id=%s child=%s fk_name=%s",
          getattr(reference, "id", None),
          getattr(child, "target_dataset_name", None),
          fk_name,
        )
        return None

      else:
        # Best-effort adoption for existing FK columns created before lineage_key was introduced.
        expr = fk_expression_sql.sql if hasattr(fk_expression_sql, "sql") else str(fk_expression_sql)
        candidates = list(TargetColumn.objects.filter(
          target_dataset=child,
          is_system_managed=True,
          system_role="foreign_key",
          lineage_origin="foreign_key",
          surrogate_expression=expr,
        )[:2])

        if len(candidates) == 1:
          fk_col = candidates[0]
          fk_col.lineage_key = fk_lineage_key

        elif len(candidates) > 1:
          logger.warning(
            "FK sync ambiguous: multiple FK columns match surrogate_expression; ref_id=%s child=%s expected_fk_name=%s",
            getattr(reference, "id", None),
            getattr(child, "target_dataset_name", None),
            fk_name,
          )
          return None

        else:
          fk_col = TargetColumn(
            target_dataset=child,
            target_column_name=fk_name,
            lineage_key=fk_lineage_key,
          )

    # If the computed FK name changed due to parent/child rename, rename the column in metadata
    # and keep former_names so the planner can produce RENAME_COLUMN.
    if fk_col.target_column_name != fk_name:
      former = list(fk_col.former_names or [])
      if fk_col.target_column_name and fk_col.target_column_name not in former:
        former.append(fk_col.target_column_name)
      fk_col.former_names = former
      fk_col.target_column_name = fk_name

    # ----------------------------------------------------------------------
    # 4) Update existing FK column
    # ----------------------------------------------------------------------
    fk_col.datatype = "STRING"
    fk_col.max_length = 64
    fk_col.nullable = True
    fk_col.is_system_managed = True
    fk_col.system_role = "foreign_key"
    fk_col.lineage_origin = "foreign_key"
    fk_col.surrogate_expression = (
      fk_expression_sql.sql
      if hasattr(fk_expression_sql, "sql")
      else str(fk_expression_sql)
    )

    fk_col.save()

    return fk_col

  def save(self, *args, **kwargs):
    inferred_was_enabled = False

    if self.pk:
      try:
        inferred_was_enabled = bool(
          type(self).objects
          .filter(pk=self.pk)
          .values_list("inferred_members_enabled", flat=True)
          .first()
        )
      except Exception:
        inferred_was_enabled = False

    should_enable_default_fallback = (
      bool(getattr(self, "inferred_members_enabled", False))
      and not inferred_was_enabled
      and not bool(getattr(self, "default_member_fallback_enabled", False))
    )

    if should_enable_default_fallback:
      self.default_member_fallback_enabled = True

      update_fields = kwargs.get("update_fields")
      if update_fields is not None:
        kwargs["update_fields"] = set(update_fields) | {
          "default_member_fallback_enabled",
        }

    super().save(*args, **kwargs)
    # Try to sync FK column whenever the reference itself changes.
    # This will only create/update the FK if the BK components are complete.
    try:
      # Keep outer transactions healthy if FK sync hits an IntegrityError.
      with transaction.atomic():
        self.sync_child_fk_column()

    except Exception:
      # defensive: FK-Sync should not force errors in normal save
      pass


  def delete(self, *args, **kwargs):
    """
    When deleting a reference, also remove the system-managed FK column on the child.
    Additionally, remove dependent historization columns/inputs (e.g. *_hist) that may
    PROTECT the FK via upstream references.
    """
    try:
      child = getattr(self, "referencing_dataset", None)

      # Ultra-safe guard:
      # Only do hist/downstream cleanup for Rawcore datasets that are actually historized.
      do_hist_cleanup = False
      try:
        if child is not None and child.target_schema.short_name == "rawcore" and bool(child.historize):
          do_hist_cleanup = True
      except Exception:
        do_hist_cleanup = False

      fk_lineage_key = self.child_fk_lineage_key
      fk_col = None
      if child is not None:
        fk_col = TargetColumn.objects.filter(
          target_dataset=child,
          lineage_key=fk_lineage_key,
        ).first()

      # Delete the reference row first (so UI state is consistent),
      # but keep cleanup in the same outer transaction if the caller uses one.
      super().delete(*args, **kwargs)

      if fk_col is None:
        return

      # If not historized rawcore, we still delete the FK column itself, but skip hist/downstream handling.
      # (Keeps behavior conservative outside historization.)

      # 1) Find downstream columns that depend on this FK as an upstream input
      # (most commonly: historization datasets like "<child>_hist").
      downstream_cols = list(
        TargetColumn.objects.filter(
          input_links__upstream_target_column=fk_col,
        ).select_related("target_dataset").distinct()
      )

      # 2) POLICY: Never drop columns in *_hist.
      # Detach inputs so FK is not protected anymore.
      # Additionally, if this is a historized rawcore dataset, HARD-deactivate downstream hist/FK columns.
      for c in downstream_cols:
        # Always detach the FK-upstream link on downstream columns
        try:
          TargetColumnInput.objects.filter(
            target_column=c,
            upstream_target_column=fk_col,
          ).delete()
        except Exception:
          pass

        if not do_hist_cleanup:
          continue

        ds = getattr(c, "target_dataset", None)
        role = (getattr(c, "system_role", "") or "").strip()
        is_hist_ds = ds.is_hist
        is_fk_role = (role == "foreign_key")

        if not (is_hist_ds or is_fk_role):
          continue

        # Hard deactivate (avoid any model save / signals reactivating)
        try:
          TargetColumn.objects.filter(pk=c.pk).update(
            active=False,
            retired_at=timezone.now(),
          )
        except Exception:
          pass

      # 3) As a last resort, delete any remaining inputs that reference the FK
      try:
        TargetColumnInput.objects.filter(upstream_target_column=fk_col).delete()
      except Exception:
        pass

      # 4) Now delete the FK column itself
      try:
        fk_col.delete()
      except Exception:
        pass

      # 5) Best-effort: re-sync hist metadata so orphan preservation can take effect
      try:
        if (
          child is not None
          and getattr(getattr(child, "target_schema", None), "short_name", None) == "rawcore"
          and bool(getattr(child, "historize", False))
        ):
          from metadata.generation.target_generation_service import TargetGenerationService
          svc = TargetGenerationService()
          svc.ensure_hist_dataset_for_rawcore(child)

      except Exception:
        pass

    except Exception:
      # Never block reference deletion due to cleanup issues
      try:
        super().delete(*args, **kwargs)
      except Exception:
        pass

# -------------------------------------------------------------------
# TargetDatasetReferenceComponent
# -------------------------------------------------------------------
class TargetDatasetReferenceComponent(AuditFields):
  reference = models.ForeignKey(TargetDatasetReference, on_delete=models.CASCADE, related_name="key_components",
    help_text="The parent-child relationship this mapping belongs to."
  )
  from_column = models.ForeignKey(TargetColumn, on_delete=models.PROTECT, related_name="fk_components_outgoing",
    help_text="Column on the referencing (child) dataset."
  )
  to_column = models.ForeignKey(TargetColumn, on_delete=models.PROTECT, related_name="fk_components_incoming",
    help_text="Column on the referenced (parent) dataset."
  )
  ordinal_position = models.PositiveIntegerField(default=1,
    help_text="Order for composite keys."
  )

  class Meta:
    db_table = "target_dataset_reference_component"
    constraints = [
      models.UniqueConstraint(
        fields=["reference", "from_column", "to_column"],
        name="unique_reference_parent_key_component"
      )
    ]
    ordering = ["reference", "ordinal_position"]
    verbose_name_plural = "Target Reference Components"

  def __str__(self):
    return f"{self.reference.referencing_dataset}.{self.from_column.target_column_name} -> {self.reference.referenced_dataset}.{self.to_column.target_column_name} (#{self.ordinal_position})"

  def save(self, *args, **kwargs):
    super().save(*args, **kwargs)
    # After each change to key components, re-evaluate FK completeness
    try:
      with transaction.atomic():
        self.reference.sync_child_fk_column()
    except Exception:
      pass

  def delete(self, *args, **kwargs):
    ref = self.reference
    super().delete(*args, **kwargs)
    # After deleting a component, FK might become incomplete – we currently
    # do not drop it, but we could extend sync_child_fk_column() if nötig.
    try:
      with transaction.atomic():
        ref.sync_child_fk_column()
    except Exception:
      pass
