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

import uuid

import django.db.models.deletion
from django.conf import settings
from django.db import migrations, models


def seed_semantic_layer(apps, schema_editor):
  layer = apps.get_model("metadata", "SemanticLayer")
  layer.objects.using(schema_editor.connection.alias).get_or_create(scope="global")


class Migration(migrations.Migration):
  dependencies = [
    migrations.swappable_dependency(settings.AUTH_USER_MODEL),
    ("metadata", "0018_business_semantics"),
  ]

  operations = [
    migrations.CreateModel(
      name="SemanticLayer",
      fields=[
        ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
        ("created_at", models.DateTimeField(auto_now_add=True, db_index=True)),
        ("updated_at", models.DateTimeField(auto_now=True, db_index=True)),
        ("created_by", models.ForeignKey(blank=True, editable=False, null=True, on_delete=django.db.models.deletion.SET_NULL, related_name="+", to=settings.AUTH_USER_MODEL)),
        ("updated_by", models.ForeignKey(blank=True, editable=False, null=True, on_delete=django.db.models.deletion.SET_NULL, related_name="+", to=settings.AUTH_USER_MODEL)),
        ("scope", models.CharField(default="global", editable=False, max_length=16, unique=True)),
        ("use_consumer_keys", models.BooleanField(default=False, help_text="Request integer Consumer Keys for eligible Semantic Layer relationships.")),
      ],
      options={
        "db_table": "semantic_layer",
        "verbose_name": "Semantic Layer",
        "verbose_name_plural": "Semantic Layers",
        "default_permissions": ("view", "change"),
        "constraints": [models.CheckConstraint(condition=models.Q(("scope", "global")), name="semantic_layer_global_scope")],
      },
    ),
    migrations.RunPython(seed_semantic_layer, migrations.RunPython.noop),
    migrations.CreateModel(
      name="ConsumerKeyMapping",
      fields=[
        ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
        ("created_at", models.DateTimeField(auto_now_add=True, db_index=True)),
        ("updated_at", models.DateTimeField(auto_now=True, db_index=True)),
        ("created_by", models.ForeignKey(blank=True, editable=False, null=True, on_delete=django.db.models.deletion.SET_NULL, related_name="+", to=settings.AUTH_USER_MODEL)),
        ("updated_by", models.ForeignKey(blank=True, editable=False, null=True, on_delete=django.db.models.deletion.SET_NULL, related_name="+", to=settings.AUTH_USER_MODEL)),
        ("logical_key", models.UUIDField(default=uuid.uuid4, editable=False, help_text="Stable portable identity of this Consumer Key Mapping.", unique=True)),
        ("owner_column", models.OneToOneField(blank=True, editable=False, help_text="Owning Bizcore Surrogate Key. A detached mapping is retained and never reassigned by the planner.", null=True, on_delete=django.db.models.deletion.SET_NULL, related_name="consumer_key_mapping", to="metadata.targetcolumn")),
        ("active", models.BooleanField(default=True, help_text="Architecture lifecycle flag, independent of current Semantic Layer demand.")),
        ("retired_at", models.DateTimeField(blank=True, help_text="Time when this mapping definition was retired by the architecture lifecycle.", null=True)),
      ],
      options={
        "db_table": "consumer_key_mapping",
        "verbose_name": "Consumer Key Mapping",
        "verbose_name_plural": "Consumer Key Mappings",
        "default_permissions": ("view",),
        "ordering": ["logical_key"],
      },
    ),
  ]
