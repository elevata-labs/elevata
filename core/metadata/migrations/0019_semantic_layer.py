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
  ]
