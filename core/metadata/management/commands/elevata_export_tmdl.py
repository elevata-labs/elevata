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

from pathlib import Path
from uuid import UUID

from django.core.exceptions import ValidationError
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from metadata.models import SemanticModel, System
from metadata.services.semantic_consumer_contract import build_semantic_consumer_contract
from metadata.services.semantic_tmdl_consumer_keys import prepare_tmdl_consumer_keys
from metadata.services.semantic_tmdl import (
  TMDLCompatibilityError, render_semantic_tmdl, semantic_tmdl_type_limitations,
)

from metadata.services.semantic_tmdl_binding import (
  target_tmdl_binding, target_binding_defaults, merge_binding_values,
)


class Command(BaseCommand):
  help = "Export a supported Semantic Model to a new TMDL script (trusted local operator)."

  def add_arguments(self, parser):
    parser.add_argument("--model-key", required=True, type=UUID)
    parser.add_argument("--target-system", help="Active modeled target; resolves binding from the active profile.")
    parser.add_argument("--server")
    parser.add_argument("--database")
    parser.add_argument("--catalog")
    parser.add_argument("--http-path")
    parser.add_argument("--dsn", help="DuckDB ODBC DSN configured on the Power BI client (Preview).")
    parser.add_argument("--output", required=True, type=Path)

  def handle(self, *args, **options):
    try:
      model = SemanticModel.objects.get(logical_key=options["model_key"])
      if options["target_system"]:
        system = System.objects.get(short_name=options["target_system"], active=True, is_target=True)
        binding = target_tmdl_binding(system)
        overrides = {key: options[key] for key in ("server", "database", "catalog", "http_path", "dsn") if options.get(key) is not None}
        if set(overrides) - {field.name for field in binding.fields}:
          raise TMDLCompatibilityError("Connection override is not supported by the selected target platform.")
        values = merge_binding_values(binding, target_binding_defaults(system, binding), overrides)
        with transaction.atomic():
          contract = build_semantic_consumer_contract(model)
          contract, consumer_key_evidence = prepare_tmdl_consumer_keys(contract, target=system, binding_values=values)
          script = render_semantic_tmdl(contract, binding=binding, binding_values=values)
        if binding.preview:
          self.stderr.write(self.style.WARNING(getattr(binding, "preview_notice", "Preview; native import and refresh not verified.")))
      else:
        if not options["server"] or not options["database"] or options["catalog"] or options["http_path"] or options.get("dsn"):
          raise TMDLCompatibilityError("Specify --target-system or explicit SQL Server --server and --database.")
        with transaction.atomic():
          contract = build_semantic_consumer_contract(model)
          contract, consumer_key_evidence = prepare_tmdl_consumer_keys(contract)
          script = render_semantic_tmdl(contract, server=options["server"], database=options["database"])
      if consumer_key_evidence:
        self.stdout.write(self.style.NOTICE(f"Verified Consumer Key substitution on the selected runtime target: {consumer_key_evidence['relationship_count']} relationship(s)."))
        if consumer_key_evidence.get("client_endpoint_override"):
          self.stderr.write(self.style.WARNING(
            "The Power BI endpoint differs from the resolved runtime connection or could not be matched to it. "
            "Confirm that it reaches the same warehouse before importing or refreshing the model."))
      for limitation in semantic_tmdl_type_limitations(contract):
        self.stderr.write(self.style.WARNING(limitation))
      with options["output"].open("x", encoding="utf-8", newline="\n") as stream:
        stream.write(script)
    except (SemanticModel.DoesNotExist, System.DoesNotExist, ValidationError, TMDLCompatibilityError, OSError) as exc:
      raise CommandError(str(exc)) from exc
    self.stdout.write(self.style.SUCCESS(f"Exported {options['output']}"))
