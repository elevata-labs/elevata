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

from metadata.models import SemanticModel
from metadata.services.semantic_consumer_contract import build_semantic_consumer_contract
from metadata.services.semantic_tmdl import (
  TMDLCompatibilityError, render_semantic_tmdl, semantic_tmdl_type_limitations,
)


class Command(BaseCommand):
  help = "Export a supported Semantic Model to a new TMDL script (trusted local operator)."

  def add_arguments(self, parser):
    parser.add_argument("--model-key", required=True, type=UUID)
    parser.add_argument("--server", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--output", required=True, type=Path)

  def handle(self, *args, **options):
    try:
      model = SemanticModel.objects.get(logical_key=options["model_key"])
      contract = build_semantic_consumer_contract(model)
      script = render_semantic_tmdl(contract, server=options["server"], database=options["database"])
      for limitation in semantic_tmdl_type_limitations(contract):
        self.stderr.write(self.style.WARNING(limitation))
      with options["output"].open("x", encoding="utf-8", newline="\n") as stream:
        stream.write(script)
    except (SemanticModel.DoesNotExist, ValidationError, TMDLCompatibilityError, OSError) as exc:
      raise CommandError(str(exc)) from exc
    self.stdout.write(self.style.SUCCESS(f"Exported {options['output']}"))
