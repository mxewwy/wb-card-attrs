"""Проверка api/: OpenAPI валиден, примеры событий проходят схемы, варианты совпадают с deploy/variants.

Запуск: make validate-api.
"""
import json
import pathlib
import sys

import yaml
from jsonschema import Draft202012Validator, FormatChecker
from openapi_spec_validator import validate

ROOT = pathlib.Path(__file__).resolve().parent.parent
errors = 0

validate(yaml.safe_load((ROOT / "api/openapi.yaml").read_text(encoding="utf-8")))
print("api/openapi.yaml: ok")

schema = json.loads((ROOT / "api/events.schema.json").read_text(encoding="utf-8"))
Draft202012Validator.check_schema(schema)
for name, sub in schema["$defs"].items():
    examples = sub.get("examples", [])
    validator = Draft202012Validator({"$ref": f"#/$defs/{name}", "$defs": schema["$defs"]}, format_checker=FormatChecker())
    for i, example in enumerate(examples):
        for err in validator.iter_errors(example):
            print(f"api/events.schema.json: {name}, пример {i + 1}: {err.message}")
            errors += 1
    if examples:
        print(f"api/events.schema.json: {name}, примеров {len(examples)}")

variants = json.loads((ROOT / "api/variants.json").read_text(encoding="utf-8"))["variants"]
names = {"BATCH_MAX": "batch_max", "PARTITIONS": "partitions", "SNAPSHOT_KEEP": "snapshot_keep", "RESOLVE_SPECS_FIRST": "resolve_specs_first"}
for v in variants:
    env = {}
    for line in (ROOT / f"deploy/variants/{v['id']}.env").read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#"):
            key, _, value = line.partition("=")
            env[key] = value
    for key, field in names.items():
        if env.get(key) != str(v[field]):
            print(f"deploy/variants/{v['id']}.env: {key}={env.get(key)}, в api/variants.json {v[field]}")
            errors += 1
print(f"api/variants.json: вариантов {len(variants)}")

sys.exit(1 if errors else 0)
