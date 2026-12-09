"""Validate all PBIR json files of a report folder against the schemas shipped with Power BI Desktop.

    python validate_pbir.py <schemas_dir> <Report folder>
"""
import json, glob, os, sys
from jsonschema import Draft7Validator
from referencing import Registry, Resource

schemas_dir, report = sys.argv[1], sys.argv[2]
resources = []
for f in glob.glob(os.path.join(schemas_dir, "*.json")):
    j = json.load(open(f, encoding="utf-8"))
    resources.append((j["$id"], Resource.from_contents(j)))
registry = Registry().with_resources(resources)
by_id = {i: r.contents for i, r in resources}

errors = 0
files = glob.glob(os.path.join(report, "definition", "**", "*.json"), recursive=True)
for f in files:
    doc = json.load(open(f, encoding="utf-8"))
    sid = doc.get("$schema")
    if sid not in by_id:
        print("NO SCHEMA", f, sid)
        errors += 1
        continue
    v = Draft7Validator(by_id[sid], registry=registry)
    for e in v.iter_errors(doc):
        errors += 1
        print(f"{os.path.relpath(f, report)}: {'/'.join(map(str, e.absolute_path))}: {e.message[:300]}")
print(f"{len(files)} files checked, {errors} errors")
sys.exit(1 if errors else 0)
