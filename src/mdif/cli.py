"""mdif command line.

Local (no Databricks needed):
    mdif validate demo/project.yaml

On Databricks (python_wheel_task, or a notebook calling main([...])):
    mdif bootstrap --bundle /Volumes/<cat>/ctl/framework/project.yaml
    mdif import    --bundle /Volumes/<cat>/ctl/framework/project.yaml
    mdif export    --project-code demo --catalog demo_dev --out /Volumes/<cat>/ctl/framework/export.yaml
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from mdif import __version__
from mdif.config.models import ProjectConfig
from mdif.config.naming import Naming
from mdif.metadata.repository import MetadataRepository, dump_bundle_yaml, load_bundle_yaml


def _spark_executor():
    from pyspark.sql import SparkSession  # imported lazily: not needed for validate

    from mdif.metadata.executor import SparkExecutor

    return SparkExecutor(SparkSession.builder.getOrCreate())


def _read(path: str) -> str:
    return Path(path).read_text(encoding="utf-8")


def cmd_validate(args: argparse.Namespace) -> int:
    bundle = load_bundle_yaml(_read(args.bundle))
    n = Naming(bundle.project)
    print(json.dumps({
        "project": bundle.project.project_code,
        "catalog": n.catalog,
        "connections": len(bundle.connections),
        "datasets": len(bundle.datasets),
        "bronze_tables": [n.bronze_table(d) for d in bundle.datasets],
    }, indent=2))
    return 0


def cmd_bootstrap(args: argparse.Namespace) -> int:
    from mdif.bootstrap import bootstrap

    bundle = load_bundle_yaml(_read(args.bundle))
    executor = _spark_executor()
    report = bootstrap(executor, bundle.project)
    if args.with_config:
        results = MetadataRepository(executor, Naming(bundle.project), __version__).import_bundle(bundle)
        print(json.dumps({k: vars(v) for k, v in results.items()}, indent=2))
    print(json.dumps(report.as_dict(), indent=2, default=str))
    return 0


def cmd_import(args: argparse.Namespace) -> int:
    bundle = load_bundle_yaml(_read(args.bundle))
    repo = MetadataRepository(_spark_executor(), Naming(bundle.project), __version__)
    results = repo.import_bundle(bundle, source="yaml")
    print(json.dumps({k: vars(v) for k, v in results.items()}, indent=2))
    return 0


def cmd_export(args: argparse.Namespace) -> int:
    project = ProjectConfig(project_code=args.project_code, catalog=args.catalog, schema_prefix=args.schema_prefix)
    repo = MetadataRepository(_spark_executor(), Naming(project), __version__)
    text = dump_bundle_yaml(repo.export_bundle())
    Path(args.out).write_text(text, encoding="utf-8")
    print(f"wrote {args.out}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="mdif", description=f"mdif {__version__}")
    sub = p.add_subparsers(dest="command", required=True)

    v = sub.add_parser("validate", help="validate a project YAML locally")
    v.add_argument("bundle")
    v.set_defaults(func=cmd_validate)

    b = sub.add_parser("bootstrap", help="create schemas, volumes, tables and seed rules")
    b.add_argument("--bundle", required=True)
    b.add_argument("--with-config", action="store_true", help="also import the bundle's metadata rows")
    b.set_defaults(func=cmd_bootstrap)

    i = sub.add_parser("import", help="upsert a project YAML into the control tables")
    i.add_argument("--bundle", required=True)
    i.set_defaults(func=cmd_import)

    e = sub.add_parser("export", help="write a project's control rows to YAML")
    e.add_argument("--project-code", required=True)
    e.add_argument("--catalog", required=True)
    e.add_argument("--schema-prefix")
    e.add_argument("--out", required=True)
    e.set_defaults(func=cmd_export)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
