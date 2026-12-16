#!/usr/bin/env python3
"""Check direct Cargo dependencies at the graph provider boundaries."""

import argparse
import sys
import tomllib
from pathlib import Path


CRATES = {
    "graph-provider": {"datafusion", "slatedb", "hydradb-graph-slate", "hydradb"},
    "graph-datafusion": {"slatedb", "hydradb-graph-slate"},
    "graph-slate": {"datafusion", "hydradb-graph-datafusion", "hydradb"},
}
SECTIONS = ("dependencies", "dev-dependencies", "build-dependencies")


def matches(package, forbidden):
    return package == forbidden or (
        forbidden in ("datafusion", "slatedb") and package.startswith(forbidden + "-")
    )


def dependency_sections(manifest):
    for section in SECTIONS:
        yield section, manifest.get(section, {})
    for target, table in manifest.get("target", {}).items():
        for section in SECTIONS:
            yield f"target.{target}.{section}", table.get(section, {})


def check(root):
    errors = []
    try:
        with (root / "Cargo.toml").open("rb") as source:
            workspace = tomllib.load(source).get("workspace", {}).get("dependencies", {})
    except (OSError, tomllib.TOMLDecodeError) as exc:
        return [f"cannot read workspace Cargo.toml: {exc}"]

    for crate, forbidden in CRATES.items():
        path = root / "crates" / crate / "Cargo.toml"
        try:
            with path.open("rb") as source:
                manifest = tomllib.load(source)
        except (OSError, tomllib.TOMLDecodeError) as exc:
            errors.append(f"{crate}: cannot read {path}: {exc}")
            continue
        expected = f"hydradb-{crate}"
        if manifest.get("package", {}).get("name") != expected:
            errors.append(f"{crate}: expected package name {expected} in {path}")
        for section, dependencies in dependency_sections(manifest):
            for alias, spec in dependencies.items():
                package = alias
                if isinstance(spec, dict):
                    if spec.get("workspace"):
                        inherited = workspace.get(alias)
                        if inherited is None:
                            errors.append(f"{crate}: {section}: workspace dependency {alias} is missing")
                            continue
                        if isinstance(inherited, dict):
                            package = inherited.get("package", alias)
                    else:
                        package = spec.get("package", alias)
                if any(matches(package, name) for name in forbidden):
                    errors.append(f"{crate}: {section}: forbidden dependency {alias} (package {package})")
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parent.parent)
    args = parser.parse_args()
    errors = check(args.root)
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print("Graph provider dependency boundaries passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
