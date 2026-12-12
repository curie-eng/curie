"""Prepare source trees for the dedicated scheduled CI fixture."""

from __future__ import annotations

import argparse
import re
import shutil
from dataclasses import dataclass
from pathlib import Path

from proactive_ci_observation import Unverified

TEMPLATE = Path(__file__).resolve().parent / "fixtures" / "proactive-ci"
_CONVERSION = "src/conversion.js"
_UNITS = "shared/units.js"
_BROKEN_SERVICE = "centimeters / 10;"
_FIXED_SERVICE = "centimeters / 100;"


@dataclass(frozen=True)
class Seed:
    assertion: str
    path: str
    good: str
    bad: str


SEEDS = {
    "service": Seed(
        "tests/conversion.test.js > one hundred centimeters is one meter",
        _CONVERSION,
        _FIXED_SERVICE,
        _BROKEN_SERVICE,
    ),
    "github-once": Seed(
        "tests/meter.test.js > the shared meter symbol is m", _UNITS, "meter: 'm'", "meter: 'mt'"
    ),
    "slack-always": Seed(
        "tests/centimeter.test.js > the shared centimeter symbol is cm",
        _UNITS,
        "centimeter: 'cm'",
        "centimeter: 'c'",
    ),
    "raised-level": Seed(
        "tests/kilometer.test.js > the shared kilometer symbol is km",
        _UNITS,
        "kilometer: 'km'",
        "kilometer: 'k'",
    ),
    "unknown": Seed(
        "tests/label.test.js > the fixture label names the converter",
        "label.js",
        "'Unit converter'",
        "'Converter'",
    ),
}


def _replace(root: Path, path: str, old: str, new: str) -> None:
    file = root / path
    source = file.read_text(encoding="utf-8")
    if source.count(old) != 1:
        raise Unverified("fixture_seed_source_changed")
    file.write_text(source.replace(old, new, 1), encoding="utf-8")


def seed_tree(root: Path, name: str) -> None:
    """Reset a checked-out template tree to exactly one seeded regression."""
    seed = SEEDS[name]
    if name != "service":
        _replace(root, _CONVERSION, _BROKEN_SERVICE, _FIXED_SERVICE)
        _replace(root, seed.path, seed.good, seed.bad)


def repair_seed(root: Path, name: str) -> None:
    seed = SEEDS[name]
    if name == "service":
        _replace(
            root,
            _CONVERSION,
            _BROKEN_SERVICE,
            "centimeters / centimetersPerMeter;",
        )
        _replace(
            root,
            _CONVERSION,
            "import { unitSymbol } from '../shared/units.js';",
            "import { unitSymbol } from '../shared/units.js';\n"
            "import { centimetersPerMeter } from './scale.js';",
        )
        (root / "src/scale.js").write_text("export const centimetersPerMeter = 100;\n")
        return
    _replace(root, seed.path, seed.bad, seed.good)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", choices=tuple(SEEDS), required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--assertion-suffix", default="")
    args = parser.parse_args()
    if args.assertion_suffix and (
        args.seed != "service" or not re.fullmatch(r"[a-z][a-z0-9-]{0,39}", args.assertion_suffix)
    ):
        parser.error("the assertion suffix must be a short label on a service seed")
    shutil.copytree(TEMPLATE, args.output)
    seed_tree(args.output, args.seed)
    if args.assertion_suffix:
        path, title = SEEDS["service"].assertion.split(" > ", 1)
        _replace(args.output, path, title, f"{title} ({args.assertion_suffix})")
    workflows = args.output / ".github/workflows"
    workflows.mkdir(parents=True)
    for name in ("nightly.yml", "ui.yml"):
        (args.output / name).rename(workflows / name)


if __name__ == "__main__":
    main()
