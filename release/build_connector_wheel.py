"""Build the wheel that the release manifest will sign and publish."""

import argparse
import re
import shutil
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from integrity import connector_wheel_asset, connector_wheel_version

PACKAGE = Path(__file__).resolve().parents[1] / "packages" / "connector-auth"


def build(version: str, dist: Path) -> str:
    wheel = connector_wheel_asset(version)
    with TemporaryDirectory(prefix="curie-connector-wheel-") as tmp:
        source = Path(tmp) / "connector-auth"
        shutil.copytree(PACKAGE, source, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        manifest = source / "pyproject.toml"
        contents, changed = re.subn(
            r'^version = "0\.0\.0"$',
            f'version = "{connector_wheel_version(version)}"',
            manifest.read_text(),
            flags=re.MULTILINE,
        )
        if changed != 1:
            raise ValueError("expected one workspace version in the connector manifest")
        manifest.write_text(contents)
        subprocess.run(
            [
                "uv",
                "build",
                "--wheel",
                "--no-create-gitignore",
                "--out-dir",
                str(dist),
                str(source),
            ],
            check=True,
        )
    if not (dist / wheel).is_file():
        raise ValueError("the connector build did not produce the declared wheel")
    return wheel


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True)
    parser.add_argument("--dist", required=True, type=Path)
    args = parser.parse_args()
    print(build(args.version, args.dist.resolve()))


if __name__ == "__main__":
    main()
