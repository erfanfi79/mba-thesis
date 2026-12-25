"""Create the portable research ZIP from source, synthetic fixtures and curated reports."""

import argparse
import os
import tempfile
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

NAME = "notebook_research_project.zip"


def members(root):
    """Allowlist the active project and synthetic fixtures for redistribution."""
    names = {
        "README.md",
        "PROJECT_HANDOFF.md",
        ".env.example",
        ".gitignore",
        "requirements.txt",
        "pyproject.toml",
        "archive/pilots/README.md",
    }
    for pattern in (
        "outputs/multicompany_2021/reports/source_object_manifest.csv",
        "config/*.yaml",
        "notebooks/*.ipynb",
        "src/research_pipeline/**/*.py",
        "scripts/*.py",
        "docs/*.md",
        "tests/test_*.py",
        "tests/fixtures/single_company/**/*",
    ):
        names.update(
            path.relative_to(root).as_posix()
            for path in root.glob(pattern)
            if path.is_file()
        )
    return sorted(names)


def build(root, dest):
    root, dest = root.resolve(), dest.resolve()
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=dest.parent, delete=False) as tmp:
        staged = Path(tmp.name)
    try:
        with ZipFile(staged, "w", compression=ZIP_DEFLATED) as z:
            for name in members(root):
                path = root / name
                if path != path.resolve() or not path.is_file():
                    raise ValueError(
                        f"Missing or nonregular distribution input: {name}"
                    )
                info = ZipInfo(
                    "stocktwits_research/" + name, date_time=(2026, 1, 1, 0, 0, 0)
                )
                info.external_attr = 0o100644 << 16
                z.writestr(info, path.read_bytes(), compress_type=ZIP_DEFLATED)
        with ZipFile(staged) as z:
            if z.testzip() is not None:
                raise ValueError("ZIP checksum failure")
        os.replace(staged, dest)
    finally:
        staged.unlink(missing_ok=True)
    return dest


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=root / "dist" / NAME)
    print(build(root, parser.parse_args().output))
