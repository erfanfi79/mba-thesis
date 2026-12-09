"""Create the portable research ZIP from source, synthetic fixtures and curated reports."""

import argparse
import os
import tempfile
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

NAME = "stocktwits_research_infrastructure.zip"
NOTEBOOK = "notebooks/01_single_company_data_pipeline.ipynb"


def members(root):
    names = {
        "README.md",
        ".env.example",
        ".gitignore",
        "requirements.txt",
        "pyproject.toml",
        NOTEBOOK,
        "data/manifests/stocktwits_downloads.json",
    }
    for pattern in (
        "config/*.yaml",
        "src/research_pipeline/**/*.py",
        "scripts/*.py",
        "docs/*.md",
        "tests/test_*.py",
        "tests/fixtures/single_company/README.md",
        "tests/fixtures/single_company/stocktwits/*.csv",
        "tests/fixtures/single_company/sec/*.json",
        "tests/fixtures/single_company/sec/*.htm",
        "tests/fixtures/single_company/market.json",
    ):
        names.update(p.relative_to(root).as_posix() for p in root.glob(pattern))
    for directory in ("outputs/reports", "outputs/reports/audit"):
        for file in (
            "stocktwits_feasibility_report.json",
            "stocktwits_feasibility_report.html",
            "stocktwits_s3_inventory.csv",
            "stocktwits_sample_quality.csv",
        ):
            names.add(f"{directory}/{file}")
    for file in ("sec_filing_inventory.csv", "market_inventory.csv", "coverage.json"):
        names.add("outputs/reports/milestone2/" + file)
    names.add("outputs/reports/milestone3/live/integration_quality.json")
    for mode in ("fixture", "cached"):
        for file in ("integration_quality.json", "integration_quality.html", "quality.csv"):
            names.add(f"outputs/reports/milestone3/{mode}/{file}")
        # Author text is distributable only for the invented examples.
        review = [
            "coverage.csv",
            "observed_coverage.png",
            "sample_filings.csv",
            "sample_market.csv",
            "data_sources.md",
            "data_dictionary.md",
            "provenance.json",
        ]
        if mode == "fixture":
            review.append("sample_messages.csv")
        names.update(f"outputs/supervisor_review/delivery/{mode}/{file}" for file in review)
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
                    raise ValueError(f"Missing or nonregular distribution input: {name}")
                info = ZipInfo("stocktwits_research/" + name, date_time=(2026, 1, 1, 0, 0, 0))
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
