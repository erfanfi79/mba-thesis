"""Execute the shipped notebooks with the current Python interpreter."""

import argparse
from pathlib import Path

import nbformat
import yaml

from research_pipeline.config import StudyConfig
from research_pipeline.notebook.execution import (
    acquisition_run_id,
    execute_live,
    execute_offline,
    set_parameters,
)

DATA = "01_data_and_coverage.ipynb"
DISCLOSURE = "02_disclosure_study.ipynb"
CENSUS = "03_multicompany_2021_dataset.ipynb"
APPLE = (
    "04_exploratory_analysis.ipynb",
    "05_ai_risk_extraction.ipynb",
    "06_sec_risk_analysis.ipynb",
    "07_event_matching.ipynb",
    "08_supervisor_presentation.ipynb",
)
ISSUER = "09_issuer_study_2021.ipynb"
STAGES = {
    "both": (DATA, DISCLOSURE),
    "data": (DATA,),
    "disclosure": (DISCLOSURE,),
    "census": (CENSUS,),
    "apple": APPLE,
    "issuer": (ISSUER,),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root", type=Path, default=Path(__file__).resolve().parents[1]
    )
    parser.add_argument("--stage", choices=STAGES, default="both")
    parser.add_argument("--settings", type=Path, help="YAML overrides for notebook 01")
    parser.add_argument("--run-id", help="Existing pinned run for notebook 02")
    parser.add_argument("--review-dir")
    parser.add_argument("--news-file")
    parser.add_argument("--release-dir", help="Verified census release for notebook 03")
    parser.add_argument(
        "--apple-data-dir", help="Saved Apple pilot tables for notebooks 04–08"
    )
    parser.add_argument(
        "--apple-review-dir", help="Saved Apple annotation and matching outputs"
    )
    parser.add_argument(
        "--issuer-study-dir", help="Saved February–March study for notebook 09"
    )
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    out = args.output_dir or root / "outputs/notebooks"
    settings = {}
    if args.settings:
        settings = yaml.safe_load(args.settings.read_text())
        if not isinstance(settings, dict):
            parser.error("--settings must contain a mapping")
    parameters = {
        DATA: {"settings": settings or None},
        DISCLOSURE: {
            "RUN_ID": args.run_id,
            "REVIEW_DIR": args.review_dir,
            "NEWS_FILE": args.news_file,
        },
        CENSUS: {"RELEASE_DIR": args.release_dir},
        ISSUER: {"STUDY_DIR": args.issuer_study_dir},
        **{
            name: {
                "APPLE_DATA_DIR": args.apple_data_dir,
                "APPLE_REVIEW_DIR": args.apple_review_dir,
            }
            for name in APPLE
        },
    }
    out.mkdir(parents=True, exist_ok=True)
    for name in STAGES[args.stage]:
        notebook = nbformat.read(root / "notebooks" / name, as_version=4)
        set_parameters(
            notebook,
            {
                key: value
                for key, value in parameters[name].items()
                if value is not None
            },
        )
        if name == DATA and StudyConfig.load(root, **settings).mode == "live":
            execute_live(notebook, root)
        else:
            execute_offline(notebook, root)
        if name == DATA:
            parameters[DISCLOSURE]["RUN_ID"] = acquisition_run_id(notebook)
        nbformat.validate(notebook)
        destination = out / name
        nbformat.write(notebook, destination)
        print(destination)


if __name__ == "__main__":
    main()
