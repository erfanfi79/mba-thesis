"""Publish the separate January checkpoint as an executed notebook and HTML."""

from pathlib import Path

import nbformat

from research_pipeline.notebook.execution import execute_offline
from research_pipeline.pilots.issuer.january import JAN, january_sections
from research_pipeline.pilots.presentation import STYLE

TITLE = "آزمون مقدماتی ریسک بنیادی در پیام‌های AMC"


def main():
    prefix, sections, timeline = january_sections()
    timeline.to_csv(JAN / "event_evidence.csv", index=False)
    parts = "".join(
        f"<section><h2>{heading}</h2>{html}</section>" for heading, html in sections
    )
    (JAN / "report_fa.html").write_text(
        f'<!doctype html><html dir="rtl" lang="fa"><meta charset="utf-8">'
        f'<meta name="viewport" content="width=device-width, initial-scale=1">'
        f"<title>{TITLE}</title><style>{STYLE}</style><body><header><h1>{TITLE}</h1>"
        f"<p>{prefix}</p></header>{parts}</body></html>"
    )
    nb = nbformat.v4.new_notebook(
        cells=[
            nbformat.v4.new_markdown_cell(f"# {TITLE}\n\n{prefix}"),
            nbformat.v4.new_code_cell("""from pathlib import Path
import os
from IPython.display import HTML, display
from research_pipeline.non_apple_report import january_sections

project = next(p for p in (Path.cwd(), *Path.cwd().parents) if (p / "PROJECT_HANDOFF.md").is_file())
os.chdir(project)
_, sections, _ = january_sections()"""),
            *[
                nbformat.v4.new_code_cell(
                    f"""heading, content = sections[{i}]
display(HTML(f'<div dir="rtl"><h2>{{heading}}</h2>{{content}}</div>'))"""
                )
                for i in range(len(sections))
            ],
        ]
    )
    execute_offline(nb, Path.cwd())
    nbformat.validate(nb)
    nbformat.write(nb, JAN / "09_amc_january_pilot.ipynb")


if __name__ == "__main__":
    main()
