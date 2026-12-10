"""Execute the shipped notebook in a fresh kernel running this Python interpreter."""

import argparse
import json
import os
import sys
import tempfile
from contextlib import chdir
from pathlib import Path

import nbformat
from nbclient import NotebookClient


def execute_offline(nb, root):
    """Use a fresh Jupyter in-process kernel for runs that only read local inputs."""
    from ipykernel.inprocess.ipkernel import InProcessInteractiveShell
    from ipykernel.inprocess.manager import InProcessKernelManager
    from traitlets.config import Config

    config = Config()
    config.HistoryManager.hist_file = ":memory:"
    manager = InProcessKernelManager(config=config)
    with chdir(root):
        InProcessInteractiveShell.clear_instance()
        manager.start_kernel()
        client = manager.client()
        client.start_channels()
        try:
            for cell in nb.cells:
                if cell.cell_type != "code":
                    continue
                cell.outputs = []
                request = client.execute(cell.source, allow_stdin=False)
                reply = client.get_shell_msg(timeout=600)["content"]
                if reply["status"] != "ok":
                    raise RuntimeError(
                        f"{reply['ename']}: {reply['evalue']}\n{cell.source}"
                    )
                cell.execution_count = reply["execution_count"]
                while True:
                    message = client.get_iopub_msg(timeout=600)
                    kind = message["msg_type"]
                    parent = message["parent_header"].get("msg_id")
                    # In-process stdout/stderr can have an empty parent header. Cells execute serially.
                    if parent != request and not (kind == "stream" and parent is None):
                        continue
                    if (
                        kind == "status"
                        and message["content"]["execution_state"] == "idle"
                    ):
                        break
                    if kind in {"stream", "display_data", "execute_result", "error"}:
                        cell.outputs.append(nbformat.v4.output_from_msg(message))
        finally:
            client.stop_channels()
            manager.shutdown_kernel()
            InProcessInteractiveShell.clear_instance()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root", type=Path, default=Path(__file__).resolve().parents[1]
    )
    parser.add_argument(
        "--stage", choices=("both", "data", "disclosure"), default="both"
    )
    parser.add_argument("--settings", type=Path, help="YAML overrides for notebook 01")
    parser.add_argument("--run-id", help="Existing pinned run for notebook 02")
    parser.add_argument("--review-dir")
    parser.add_argument("--news-file")
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    out = args.output_dir or root / "outputs/notebooks"
    out.mkdir(parents=True, exist_ok=True)
    names = {
        "data": "01_data_and_coverage.ipynb",
        "disclosure": "02_disclosure_study.ipynb",
    }
    settings = {}
    if args.settings:
        import yaml

        settings = yaml.safe_load(args.settings.read_text())
        if not isinstance(settings, dict):
            parser.error("--settings must contain a mapping")
    run_id = args.run_id or ""

    with tempfile.TemporaryDirectory() as tmp:
        spec = Path(tmp) / "kernels" / "research-python"
        spec.mkdir(parents=True)
        (spec / "kernel.json").write_text(
            json.dumps(
                {
                    "argv": [
                        sys.executable,
                        "-m",
                        "ipykernel_launcher",
                        "-f",
                        "{connection_file}",
                    ],
                    "display_name": "Research Python",
                    "language": "python",
                }
            )
        )
        os.environ["JUPYTER_PATH"] = (
            tmp + os.pathsep + os.environ.get("JUPYTER_PATH", "")
        )
        os.environ["JUPYTER_RUNTIME_DIR"] = tmp
        os.environ["IPYTHONDIR"] = str(Path(tmp) / "ipython")
        os.environ["MPLCONFIGDIR"] = str(Path(tmp) / "matplotlib")
        os.environ["MPLBACKEND"] = "Agg"
        for stage, name in names.items():
            if args.stage not in {"both", stage}:
                continue
            notebook = nbformat.read(root / "notebooks" / name, as_version=4)
            cell = next(cell for cell in notebook.cells if cell.cell_type == "code")
            if stage == "data":
                if settings:
                    start = cell.source.index("settings = {")
                    stop = cell.source.index("\nconfig =", start)
                    cell.source = (
                        cell.source[:start]
                        + f"settings = {settings!r}"
                        + cell.source[stop:]
                    )
            else:
                cell.source = cell.source.replace(
                    'RUN_ID = ""', f"RUN_ID = {run_id!r}", 1
                )
                cell.source = cell.source.replace(
                    "REVIEW_DIR = None", f"REVIEW_DIR = {args.review_dir!r}", 1
                )
                cell.source = cell.source.replace(
                    "NEWS_FILE = None", f"NEWS_FILE = {args.news_file!r}", 1
                )
            if stage == "data" and settings.get("mode") == "live":
                NotebookClient(
                    notebook,
                    kernel_name="research-python",
                    timeout=7200,
                    allow_errors=False,
                ).execute(cwd=str(root))
            else:
                execute_offline(notebook, root)
            if stage == "data":
                run_id = next(
                    line.split("=", 1)[1]
                    for cell in notebook.cells
                    if cell.cell_type == "code"
                    for output in cell.outputs
                    if output.output_type == "stream"
                    for line in output.text.splitlines()
                    if line.startswith("DATA_RUN_ID=")
                )
            nbformat.validate(notebook)
            nbformat.write(notebook, out / name)
            print(out / name)


if __name__ == "__main__":
    main()
