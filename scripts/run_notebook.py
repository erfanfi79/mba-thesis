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
    from ipykernel.inprocess.manager import InProcessKernelManager
    from traitlets.config import Config

    config = Config()
    config.HistoryManager.hist_file = ":memory:"
    manager = InProcessKernelManager(config=config)
    with chdir(root):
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
                    raise RuntimeError(f"{reply['ename']}: {reply['evalue']}\n{cell.source}")
                cell.execution_count = reply["execution_count"]
                while True:
                    message = client.get_iopub_msg(timeout=600)
                    kind = message["msg_type"]
                    parent = message["parent_header"].get("msg_id")
                    # In-process stdout/stderr can have an empty parent header. Cells execute serially.
                    if parent != request and not (kind == "stream" and parent is None):
                        continue
                    if kind == "status" and message["content"]["execution_state"] == "idle":
                        break
                    if kind in {"stream", "display_data", "execute_result", "error"}:
                        cell.outputs.append(nbformat.v4.output_from_msg(message))
        finally:
            client.stop_channels()
            manager.shutdown_kernel()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--mode", choices=["fixture", "cached", "live"], default="fixture")
    parser.add_argument(
        "--kernel",
        choices=["local", "standard"],
        help="Default: local for offline runs, standard for live",
    )
    parser.add_argument("--ticker")
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    name = "01_single_company_data_pipeline.ipynb"
    dest = (args.output or root / "outputs/notebooks" / args.mode / name).resolve()
    nb = nbformat.read(root / "notebooks" / name, as_version=4)
    for k in ("mode", "ticker", "start", "end"):
        if (v := getattr(args, k)) is not None:
            os.environ["RESEARCH_NOTEBOOK_" + k.upper()] = v
    with tempfile.TemporaryDirectory() as tmp:
        spec = Path(tmp) / "kernels" / "research-python"
        spec.mkdir(parents=True)
        (spec / "kernel.json").write_text(
            json.dumps(
                dict(
                    argv=[sys.executable, "-m", "ipykernel_launcher", "-f", "{connection_file}"],
                    display_name="Research Python",
                    language="python",
                )
            )
        )
        os.environ["JUPYTER_PATH"] = tmp + os.pathsep + os.environ.get("JUPYTER_PATH", "")
        os.environ["JUPYTER_RUNTIME_DIR"] = tmp
        os.environ["IPYTHONDIR"] = str(Path(tmp) / "ipython")
        os.environ["MPLCONFIGDIR"] = str(Path(tmp) / "matplotlib")
        os.environ["MPLBACKEND"] = "Agg"
        kernel = args.kernel or ("standard" if args.mode == "live" else "local")
        if kernel == "local":
            if args.mode == "live":
                parser.error("Live acquisition uses the standard Jupyter kernel")
            execute_offline(nb, root)
        else:
            NotebookClient(
                nb, kernel_name="research-python", timeout=600, allow_errors=False
            ).execute(cwd=str(root))
    nbformat.validate(nb)
    dest.parent.mkdir(parents=True, exist_ok=True)
    nbformat.write(nb, dest)
    print(dest)


if __name__ == "__main__":
    main()
