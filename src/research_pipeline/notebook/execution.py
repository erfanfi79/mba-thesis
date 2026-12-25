"""Execute or parameterize the project's notebook entry points."""

import json
import os
import sys
import tempfile
from contextlib import chdir, contextmanager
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


def set_parameters(notebook, values):
    """Override a tagged settings cell in memory before execution."""
    if values:
        (cell,) = [
            cell
            for cell in notebook.cells
            if "parameters" in cell.metadata.get("tags", [])
        ]
        assignments = "\n".join(f"{key} = {value!r}" for key, value in values.items())
        cell.source += "\n\n" + assignments


def acquisition_run_id(notebook):
    for cell in notebook.cells:
        for output in cell.get("outputs", []):
            if output.output_type == "stream":
                for line in output.text.splitlines():
                    if line.startswith("DATA_RUN_ID="):
                        return line.split("=", 1)[1]
    raise ValueError("The acquisition notebook did not report a run ID.")


@contextmanager
def temporary_environment(updates):
    previous = {name: os.environ.get(name) for name in updates}
    os.environ.update(updates)
    try:
        yield
    finally:
        for name, value in previous.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def execute_live(notebook, root):
    """Use a fresh external kernel for live acquisition."""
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
        with temporary_environment(
            {
                "JUPYTER_PATH": tmp + os.pathsep + os.environ.get("JUPYTER_PATH", ""),
                "JUPYTER_RUNTIME_DIR": tmp,
                "IPYTHONDIR": str(Path(tmp) / "ipython"),
                "MPLCONFIGDIR": str(Path(tmp) / "matplotlib"),
                "MPLBACKEND": "Agg",
            }
        ):
            NotebookClient(
                notebook,
                kernel_name="research-python",
                timeout=7200,
                allow_errors=False,
            ).execute(cwd=str(root))
