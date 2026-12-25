"""Small display and local-path helpers for interactive and offline notebooks."""

from io import BytesIO
from pathlib import Path

from IPython.display import Image, display


def project_root():
    """Find the checkout whether Jupyter starts in its root or notebooks folder."""
    current = Path.cwd()
    for path in (current, *current.parents):
        if (path / "config/research.yaml").is_file():
            return path
    raise FileNotFoundError("Open the notebook from inside the thesis project.")


def local_path(root, value):
    """Resolve a user-supplied path relative to the project when needed."""
    return root / Path(value).expanduser() if value else None


def optional_artifact(reader, description):
    """Skip a missing local artifact while allowing invalid input errors to surface."""
    try:
        return reader()
    except FileNotFoundError as error:
        print(f"{description} · missing {error.filename or error}")
        return None


def show_figure(figure):
    """Render a PNG with either a regular or an in-process Jupyter kernel."""
    if figure is not None:
        buffer = BytesIO()
        figure.savefig(buffer, format="png", dpi=125)
        display(Image(data=buffer.getvalue()))
