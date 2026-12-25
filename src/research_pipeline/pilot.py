"""Compatibility imports for .pilots.apple.inference."""

from .pilots.apple.artifacts import DATA as DATA
from .pilots.apple.artifacts import OUT as OUT
from .pilots.apple.artifacts import sample as sample
from .pilots.apple.artifacts import table as table
from .pilots.apple.inference import (
    EMBED as EMBED,
)
from .pilots.apple.inference import (
    LABELS as LABELS,
)
from .pilots.apple.inference import (
    MODEL as MODEL,
)
from .pilots.apple.inference import (
    PROMPT as PROMPT,
)
from .pilots.apple.inference import (
    VERSION as VERSION,
)
from .pilots.apple.inference import (
    api as api,
)
from .pilots.apple.inference import (
    classify as classify,
)
from .pilots.apple.inference import (
    generate as generate,
)
from .pilots.apple.inference import (
    screen as screen,
)

if __name__ == "__main__":
    screen()
