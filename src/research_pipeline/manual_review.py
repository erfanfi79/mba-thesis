"""Command-line entry point for Apple manual review."""

from .pilots.apple.manual_review import (
    FIELDS as FIELDS,
)
from .pilots.apple.manual_review import (
    PROMPT as PROMPT,
)
from .pilots.apple.manual_review import (
    UPLOAD as UPLOAD,
)
from .pilots.apple.manual_review import (
    ingest as ingest,
)
from .pilots.apple.manual_review import (
    main as main,
)
from .pilots.apple.manual_review import (
    prepare as prepare,
)
from .pilots.apple.manual_review import (
    redact as redact,
)
from .pilots.apple.manual_review import (
    validate as validate,
)

if __name__ == "__main__":
    main()
