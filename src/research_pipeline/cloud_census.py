"""Compatibility imports for .census.workflow."""

from .census.workflow import (
    BUCKET as BUCKET,
)
from .census.workflow import (
    EVIDENCE as EVIDENCE,
)
from .census.workflow import (
    FIXTURE as FIXTURE,
)
from .census.workflow import (
    PREFIX as PREFIX,
)
from .census.workflow import (
    REGION as REGION,
)
from .census.workflow import (
    PublicS3 as PublicS3,
)
from .census.workflow import (
    cloud_run as cloud_run,
)
from .census.workflow import (
    fixture_run as fixture_run,
)
from .census.workflow import (
    read_inventory as read_inventory,
)
from .census.workflow import (
    run_census as run_census,
)

_run = run_census
