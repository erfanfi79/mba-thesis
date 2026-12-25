#!/usr/bin/env bash
set -euo pipefail

project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
python_bin="${RESEARCH_PYTHON:-$project_root/.venv/bin/python}"

case "${1:-}" in
    "")
        args=(--download --progress)
        ;;
    --status)
        args=(--status)
        ;;
    --plan)
        args=()
        ;;
    -h|--help)
        cat <<'HELP'
Usage: download_stocktwits_pilot.sh [--status | --plan]

Download the exact 29-file February–March 2021 Stocktwits pilot
(5,471,686,112 bytes) to RESEARCH_DATA_ROOT/Stocktwits_2021_Feb_Mar.
The existing .env supplies RESEARCH_DATA_ROOT. Run the same command
again to resume. --status reads the checkpoint without network access.
--plan prints the pinned file count and size without downloading.
HELP
        exit 0
        ;;
    *)
        echo "Unknown option: $1. Use --help." >&2
        exit 2
        ;;
esac
if (($# > 1)); then
    echo "Expected at most one option. Use --help." >&2
    exit 2
fi

if [[ ! -x "$python_bin" ]]; then
    echo "Project Python not found: $python_bin. Set RESEARCH_PYTHON to an interpreter with the project installed." >&2
    exit 1
fi

cd -- "$project_root"
exec "$python_bin" "$project_root/scripts/non_apple_archive.py" "${args[@]}"
