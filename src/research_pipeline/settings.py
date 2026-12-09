"""Resolve private settings per project. Process variables take precedence."""

import os
from pathlib import Path

from dotenv import dotenv_values


def setting(root: Path, key: str):
    return os.environ.get(key) or dotenv_values(Path(root) / ".env").get(key)


def sec_agent(root: Path):
    override = setting(root, "SEC_USER_AGENT")
    email = setting(root, "SEC_CONTACT_EMAIL")
    return override or (f"MBA thesis research {email}" if email else "")
