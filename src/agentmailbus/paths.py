"""Private directories. Only a directory this program creates gets its mode changed."""

from __future__ import annotations

import logging
import os
from pathlib import Path

_warned: set[str] = set()


def private_dir(path: Path) -> Path:
    """Create `path` and any missing parents, each 0700. Existing directories keep their mode.

    Each component is created on its own, without `exist_ok`, so a directory another
    process made first is never chmodded here. The mode is applied through a
    descriptor opened with O_NOFOLLOW on the directory just created, not by name.
    A component that exists but is not a directory is an error, not a success.
    """
    path = Path(path)
    if path.is_dir():
        return path
    missing: list[Path] = []
    cursor = path
    while not cursor.is_dir():
        missing.append(cursor)
        if cursor.parent == cursor:
            break
        cursor = cursor.parent
    if os.name == "nt":
        # Windows has no Unix modes and no O_DIRECTORY; mkdir already gives the
        # owner full control through the inherited ACL. Just create the path.
        for component in reversed(missing):
            try:
                component.mkdir()
            except FileExistsError:
                if not component.is_dir():
                    raise NotADirectoryError(str(component)) from None
        return path
    for component in reversed(missing):
        try:
            component.mkdir(mode=0o700)
        except FileExistsError:
            if not component.is_dir():
                raise NotADirectoryError(str(component)) from None
            continue
        try:
            fd = os.open(component, os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0))
        except PermissionError:
            # An umask that strips the owner's bits left a directory nobody can open.
            # It was created a moment ago by this call, so set it by name.
            os.chmod(component, 0o700)
            continue
        try:
            os.fchmod(fd, 0o700)
        finally:
            os.close(fd)
    return path


def home_dir() -> Path:
    """The user's home directory, honouring $HOME when it is set.

    pathlib.Path.home() uses USERPROFILE on Windows and ignores $HOME, so a caller
    that sets $HOME to isolate state would otherwise be looked for in the wrong
    place. Prefer an explicit $HOME, then fall back to Path.home()."""
    raw = os.environ.get("HOME", "")
    return Path(raw).expanduser() if raw else Path.home()


def data_dir() -> Path:
    """$XDG_DATA_HOME/agentmailbus. A leading `~/` is expanded; then, as the XDG spec
    says, a value that is empty or not an absolute path is ignored. The opencode
    plugin computes the same path."""
    raw = os.environ.get("XDG_DATA_HOME", "")
    base = os.path.expanduser(raw) if raw == "~" or raw.startswith("~/") else raw
    if base.startswith("//"):
        base = "/" + base.lstrip("/")  # as the plugin's path.join has it
    # `..` resolves through symlinks here and as text in the opencode plugin; neither uses it.
    if not os.path.isabs(base) or ".." in base.split("/"):
        if raw and raw not in _warned:
            _warned.add(raw)
            logging.getLogger("agentmailbus").warning(
                "XDG_DATA_HOME=%r is not an absolute path without '..'; using ~/.local/share", raw
            )
        base = os.path.expanduser("~/.local/share")
    return Path(base) / "agentmailbus"
