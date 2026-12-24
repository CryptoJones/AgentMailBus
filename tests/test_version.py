"""The package version has one source."""

from importlib.metadata import version

from agentmailbus import __version__


def test_version_is_the_installed_metadata() -> None:
    assert __version__ == version("agentmailbus")
