#!/usr/bin/env python3
"""Install the Jocko broker service before Ducktape imports any upstream tests."""

import sys

from jocko_ducktape.jocko_service import install_jocko_shim

install_jocko_shim()
from ducktape.command_line.main import main  # type: ignore[import-not-found]  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())
