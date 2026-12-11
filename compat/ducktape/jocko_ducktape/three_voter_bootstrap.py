#!/usr/bin/env python3
"""Ducktape entry point for the opt-in three-voter broker-failure topology."""

import sys

from jocko_ducktape.jocko_service import install_jocko_shim

install_jocko_shim()
# Import after the shim so upstream tests bind KafkaService to JockoService.
from jocko_ducktape.three_voter import install_three_voter_topology  # noqa: E402

install_three_voter_topology()
from ducktape.command_line.main import main  # type: ignore[import-not-found]  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())
