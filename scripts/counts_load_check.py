"""Compatibility entrypoint: defaults to the configured counts workload and plan mode."""

import sys

from traffic_platform.acceptance_cli import main


if __name__ == '__main__':
    raise SystemExit(main(['--mode', 'counts', *sys.argv[1:]]))
