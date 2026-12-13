"""Run the standalone durable crawler, including direct execution of this file."""

if __package__ in (None, ''):
    # Preserve `python src/traffic_platform/crawler.py` without requiring a cwd-specific PYTHONPATH.
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from traffic_platform.crawler_runtime import main

if __name__ == '__main__':
    main()
