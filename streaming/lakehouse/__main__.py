"""Allow running `python3 -m streaming.lakehouse`."""

from streaming.lakehouse.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
