"""Allow running `python3 -m streaming.lakehouse.silver`."""

from streaming.lakehouse.silver.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
