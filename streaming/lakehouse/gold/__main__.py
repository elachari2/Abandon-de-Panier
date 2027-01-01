"""Module entrypoint for `python3 -m streaming.lakehouse.gold`."""

from streaming.lakehouse.gold.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
