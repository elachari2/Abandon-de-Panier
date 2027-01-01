"""Allow running `python -m streaming.spark`."""

from streaming.spark.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
