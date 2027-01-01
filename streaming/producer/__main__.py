"""Allow running `python -m streaming.producer`."""

from streaming.producer.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
