"""CLI entry point — mirrors scripts/run_all.py for installed usage."""

from fiftystate.runner import run_all


def main() -> None:
    raise SystemExit(run_all())


if __name__ == "__main__":
    main()
