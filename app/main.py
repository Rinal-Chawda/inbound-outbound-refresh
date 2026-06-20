"""Entry point — delegates to Typer CLI."""
from app.cli import app


def main() -> None:
    app()


if __name__ == "__main__":
    main()
