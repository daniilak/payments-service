"""Create a fresh local development environment without replacing existing credentials."""

import os
from pathlib import Path
from secrets import token_hex


def create_env(root: Path) -> None:
    keys = (
        "API_KEY",
        "WEBHOOK_SECRET",
        "POSTGRES_PASSWORD",
        "RABBITMQ_PASSWORD",
        "METRICS_KEY",
        "GRAFANA_ADMIN_PASSWORD",
    )
    values = {key: token_hex(32) for key in keys}
    lines = (root / ".env.example").read_text(encoding="utf-8").splitlines()
    defaults = dict(line.split("=", 1) for line in lines if line and not line.startswith("#"))
    values["DATABASE_URL"] = (
        f"postgresql+asyncpg://{defaults['POSTGRES_USER']}:{values['POSTGRES_PASSWORD']}"
        f"@127.0.0.1:{defaults['POSTGRES_PORT']}/{defaults['POSTGRES_DB']}"
    )
    values["RABBITMQ_URL"] = (
        f"amqp://{defaults['RABBITMQ_USER']}:{values['RABBITMQ_PASSWORD']}@127.0.0.1:{defaults['RABBITMQ_PORT']}/"
    )
    data = "\n".join(f"{line}{values.get(line[:-1], '')}" if line.endswith("=") else line for line in lines)
    fd = os.open(root / ".env", os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as env:
        env.write(data + "\n")


if __name__ == "__main__":
    try:
        create_env(Path(__file__).resolve().parents[1])
    except FileExistsError:
        raise SystemExit("Existing .env left untouched. See README for upgrade instructions.") from None
