import os
import subprocess
import sys

from app.config import settings


def main() -> None:
    role = sys.argv[1] if len(sys.argv) > 1 else "api"
    if role == "api":
        subprocess.check_call([sys.executable, "-m", "alembic", "upgrade", "head"])
        os.execvp(sys.executable, [
            sys.executable, "-m", "uvicorn", "app.main:app", "--host", settings.api_host, "--port", str(settings.api_port),
        ])
    if role == "consumer":
        os.execvp(sys.executable, [sys.executable, "-m", "app.view.broker.consumer"])
    raise SystemExit(f"unknown role: {role}")


if __name__ == "__main__":
    main()
