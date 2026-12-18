import os
import sys
from http.client import HTTPConnection


def main() -> None:
    role = sys.argv[1] if len(sys.argv) > 1 else "api"
    if role == "migrate":
        from alembic import command
        from alembic.config import Config

        command.upgrade(Config("alembic.ini"), "head")
        return
    if role in ("check-api", "check-consumer"):
        port = int(os.getenv("API_PORT", "8000") if role == "check-api" else os.getenv("WORKER_PORT", "8001"))
        # Never pass the service key to a configured proxy or follow a redirect.
        client = HTTPConnection("127.0.0.1", port, timeout=4)
        try:
            client.request("GET", "/ready", headers={"X-API-Key": os.environ["API_KEY"]})
            if client.getresponse().status != 200:
                raise SystemExit(1)
        finally:
            client.close()
        return
    if role not in ("api", "consumer"):
        raise SystemExit(f"unknown role: {role}")

    import uvicorn

    from app.config import Settings

    settings = Settings()
    if role == "api":
        from app.main import create_app

        app = create_app(settings)
        port = settings.api_port
    else:
        from app.worker import create_worker

        app = create_worker(settings)
        port = settings.worker_port
    uvicorn.run(app, host=settings.api_host, port=port)


if __name__ == "__main__":
    main()
