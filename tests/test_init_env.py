from pathlib import Path

import pytest
from dotenv import dotenv_values

from app.config import Settings
from scripts.init_env import create_env


def test_new_env_is_runnable_and_cannot_replace_existing_secrets(tmp_path):
    template = Path(__file__).resolve().parents[1] / ".env.example"
    (tmp_path / ".env.example").write_bytes(template.read_bytes())
    create_env(tmp_path)
    path = tmp_path / ".env"
    generated = dotenv_values(path)
    config = Settings(_env_file=path)
    assert len({generated[k] for k in ("API_KEY", "WEBHOOK_SECRET", "POSTGRES_PASSWORD", "RABBITMQ_PASSWORD")}) == 4
    assert config.database_url.endswith("/payments")
    assert config.rabbitmq_url.endswith(":5672/")
    with pytest.raises(FileExistsError):
        create_env(tmp_path)
    assert dotenv_values(path) == generated
