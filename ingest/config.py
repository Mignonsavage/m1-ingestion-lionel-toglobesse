import os
from pathlib import Path


def load_env(env_path: Path | None = None) -> None:
    """Charge les variables d'un fichier .env dans os.environ si elles ne sont pas déjà définies."""
    candidates = [env_path] if env_path is not None else [
        Path(__file__).resolve().parent.parent / ".env",
        Path(__file__).resolve().parent / ".env",
    ]
    for path in candidates:
        if not path.exists():
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())
        break


def get_db_config() -> dict[str, str]:
    """Construit la configuration Oracle depuis les variables d'environnement."""
    load_env()
    return {
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
        "dsn": os.environ["DB_DSN"],
    }
