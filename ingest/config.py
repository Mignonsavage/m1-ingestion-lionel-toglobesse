import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv


def load_env(env_path: Path | None = None) -> None:
    """Charge les variables d'environnement depuis le fichier .env via python-dotenv."""
    if env_path is not None:
        if env_path.exists():
            load_dotenv(dotenv_path=env_path, override=False)
        return

    candidates = [
        Path(__file__).resolve().parent.parent / ".env",
        Path(__file__).resolve().parent / ".env",
    ]
    for path in candidates:
        if path.exists():
            load_dotenv(dotenv_path=path, override=False)
            break


def get_db_config() -> dict[str, str]:
    """Construit la configuration Oracle staging depuis les variables d'environnement."""
    load_env()
    return {
        "user": os.environ["DB_USER"],
        "password": os.environ["DB_PASSWORD"],
        "dsn": os.environ["DB_DSN"],
    }


def get_schema_db_config(user_var: str, password_var: str) -> dict[str, str]:
    """Construit la configuration Oracle d'un schéma cible (integration ou mart) depuis .env."""
    load_env()
    return {
        "user": os.environ[user_var],
        "password": os.environ[password_var],
        "dsn": os.environ["DB_DSN"],
    }


def get_pg_dsn() -> str:
    """Renvoie la chaîne de connexion PostgreSQL depuis PG_DSN."""
    load_env()
    return os.environ["PG_DSN"]


def get_s3_config() -> dict[str, str]:
    """Construit la configuration MinIO / S3 depuis les variables d'environnement."""
    load_env()
    return {
        "endpoint_url": os.environ["S3_ENDPOINT"],
        "access_key": os.environ["S3_ACCESS_KEY"],
        "secret_key": os.environ["S3_SECRET_KEY"],
        "bucket": os.environ["S3_BUCKET"],
    }


def get_github_config() -> dict[str, str | None]:
    """Renvoie l'URL de départ et le token éventuel pour l'API GitHub."""
    load_env()
    token = os.getenv("GITHUB_TOKEN") or None
    return {
        "url": os.environ["GITHUB_API_URL"],
        "token": token,
    }


def get_env_url(var_name: str) -> str:
    """Lit une URL d'API configurée dans .env sans valeur codée en dur."""
    load_env()
    return os.environ[var_name]


def resolve_interval(context: dict) -> tuple[datetime, datetime]:
    """Renvoie [start, end[ depuis le contexte Airflow, y compris si trigger manuel sans intervalle."""
    start = context.get("data_interval_start")
    end = context.get("data_interval_end")
    if start is not None and end is not None and start < end:
        return start, end
    logical = context.get("logical_date")
    if logical is not None:
        day_start = logical.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        return day_start, day_start + timedelta(days=1)
    ref = context["dag_run"].run_after.astimezone(timezone.utc)
    end_dt = ref.replace(hour=0, minute=0, second=0, microsecond=0)
    return end_dt - timedelta(days=1), end_dt
