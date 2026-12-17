import oracledb

from ingest.config import get_db_config, get_schema_db_config


def connect_oracle() -> oracledb.Connection:
    """Ouvre une connexion Oracle staging avec les paramètres lus depuis .env."""
    return oracledb.connect(**get_db_config())


def connect_integration() -> oracledb.Connection:
    """Ouvre une connexion Oracle sur le schéma integration."""
    return oracledb.connect(**get_schema_db_config("INT_DB_USER", "INT_DB_PASSWORD"))


def connect_mart() -> oracledb.Connection:
    """Ouvre une connexion Oracle sur le schéma mart."""
    return oracledb.connect(**get_schema_db_config("MART_DB_USER", "MART_DB_PASSWORD"))


def check_oracle_ready() -> bool:
    """Teste la disponibilité d'Oracle sans lever d'exception (pour le sensor Airflow)."""
    try:
        with connect_oracle() as conn, conn.cursor() as cur:
            cur.execute("SELECT 1 FROM dual")
        return True
    except oracledb.Error:
        return False


def get_checkpoint(conn: oracledb.Connection, connector: str) -> str | None:
    """Lit le dernier curseur enregistré pour un connecteur, ou None s'il est absent."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT cursor_value FROM checkpoints WHERE connector = :1",
            [connector],
        )
        row = cur.fetchone()
        return row[0] if row else None


def set_checkpoint(conn: oracledb.Connection, connector: str, cursor_value: str | None) -> None:
    """Enregistre ou réinitialise (None) le checkpoint d'un connecteur puis valide la transaction."""
    with conn.cursor() as cur:
        cur.execute(
            """
            MERGE INTO checkpoints dst
            USING (SELECT :1 AS connector, :2 AS cursor_value FROM dual) src
               ON (dst.connector = src.connector)
            WHEN MATCHED THEN
                UPDATE SET dst.cursor_value = src.cursor_value,
                           dst.updated_at = SYSTIMESTAMP
            WHEN NOT MATCHED THEN
                INSERT (connector, cursor_value, updated_at)
                VALUES (src.connector, src.cursor_value, SYSTIMESTAMP)
            """,
            [connector, cursor_value],
        )
    conn.commit()
