import argparse
import csv
import io
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

if __package__ in (None, ""):
    ingest_dir = str(Path(__file__).resolve().parent)
    sys.path = [p for p in sys.path if p != ingest_dir]
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingest.config import get_s3_config
from ingest.db import connect_oracle
from ingest.store import ALLOWED_TABLES

EXPORTABLE_TABLES = ALLOWED_TABLES - {"meteo_raw"}


def fetch_rows_for_day(conn: Any, table: str, day_utc: str) -> list[dict[str, Any]]:
    """Lit toutes les lignes d'une table staging ingérées à la date UTC demandée."""
    if table not in EXPORTABLE_TABLES:
        raise ValueError(f"Table non exportable : {table}")

    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT id, source, endpoint, external_id, ingested_at, run_id, payload, payload_hash
            FROM {table}
            WHERE TO_CHAR(ingested_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') = :1
            ORDER BY id
            """,
            [day_utc],
        )
        rows = []
        for row in cur:
            payload_val = row[6]
            payload_str = (
                json.dumps(payload_val, sort_keys=True, default=str)
                if isinstance(payload_val, (dict, list))
                else str(payload_val)
            )
            ingested_str = row[4].isoformat() if hasattr(row[4], "isoformat") else str(row[4])
            rows.append(
                {
                    "id": int(row[0]),
                    "source": str(row[1]),
                    "endpoint": str(row[2]),
                    "external_id": str(row[3]),
                    "ingested_at": ingested_str,
                    "run_id": str(row[5]),
                    "payload": payload_str,
                    "payload_hash": str(row[7]),
                }
            )
        return rows


def to_parquet_bytes(rows: list[dict[str, Any]]) -> bytes:
    """Convertit les lignes en table PyArrow puis en Parquet (compression snappy)."""
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("source", pa.string()),
            ("endpoint", pa.string()),
            ("external_id", pa.string()),
            ("ingested_at", pa.string()),
            ("run_id", pa.string()),
            ("payload", pa.string()),
            ("payload_hash", pa.string()),
        ]
    )
    table = pa.Table.from_pylist(rows, schema=schema)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


def estimate_csv_size(rows: list[dict[str, Any]]) -> int:
    """Calcule la taille en octets qu'aurait exactement le même lot en CSV."""
    if not rows:
        return 0
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
    writer.writeheader()
    writer.writerows(rows)
    return len(buf.getvalue().encode("utf-8"))


def _make_s3_client(s3_cfg: dict[str, str]) -> Any:
    """Construit un client S3/MinIO à partir de la configuration."""
    return boto3.client(
        "s3",
        endpoint_url=s3_cfg["endpoint_url"],
        aws_access_key_id=s3_cfg["access_key"],
        aws_secret_access_key=s3_cfg["secret_key"],
        region_name="us-east-1",
    )


def upload_to_minio(s3_cfg: dict[str, str], key: str, data: bytes) -> None:
    """Dépose un objet binaire sur MinIO dans le bucket configuré."""
    _make_s3_client(s3_cfg).put_object(Bucket=s3_cfg["bucket"], Key=key, Body=data)


def read_parquet_from_minio(s3_cfg: dict[str, str], key: str) -> pa.Table:
    """Relit un fichier Parquet depuis MinIO via pyarrow.parquet.read_table."""
    obj = _make_s3_client(s3_cfg).get_object(Bucket=s3_cfg["bucket"], Key=key)
    return pq.read_table(io.BytesIO(obj["Body"].read()))


def export_day(table: str, day_utc: str, run_id: str) -> tuple[int, str, int, int]:
    """Exporte un lot journalier de staging vers MinIO et renvoie (nb_lignes, s3_uri, parquet_bytes, csv_bytes)."""
    s3_cfg = get_s3_config()
    with connect_oracle() as conn:
        rows = fetch_rows_for_day(conn, table, day_utc)

    if not rows:
        raise RuntimeError(f"Aucune ligne trouvée dans {table} pour dt={day_utc}")

    parquet_bytes = to_parquet_bytes(rows)
    csv_size = estimate_csv_size(rows)
    key = f"staging/{table}/dt={day_utc}/part-{run_id}.parquet"
    upload_to_minio(s3_cfg, key, parquet_bytes)

    reread = read_parquet_from_minio(s3_cfg, key)
    if reread.num_rows != len(rows):
        raise RuntimeError(f"Relecture incohérente : {reread.num_rows} != {len(rows)}")

    uri = f"s3://{s3_cfg['bucket']}/{key}"
    return len(rows), uri, len(parquet_bytes), csv_size


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Export Parquet partitionné vers MinIO")
    parser.add_argument("table", nargs="?", default="commandes_raw", help="Table staging à exporter")
    parser.add_argument(
        "--date",
        dest="day_utc",
        default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        help="Date UTC au format AAAA-MM-JJ (défaut : aujourd'hui)",
    )
    args = parser.parse_args()

    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
    nb_lignes, uri, pq_size, csv_size = export_day(args.table, args.day_utc, run_id)
    print(f"{nb_lignes} lignes -> {uri} (parquet={pq_size} octets, csv={csv_size} octets)")
