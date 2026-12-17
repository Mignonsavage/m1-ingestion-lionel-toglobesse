"""pipeline_commandes — orchestration quotidienne du pipeline TP 1-3 avec Airflow."""
import logging
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Variable, dag, task

log = logging.getLogger(__name__)
DATA_DIR = Path("/opt/airflow/data/pipeline_commandes")
ALERTES_LOG = Path("/opt/airflow/data/alertes.log")


def alerte_echec(context: dict) -> None:
    """Journalise l'échec définitif d'une tâche dans data/alertes.log après épuisement des retries."""
    ti = context["task_instance"]
    ligne = (
        f"{pendulum.now('UTC').isoformat()} ECHEC dag={ti.dag_id} task={ti.task_id} "
        f"run={context['run_id']} essai={ti.try_number} erreur={context.get('exception')!r}\n"
    )
    ALERTES_LOG.parent.mkdir(parents=True, exist_ok=True)
    with ALERTES_LOG.open("a", encoding="utf-8") as fh:
        fh.write(ligne)
    log.error(ligne.strip())


default_args = {
    "owner": "m1",
    "retries": 3,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": alerte_echec,
}


@dag(
    dag_id="pipeline_commandes",
    description="PostgreSQL commandes + GitHub issues -> staging -> integration -> mart",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 15, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=default_args,
    tags=["m1", "tp4", "commandes"],
)
def pipeline_commandes():
    @task.sensor(poke_interval=30, timeout=600, mode="reschedule")
    def oracle_disponible() -> bool:
        from ingest.db import check_oracle_ready

        return check_oracle_ready()

    @task
    def extraire_commandes(**context) -> str:
        from ingest.config import resolve_interval
        from ingest.pg_commandes import extract_between_to_file

        if Variable.get("simulate_failure", default="false").lower() == "true":
            raise RuntimeError("Panne simulée (Variable simulate_failure=true)")
        cfg = Variable.get("commandes_config", deserialize_json=True)
        start, end = resolve_interval(context)
        out = DATA_DIR / start.strftime("%Y-%m-%d") / "commandes.raw.json"
        return extract_between_to_file(start, end, out, statuts=cfg["pg_commandes"]["statuts"])

    @task
    def extraire_github(**context) -> str:
        from ingest.config import resolve_interval
        from ingest.github_issues import extract_since_to_file

        cfg = Variable.get("commandes_config", deserialize_json=True)
        start, _ = resolve_interval(context)
        out = DATA_DIR / start.strftime("%Y-%m-%d") / "github.raw.json"
        return extract_since_to_file(cfg["github_issues"]["url"], start, out)

    @task
    def valider_commandes(raw_path: str) -> dict:
        from ingest.pg_commandes import validate_file

        base = raw_path.removesuffix(".raw.json")
        return validate_file(raw_path, f"{base}.valid.json", f"{base}.rejects.json")

    @task
    def charger_staging(val_res: dict, **context) -> dict:
        from ingest.pg_commandes import load_staging_from_files

        return load_staging_from_files(val_res["valid"], val_res["rejects"], context["run_id"])

    @task
    def charger_github(raw_path: str, **context) -> dict:
        from ingest.github_issues import load_staging_from_file

        cfg = Variable.get("commandes_config", deserialize_json=True)
        return load_staging_from_file(raw_path, cfg["github_issues"]["url"], context["run_id"])

    @task.branch
    def y_a_t_il_des_donnees(total: dict) -> str:
        return "transformer_integration" if total["inseres"] > 0 else "rien_a_charger"

    @task
    def transformer_integration() -> dict:
        from ingest.transform_integration import run_integration

        return run_integration()

    @task
    def construire_mart() -> dict:
        from ingest.transform_mart import run_mart

        return run_mart()

    rien_a_charger = EmptyOperator(task_id="rien_a_charger")

    @task(trigger_rule="none_failed_min_one_success")
    def rapport(total_cmd: dict, total_gh: dict, **context) -> None:
        from ingest.config import resolve_interval

        start, end = resolve_interval(context)
        log.info(
            "run=%s intervalle=[%s, %s[ commandes=%s github=%s",
            context["run_id"],
            start.isoformat(),
            end.isoformat(),
            total_cmd,
            total_gh,
        )

    ok = oracle_disponible()
    raw_cmd = extraire_commandes()
    raw_gh = extraire_github()
    val_cmd = valider_commandes(raw_cmd)
    total_cmd = charger_staging(val_cmd)
    total_gh = charger_github(raw_gh)
    choix = y_a_t_il_des_donnees(total_cmd)
    integ = transformer_integration()
    mart = construire_mart()
    fin = rapport(total_cmd, total_gh)

    ok >> [raw_cmd, raw_gh]
    choix >> [integ, rien_a_charger]
    integ >> mart >> fin
    rien_a_charger >> fin


pipeline_commandes()
