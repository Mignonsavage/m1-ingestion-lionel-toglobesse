# Orchestration Airflow & pipeline complet (`m1-ingestion`) — TP 4

**Auteur** : Lionel Toglobesse  
*(Les preuves des TP précédents sont archivées plus bas dans [TP 3](#tp-3--du-staging-au-mart), [TP 2](#tp-2--connecteurs-robustes) et [Annexe — TP 1](#annexe--tp-1--vélib-métropole).)*

---

## 1. Arborescence et lancement Airflow

### Arborescence
```text
TP ingestion/
├── airflow/
│   ├── docker-compose.yml        # Airflow 3.3.2 (LocalExecutor), monte ../m1-ingestion et ../m1-ingestion/dags
│   ├── .env                      # AIRFLOW_UID=1000 et GITHUB_TOKEN (hors Git)
│   └── data/
│       ├── pipeline_commandes/   # Fichiers intermédiaires par jour (.raw/.valid/.rejects.json)
│       └── alertes.log           # Journal des échecs définitifs écrit par alerte_echec
├── m1-db/                        # Migrations SQL 000 à 010 (inchangé pour le TP 4)
└── m1-ingestion/
    ├── dags/
    │   └── pipeline_commandes.py # DAG quotidien @daily (aucune logique métier dedans)
    ├── ingest/                   # Connecteurs orchestrables (fetch_between, fetch_since, validate, store, transforms)
    ├── tests/                    # 15 tests unitaires hors ligne (pytest)
    ├── .env.example              # Modèle des variables d'environnement
    └── requirements.txt
```

### Lancement de l'environnement Airflow
1. Dans `airflow/docker-compose.yml`, monter les DAGs du dépôt et ajouter `psycopg[binary]` aux paquets installés :
   - Volumes : `- ../m1-ingestion:/opt/airflow/m1-ingestion` et `- ../m1-ingestion/dags:/opt/airflow/dags/m1`
   - Variables d'environnement de connexion (`DB_USER`, `DB_PASSWORD`, `DB_DSN`, `INT_DB_*`, `MART_DB_*`, `PG_DSN`, `GITHUB_TOKEN=${GITHUB_TOKEN:-}`)
2. Créer `airflow/.env` (`AIRFLOW_UID=1000` et `GITHUB_TOKEN=...`), initialiser et démarrer :
   ```bash
   cd airflow
   docker compose up airflow-init
   docker compose up -d
   docker compose ps   # attendre healthy sur apiserver, scheduler, dag-processor, triggerer
   ```
3. Variables Airflow à créer en base (UI **Admin → Variables** ou CLI, **hors `environment:`** pour rester modifiables à chaud) :
   ```bash
   docker exec m1-airflow-scheduler airflow variables set commandes_config '{"pg_commandes": {"statuts": ["creee", "payee", "expediee", "livree"]}, "github_issues": {"url": "https://api.github.com/repos/encode/httpx/issues?state=open&per_page=100"}}'
   docker exec m1-airflow-scheduler airflow variables set simulate_failure false
   ```
4. Tests hors ligne dans `m1-ingestion/` :
   ```bash
   python -m pytest -q
   ```
   Résultat : **`15 passed in 0.60s`** (sans réseau ni base).

---

## 2. Graphe du DAG (`dags/pipeline_commandes.py`)

```text
                       ┌─► extraire_commandes ──► valider_commandes ──► charger_staging ──► y_a_t_il_des_donnees
                       │                                                                        ├──► transformer_integration ──► construire_mart ──┐
oracle_disponible ─────┤                                                                        └──► rien_a_charger ────────────────────────────┼──► rapport
                       │                                                                                                                        │
                       └─► extraire_github ──────────────────────────► charger_github ──────────────────────────────────────────────────────────┘
```

- Chaque tâche importe et appelle une fonction de `ingest/` en passant `resolve_interval(context)` (`data_interval_start`, `data_interval_end`).
- XCom transporte uniquement des chemins de fichiers (`/opt/airflow/data/pipeline_commandes/<AAAA-MM-JJ>/...`) et des dictionnaires de compteurs.

---

## 3. Les trois démonstrations (sorties réelles)

### 3.1 Run nominal + `Clear` sur `charger_staging`
1. **Trigger manuel initial** (`demo_3_1_nominal`, intervalle `[2026-12-16T00:00:00+00:00, 2026-12-17T00:00:00+00:00[`) :
   - Toutes les tâches passent au vert (`rien_a_charger` = `skipped`).
   - Extrait du log de `rapport` (`attempt=1.log`) :
     ```text
     run=demo_3_1_nominal intervalle=[2026-12-16T00:00:00+00:00, 2026-12-17T00:00:00+00:00[ commandes={'inseres': 30, 'rejetes': 0, 'doublons': 0} github={'inseres': 14, 'doublons': 0}
     ```
2. **`Clear` sur `charger_staging` (+ aval)** :
   - `charger_staging` absorbe les doublons (`ORA-00001`), `y_a_t_il_des_donnees` choisit `rien_a_charger` (`success`), `transformer_integration` et `construire_mart` sont `skipped`, et `rapport` passe au vert :
     ```text
     run=demo_3_1_nominal intervalle=[2026-12-16T00:00:00+00:00, 2026-12-17T00:00:00+00:00[ commandes={'inseres': 0, 'rejetes': 0, 'doublons': 30} github={'inseres': 14, 'doublons': 0}
     ```

### 3.2 Simulation de panne (`simulate_failure=true`), backoff, alerte et reprise
1. **Activation de la panne** (`airflow variables set simulate_failure true`) puis lancement sur `2026-12-15` (`demo_3_2_panne`) :
   - `extraire_commandes` passe en `up_for_retry` avec délais croissants entre tentatives :
     - Tentative 1 : `2026-12-17T15:31:58Z` → échec (`RuntimeError`)
     - Tentative 2 : `2026-12-17T15:32:43Z` (`+45 s`) → échec
     - Tentative 3 : `2026-12-17T15:34:10Z` (`+87 s`) → échec
     - Tentative 4 : `2026-12-17T15:38:03Z` (`+233 s`) → `failed`
   - Toute la chaîne aval (`valider_commandes`, `charger_staging`, `y_a_t_il_des_donnees`, `transformer_integration`, `construire_mart`, `rien_a_charger`, `rapport`) passe en **`upstream_failed`**.
   - Contenu de `airflow/data/alertes.log` écrit par `alerte_echec` :
     ```text
     2026-12-17T15:38:03.439535+00:00 ECHEC dag=pipeline_commandes task=extraire_commandes run=demo_3_2_panne essai=4 erreur=RuntimeError('Panne simulée (Variable simulate_failure=true)')
     ```
2. **Correction et `Clear`** (`airflow variables set simulate_failure false`, puis `Clear` sur `extraire_commandes` + aval) :
   - Le run reprend avec **le même intervalle logique** (`2026-12-15`, et non l'heure de la reprise) :
     ```text
     run=demo_3_2_panne intervalle=[2026-12-15T00:00:00+00:00, 2026-12-16T00:00:00+00:00[ commandes={'inseres': 68, 'rejetes': 0, 'doublons': 0} github={'inseres': 3, 'doublons': 13}
     ```

### 3.3 Backfill de sept jours (`2026-12-10` → `2026-12-16`)
Commande exécutée :
```bash
docker exec m1-airflow-scheduler airflow backfill create \
  --dag-id pipeline_commandes --from-date 2026-12-10 --to-date 2026-12-16
```

- **Avant backfill** :
  - `SELECT count(*) FROM integration.commandes;` → **`0`**
  - `SELECT count(*) FROM mart.ventes_par_jour;` → **`0`**
- **Après 1er backfill** (les 7 jours `2026-12-10`..`2026-12-16`, plus le run planifié du `2026-12-17`) :
  - `integration.commandes` : **`463`** lignes (`2026-12-10`: `69`, `2026-12-11`: `68`, `2026-12-12`: `68`, `2026-12-13`: `68`, `2026-12-14`: `67`, `2026-12-15`: `68`, `2026-12-16`: `30`, `2026-12-17`: `25`)
  - `mart.ventes_par_jour` : **`18`** jours, **`SUM(nb_commandes) = 463`**, **`SUM(montant_total) = 69275.77`** (dont les 7 jours `2026-12-10` → `2026-12-16` : `68, 69, 68, 69, 68, 69, 31`).
- **Après relance du même backfill** (`--reprocess-behavior completed`) :
  - `integration.commandes` : **`463`** (zéro ligne ajoutée)
  - `mart.ventes_par_jour` : **`(18, 463, 69275.77)`** (strictement inchangé)

---

## 4. Justification des paramètres de fiabilité

| Paramètre | Valeur choisie | Justification |
|---|---|---|
| `retries` | `3` | Absorbe les micro-coupures réseau / redémarrages brefs (4 tentatives au total), sans masquer pendant des heures une vraie panne (vs 10 retries qui retardent l'alerte). |
| `retry_delay` + `retry_exponential_backoff` + `max_retry_delay` | `30 s`, exponentiel, plafond `10 min` | Laisse le temps à une API ou base surchargée de récupérer (`~30 s`, `~60 s`, `~120 s` avec jitter) tout en bornant l'attente maximale à 10 min. |
| `execution_timeout` | `10 min` | Un appel API paginé ou une requête SQL de lot (≤ 500–2000 lignes) prend quelques secondes ; au-delà de 10 min la tâche est bloquée et doit être interrompue. |
| `dagrun_timeout` | `1 h` | Empêche un run bloqué (sensor ou file d'attente) de monopoliser `max_active_runs=1` et de bloquer les runs du lendemain. |
| `max_active_runs` | `1` | Garantit que deux journées ne s'exécutent pas en parallèle sur `integration` / `mart` (évite les conditions de course lors du calcul des tables cibles). |
| `oracle_disponible` (`mode="reschedule"`, `poke_interval=30`, `timeout=600`) | `reschedule`, `30 s`, `10 min` | Libère le slot worker entre deux vérifications toutes les 30 s ; abandonne proprement si Oracle reste down plus de 10 min. |

---

## 5. Réponses aux questions du TP 4

### Rejouabilité des APIs (`velib` vs `github_issues` vs `pg_commandes`)
- **`pg_commandes`** (`fetch_between(start, end)`) est rejouable par intervalle exact `[start, end[`.
- **`github_issues`** accepte le paramètre `since=` (`updated_at >= since`), sans borne supérieure : lors d'un backfill passé, l'API renvoie aussi les issues modifiées plus récemment ; l'idempotence `UNIQUE (source, external_id, payload_hash)` en staging absorbe les doublons.
- **`velib`** (`station_status.json`) ne prend **aucun** paramètre de date/plage : elle ne renvoie que l'état instantané des bornes au moment de l'appel. On ne peut donc pas rejouer un jour passé depuis l'API — un backfill métier ne peut rejouer que les snapshots historiques déjà capturés dans `staging.velib_raw`.

### Backfill PostgreSQL : commande créée le 5 décembre et modifiée le 8
- **Dans quel run arrive-t-elle ?**
  - Si l'on rejoue les backfills **après** le 8 décembre, le `WHERE updated_at >= start AND updated_at < end` du backfill du **5** ne la voit plus (son `updated_at` vaut désormais le **8**). Elle n'arrive donc que dans le run du **8 décembre**, avec son état du 8.
  - Si le run du **5** avait déjà tourné le 5 avant la modification du 8, puis que le run du **8** tourne le 8 : la version du 5 est entrée dans `staging` lors du run du 5, et la version du 8 entre dans `staging` lors du run du 8 (les **deux** versions coexistent dans `staging.commandes_raw`).
- **Combien de lignes en `integration.commandes` au final, et pourquoi ?**
  - **Une seule ligne** pour cette commande (`commande_id` unique). La transformation `integration` déduplique par clé métier `commande_id` (contrainte `UNIQUE (commande_id)`) et conserve uniquement la version dont le `updated_at` est le plus récent (donc l'état du 8 décembre).

---

## 6. Runbook — « Le DAG a échoué cette nuit, que faire ? »

1. **Où regarder en premier** :
   - Ouvrir l'interface Airflow (`http://localhost:8080`) → DAG `pipeline_commandes` → vue **Grid** pour repérer le run rouge et la tâche en `failed` (les tâches aval sont en `upstream_failed`).
   - Consulter le fichier d'alertes `airflow/data/alertes.log` (donne horodatage, tâche, `run_id`, `essai` et exception exacte).
   - Ouvrir les **Logs** de la tâche `failed` dans l'UI (dernier attempt) pour voir la stack trace.
2. **Diagnostiquer la cause fréquente** :
   - `oracle_disponible` en timeout → vérifier `docker ps` / `docker start oracle-free`.
   - `extraire_commandes` (`connection refused` sur 5434) → vérifier `m1-postgree` (`docker start m1-postgree`).
   - `extraire_commandes` (`Panne simulée`) → vérifier **Admin → Variables** (`simulate_failure` doit être `false`).
   - `extraire_github` (`401` / `403` rate limit) → vérifier `GITHUB_TOKEN` dans `airflow/.env` et recréer les conteneurs si modifié.
   - `DAG import error` → vérifier `docker compose logs airflow-dag-processor`.
3. **Comment relancer proprement après correction** :
   - Dans l'UI Airflow, cliquer sur la tâche **en échec (`failed`)** du run concerné → **Clear** (avec **Downstream** coché pour relancer la tâche et tout son aval en `upstream_failed`).
   - Ne **pas** faire un simple *Trigger* manuel à la place : le *Trigger* lancerait l'intervalle d'aujourd'hui au lieu de rejouer l'intervalle logique du run échoué.
4. **Quand NE PAS relancer immédiatement** :
   - Si le problème vient d'une **règle métier ou d'une corruption de données source** (ex. rejet massif inhabituel ou bug SQL), ou d'une **expiration de token / secret** : corriger d'abord la cause ou le code et valider les tests (`pytest -q`) avant de faire `Clear`.
   - Si le DAG est déjà en cours d'exécution (`running`, `max_active_runs=1`) ou si la base cible est en maintenance.

---

## TP 3 — Du staging au mart

### Source, clé métier, question et lancement

- **Source choisie** : `shop.commandes` (PostgreSQL) → `staging.commandes_raw`
- **Clé métier (`integration`)** : `commande_id` (`id` unique d'une commande, table `integration.commandes`)
- **Question métier (`mart`)** : *« Combien a-t-on vendu par jour (nombre de commandes, montant total et montant moyen) ? »* → table `mart.ventes_par_jour` (colonne `nb_commandes` indiquant le nombre de lignes agrégées par jour)

### Migrations `m1-db` nécessaires (ordre d'application)
Ce dépôt nécessite **toutes les migrations de `m1-db` jusqu'à `010`** (exécutées avec **F5** dans SQL Developer) :
- `000` à `006` depuis `oracle-free-admin` (`000`) et `oracle-free-staging` (`001`–`006`, dont `006_staging_commandes_rejets.sql`)
- `007_grant_staging_to_integration.sql` depuis `oracle-free-staging` (`GRANT SELECT ON staging.commandes_raw TO integration`)
- `008_integration_commandes.sql` depuis `oracle-free-integration`
- `009_grant_integration_to_mart.sql` depuis `oracle-free-integration` (`GRANT SELECT ON integration.commandes TO mart`)
- `010_mart_ventes_par_jour.sql` depuis `oracle-free-mart`

### Commandes pour tout relancer dans l'ordre
```bash
source .venv/bin/activate

# 1. Ingestion incrémentale avec validation avant staging (+ table de rejets)
python -m ingest.pg_commandes

# (Optionnel) Démonstration des 4 règles de rejet avec de fausses données
python -m ingest.demo_rejets

# 2. Transformation staging -> integration (déduplication par commande_id)
python -m ingest.transform_integration

# 3. Transformation integration -> mart (calcul ventes_par_jour)
python -m ingest.transform_mart

# Tests unitaires hors ligne (TP 2 + TP 3)
python -m pytest -q
```

Résultat des tests (`python -m pytest -q`) :
```text
...........                                                              [100%]
11 passed in 0.48s
```

---

### Tâche 1 — Vérifier (4 règles avant staging + table `commandes_rejets`)

Règles appliquées par `ingest/validate.py` avant toute insertion dans `staging.commandes_raw` :
1. **Champs obligatoires** : `id` et `client_id` présents et entiers strictement positifs (`> 0`).
2. **Borne numérique** : `montant` numérique fini dans `]0, 100000.00]`.
3. **Liste de valeurs permises** : `statut` dans `['creee', 'expediee', 'livree', 'payee']`.
4. **Dates et cohérence** : `created_at` et `updated_at` au format ISO valide et `updated_at >= created_at`.

Démonstration avec 4 fausses commandes (`python -m ingest.demo_rejets`) :
```text
run 20261217T112003-61c72a61 : 0 insérées, 0 doublons, 4 rejetées
  rejet external_id=990001 -> client_id manquant
  rejet external_id=990002 -> montant hors bornes ]0, 100000.00] (reçu -15.00)
  rejet external_id=990003 -> statut non autorisé ('annulee_inconnue'), attendu dans ['creee', 'expediee', 'livree', 'payee']
  rejet external_id=990004 -> updated_at antérieur à created_at
```

---

### Tâche 2 — Ranger (`integration.commandes`)

Deux lancements consécutifs de `python -m ingest.transform_integration` (à partir des `2025` lignes de `staging.commandes_raw`, dont `20` commandes mises à jour avec `2` versions) :
```text
integration commandes : 2005 insérées, 0 mises à jour, 0 inchangées
integration commandes : 0 insérées, 0 mises à jour, 2005 inchangées
```
Contrôle en base (`integration`) :
- `SELECT count(*), count(DISTINCT commande_id) FROM commandes;` → `(2005, 2005)` (1 seule ligne par `commande_id`, dernière version conservée).

---

### Tâche 3 — Répondre (`mart.ventes_par_jour`)

Deux lancements consécutifs de `python -m ingest.transform_mart` :
```text
mart ventes_par_jour : 31 insérées, 0 mises à jour, 0 inchangées
mart ventes_par_jour : 0 insérées, 0 mises à jour, 31 inchangées
```

Extrait des résultats (`SELECT TO_CHAR(jour, 'YYYY-MM-DD'), nb_commandes, montant_total, montant_moyen FROM ventes_par_jour ORDER BY jour DESC FETCH FIRST 5 ROWS ONLY`) :
- `2026-12-17` : `5` commandes, `320.92`, moyenne `64.18`
- `2026-12-16` : `28` commandes, `6802.25`, moyenne `242.94`
- `2026-12-15` : `69` commandes, `14047.83`, moyenne `203.59`

Réconciliation et exclusion des rejets :
- `mart.ventes_par_jour` : `31` jours, `SUM(nb_commandes) = 2005`, `SUM(montant_total) = 280323.22` (identique à `integration.commandes`).
- Les 4 commandes rejetées (`990001` à `990004`, datées du `2026-12-17`) sont présentes dans `staging.commandes_rejets` (`4`), absentes de `staging.commandes_raw` (`0`), absentes de `integration.commandes` (`0`) et exclues de `mart.ventes_par_jour` (qui compte uniquement les `5` commandes valides du `2026-12-17`).

---

## TP 2 — Connecteurs robustes

### 1. Prérequis, installation et lancement

### Migrations `m1-db` nécessaires
Ce dépôt nécessite **toutes les migrations du dépôt `m1-db` jusqu'à `010`** (appliquées dans SQL Developer avec **F5**) :
- `000_create_schemas.sql` (sur `oracle-free-admin`)
- `001_staging_meteo_raw.sql` (sur `oracle-free-staging`)
- `002_staging_velib_raw.sql` (sur `oracle-free-staging`)
- `003_staging_checkpoints.sql` (`checkpoints`)
- `004_staging_github_issues_raw.sql` (`github_issues_raw`)
- `005_staging_commandes_raw.sql` (`commandes_raw`)
- `006_staging_commandes_rejets.sql` (`commandes_rejets`)
- `007_grant_staging_to_integration.sql` (`staging` → `integration`)
- `008_integration_commandes.sql` (`integration.commandes`)
- `009_grant_integration_to_mart.sql` (`integration` → `mart`)
- `010_mart_ventes_par_jour.sql` (`mart.ventes_par_jour`)

### Installation et configuration (`.env.example`)
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Variables attendues dans `.env` (modèle dans `.env.example`, jamais commité) :
- Oracle : `DB_USER`, `DB_PASSWORD`, `DB_DSN`, `INT_DB_USER`, `INT_DB_PASSWORD`, `MART_DB_USER`, `MART_DB_PASSWORD`
- APIs : `METEO_API_URL`, `VELIB_API_URL`, `GITHUB_API_URL`, `GITHUB_TOKEN`
- PostgreSQL source : `PG_DSN` (ex. `postgresql://shop:shop@localhost:5434/shop`)
- MinIO / S3 : `S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_BUCKET` (`landing`)

### Les trois commandes principales et les tests
```bash
# 1. Connecteur API paginé avec retry et checkpoint (GitHub issues)
python -m ingest.github_issues

# 2. Extraction incrémentale PostgreSQL -> Oracle staging
python -m ingest.pg_commandes

# 3. Export Parquet partitionné vers MinIO
python -m ingest.export_parquet commandes_raw

# Tests unitaires hors ligne (sans réseau ni base)
python -m pytest -q
```

Résultat des tests (`python -m pytest -q`) :
```text
.......                                                                  [100%]
7 passed in 0.47s
```

---

## 2. Partie 1.4 — Reprise après panne sur l'API paginée (GitHub)

API utilisée : `https://api.github.com/repos/encode/httpx/issues?state=open&per_page=100` (3 pages via en-tête HTTP `Link`, identifiant `id`).

### Run témoin sans panne
```text
page https://api.github.com/repos/encode/httpx/issues?state=open&per_page=100 : 100 objets, quota=4999
page https://api.github.com/repositories/179492861/issues?state=open&per_page=100&after=Y3Vyc29yOnYyOpLPAAABnDrQw3DO6SfE9A%3D%3D&page=2 : 100 objets, quota=4998
page https://api.github.com/repositories/179492861/issues?state=open&per_page=100&after=Y3Vyc29yOnYyOpLPAAABi0dWb-jOdFV0aQ%3D%3D&page=3 : 20 objets, quota=4997
run 20261217T085806-66843092 : 220 insérées, 0 doublons
```

### Coupure réseau simulée au milieu de la pagination, puis reprise
1. **Pendant la panne (coupure sur la page 2, 5 tentatives avec backoff exponentiel)** :
```text
page https://api.github.com/repos/encode/httpx/issues?state=open&per_page=100 : 100 objets, quota=4996
  [panne simulée] tentative 1 sur page 2 -> ConnectionError
  [panne simulée] tentative 2 sur page 2 -> ConnectionError
  [panne simulée] tentative 3 sur page 2 -> ConnectionError
  [panne simulée] tentative 4 sur page 2 -> ConnectionError
  [panne simulée] tentative 5 sur page 2 -> ConnectionError
Echec après 5 tentatives : ConnectionError: Network unreachable (coupure simulée)
Checkpoint enregistré : https://api.github.com/repositories/179492861/issues?state=open&per_page=100&after=Y3Vyc29yOnYyOpLPAAABnDrQw3DO6SfE9A%3D%3D&page=2
Lignes en base après panne : 100
```

2. **Relance après retour du réseau** :
```text
Reprise depuis le checkpoint : https://api.github.com/repositories/179492861/issues?state=open&per_page=100&after=Y3Vyc29yOnYyOpLPAAABnDrQw3DO6SfE9A%3D%3D&page=2
page https://api.github.com/repositories/179492861/issues?state=open&per_page=100&after=Y3Vyc29yOnYyOpLPAAABnDrQw3DO6SfE9A%3D%3D&page=2 : 100 objets, quota=4995
page https://api.github.com/repositories/179492861/issues?state=open&per_page=100&after=Y3Vyc29yOnYyOpLPAAABi0dWb-jOdFV0aQ%3D%3D&page=3 : 20 objets, quota=4994
run 20261217T085922-d7594b5c : 120 insérées, 0 doublons
Checkpoint après reprise complète : None
Total final github_issues_raw : 220
```

Le total final (`220`) est exactement identique au run sans panne, sans aucun trou ni doublon, et le checkpoint est réinitialisé à `None` en fin de pagination complète.

---

## 3. Partie 2 — Extraction incrémentale PostgreSQL (`pg_commandes`)

Trois exécutions successives (`shop.commandes` → `staging.commandes_raw`, par lots de 500) :

```text
-- Run 1 (initial) --
lot : 500 lues, 500 insérées, 0 doublons, watermark=2026-11-24T13:46:46.489581+00:00
lot : 500 lues, 500 insérées, 0 doublons, watermark=2026-12-01T20:46:46.489581+00:00
lot : 500 lues, 500 insérées, 0 doublons, watermark=2026-12-09T03:46:46.489581+00:00
lot : 500 lues, 500 insérées, 0 doublons, watermark=2026-12-16T10:46:46.489581+00:00
run 20261217T085926-1777e78b : 2000 lues, 2000 insérées, 0 doublons

-- Run 2 (immédiat) --
run 20261217T085926-c233b6a4 : 0 lues, 0 insérées, 0 doublons

-- Activité simulée côté PostgreSQL : SELECT simulate_activity(); -> 20 mises a jour, 5 creees --

-- Run 3 (après simulate_activity) --
lot : 25 lues, 25 insérées, 0 doublons, watermark=2026-12-17T08:59:26.631134+00:00
run 20261217T085926-f9ea19b9 : 25 lues, 25 insérées, 0 doublons
```

Contrôle final en base :
- `SELECT count(*) FROM commandes_raw;` → `2025`
- `SELECT connector, cursor_value FROM checkpoints ORDER BY connector;` :
  - `github_issues` → `None`
  - `pg_commandes` → `2026-12-17T08:59:26.631134+00:00`

---

## 4. Partie 3 — Export Parquet partitionné sur MinIO

Deux exécutions successives de `python -m ingest.export_parquet commandes_raw` :

```text
Export 1 : 2025 lignes -> s3://landing/staging/commandes_raw/dt=2026-12-17/part-20261217T085926-4a625fe7.parquet (parquet=243303 octets, csv=719890 octets)
Export 2 : 2025 lignes -> s3://landing/staging/commandes_raw/dt=2026-12-17/part-20261217T085927-6f3ba6f8.parquet (parquet=243303 octets, csv=719890 octets)
```

- **Objets présents dans MinIO** (`landing/staging/commandes_raw/dt=2026-12-17/`) : les deux fichiers coexistent sans écrasement (`part-20261217T085926-4a625fe7.parquet` et `part-20261217T085927-6f3ba6f8.parquet`).
- **Relecture PyArrow** (`pyarrow.parquet.read_table`) : `2025 lignes`, colonnes `['id', 'source', 'endpoint', 'external_id', 'ingested_at', 'run_id', 'payload', 'payload_hash']`.
- **Comparaison Parquet / CSV** :
  - Parquet (`snappy`) : **243 303 octets** (~238 Ko)
  - CSV équivalent : **719 890 octets** (~703 Ko)
  - Gain : le fichier Parquet est **~2,96× plus léger** (~66 % d'espace économisé) tout en conservant le schéma typé.

---

## 5. Réponses aux questions (`DELETE` et `watermark`)

### Une commande supprimée dans PostgreSQL (`DELETE FROM commandes WHERE id = 1;`) apparaît-elle dans staging ?
- **Non.**
- **Pourquoi ?** L'extraction incrémentale interroge l'état courant de la table source via `WHERE updated_at > :watermark`. Un `DELETE` supprime physiquement la ligne dans PostgreSQL : elle n'est donc plus renvoyée par le `SELECT` et aucun événement de suppression n'est capturé.
- **Qu'est-ce qui permettrait de le voir dans staging ?**
  1. Un **soft delete** côté source (colonne `deleted_at` ou `is_deleted` mise à jour via `UPDATE`, ce qui met à jour `updated_at` et fait remonter la version supprimée au prochain run).
  2. Du **CDC (Change Data Capture)** branché sur les journaux de transactions PostgreSQL (WAL, ex. Debezium), qui capture les opérations `INSERT`, `UPDATE` et `DELETE`.
  3. Un **snapshot complet périodique** (réconciliation d'identifiants) si la volumétrie reste faible.

### Fonctionnement et garanties du `watermark`
- Le tri déterministe `ORDER BY updated_at, id LIMIT 500` découpe l'extraction en lots bornés en mémoire.
- Le `commit` Oracle dans `store_items` est toujours effectué **avant** `set_checkpoint(conn, "pg_commandes", ...)` : en cas de panne avant validation, le watermark n'avance pas et les lignes non validées seront relues à la relance.
- En cas d'horodatages identiques à la frontière d'un lot ou d'un recouvrement volontaire (`>= watermark - 1s`), la contrainte `UNIQUE (source, external_id, payload_hash)` (`ORA-00001`) absorbe les doublons sans polluer `staging`.

---

## Annexe — TP 1 (Vélib' Métropole)

- **API TP 1** : Vélib' Métropole (`https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json`, liste sous `data.stations`, identifiant `station_id`).
- **Frontières schémas (`velib_raw`)** : `oracle-free-staging` (`0` puis `3030`), `oracle-free-admin` (`0` puis `3030`), `oracle-free-integration` (`ORA-00942: table or view "STAGING"."VELIB_RAW" does not exist`).
- **3 lancements TP 1** : `1505 insérées, 20 doublons`, puis `0 insérées, 1525 doublons` × 2 (`GROUP BY run_id` : `1525` + `1505`).
- **Panne simulée TP 1** : URL invalide (`station_status_FAKE.json`, `run_id` `20261205T165307-230c5ec1`) → `HTTPError 404`, `0` ligne insérée.
