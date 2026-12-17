# Ingestion de données (`m1-ingestion`) — TP 2 : Connecteurs robustes

**Auteur** : Lionel Toglobesse  
*(Les preuves et sorties du TP 1 restent archivées dans la section [Annexe TP 1](#annexe--tp-1--vélib-métropole) en bas de page.)*

---

## 1. Prérequis, installation et lancement

### Migrations `m1-db` nécessaires
Ce dépôt nécessite **toutes les migrations du dépôt `m1-db` jusqu'à `005`** (appliquées dans SQL Developer avec **F5**) :
- `000_create_schemas.sql` (sur `oracle-free-admin`)
- `001_staging_meteo_raw.sql` (sur `oracle-free-staging`)
- `002_staging_velib_raw.sql` (sur `oracle-free-staging`)
- `003_staging_checkpoints.sql` (`checkpoints`)
- `004_staging_github_issues_raw.sql` (`github_issues_raw`)
- `005_staging_commandes_raw.sql` (`commandes_raw`)

### Installation et configuration (`.env.example`)
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Variables attendues dans `.env` (modèle dans `.env.example`, jamais commité) :
- Oracle : `DB_USER`, `DB_PASSWORD`, `DB_DSN`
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
