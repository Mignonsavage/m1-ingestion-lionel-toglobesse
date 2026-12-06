# Ingestion de données (`m1-ingestion`) — TP 1

## 1. Auteur et API choisie

- **Nom** : Lionel Toglobesse
- **API choisie** : Vélib' Métropole (`station_status`)
- **URL** : `https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json`
- **Où se trouve la liste d'objets dans la réponse** : sous la clé `data.stations` (`resp.json()["data"]["stations"]`, 1525 stations)
- **Champ identifiant un objet** : `station_id`

## 2. Prérequis base de données et lancement

Ce dépôt **nécessite les migrations du dépôt `m1-db` jusqu'à `002`** :

1. Appliquer le squelette SQL dans Oracle (`localhost:1521/FREEPDB1`) depuis SQL Developer (touche **F5**) :
   - `migrations/000_create_schemas.sql` depuis la connexion `oracle-free-admin` (`system`)
   - `migrations/001_staging_meteo_raw.sql` puis `migrations/002_staging_velib_raw.sql` depuis la connexion `oracle-free-staging` (`staging`)
2. Configurer l'environnement Python et lancer le script d'ingestion :

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # renseigner DB_USER, DB_PASSWORD, DB_DSN
python ingest/velib.py
```

## 3. Vérification des frontières entre schémas (Partie 2.3)

| Connexion | Requête | Résultat initial (avant ingestion) | Résultat après ingestion |
|---|---|---|---|
| `oracle-free-staging` | `SELECT count(*) FROM velib_raw;` | `0` | `3030` |
| `oracle-free-admin` | `SELECT count(*) FROM staging.velib_raw;` | `0` | `3030` |
| `oracle-free-integration` | `SELECT count(*) FROM staging.velib_raw;` | `ORA-00942: table or view "STAGING"."VELIB_RAW" does not exist` | `ORA-00942: table or view "STAGING"."VELIB_RAW" does not exist` |

La table existe bien dans `staging`, est visible par `staging` et `system`, et reste inaccessible depuis `integration`.

## 4. Trois lancements successifs et contrôle en base (Partie 3.1)

Sortie de 3 exécutions consécutives de `python ingest/velib.py` :

```text
run 20261205T165314-c305de10 : 1505 insérées, 20 doublons
run 20261205T165315-05bb0e8f : 0 insérées, 1525 doublons
run 20261205T165316-66195376 : 0 insérées, 1525 doublons
```

*Explication :* un premier run précédent avait inséré les 1525 stations à `14:20` UTC (`20261205T142024-9786d018`). Lors de la relance à `16:53` UTC, 1505 stations avaient un état différent (nouvelles lignes insérées grâce à l'accumulation en staging) et 20 étaient inchangées (doublons attrapés via `ORA-00001`). Sur les 2 exécutions immédiates suivantes, l'état n'a pas changé : `0 insérées, 1525 doublons`.

Résultat de la requête de contrôle dans `staging` :

```sql
SELECT run_id, count(*) AS lignes, min(ingested_at) AS debut
FROM velib_raw
GROUP BY run_id
ORDER BY debut;
```

| `RUN_ID` | `LIGNES` | `DEBUT` |
|---|---|---|
| `20261205T142024-9786d018` | `1525` | `2026-12-05 14:20:26.491505` |
| `20261205T165314-c305de10` | `1505` | `2026-12-05 16:53:14.685033` |

Contrôles complémentaires :
- `SELECT count(*) FROM velib_raw WHERE external_id IS NULL;` → `0`
- `SELECT external_id, json_value(payload, '$.num_bikes_available') AS bikes, ingested_at FROM velib_raw FETCH FIRST 5 ROWS ONLY;` → extrait bien les valeurs JSON (`2`, `17`, `11`, `2`, `4`).

## 5. Simulation de panne (Partie 3.2)

Test effectué avec une URL invalide (`https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status_FAKE.json`) pour le `run_id` `20261205T165307-230c5ec1` :

```text
ERREUR: HTTPError : 404 Client Error: Not Found for url: https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status_FAKE.json
```

- **Le script a-t-il planté ?** Oui : `fetch()` appelle `resp.raise_for_status()`, ce qui lève immédiatement une exception `HTTPError` avant même d'appeler `store()`.
- **Qu'y a-t-il dans la base pour ce `run_id` ?** `0` ligne (`SELECT count(*) FROM velib_raw WHERE run_id = '20261205T165307-230c5ec1'` → `0`). De plus, dans `store()`, un seul `conn.commit()` est exécuté tout à la fin : en cas d'erreur en cours de boucle, aucune insertion partielle n'est validée.
- **Que feriez-vous demain matin en voyant l'erreur ?** Vérifier l'URL et l'état de l'API source (test HTTP / navigateur), vérifier les logs réseau ou d'authentification selon le code HTTP, corriger la cause si besoin, puis simplement relancer `python ingest/velib.py` (la relance est sûre et sans doublon grâce à la contrainte `uq_velib_raw` et au `commit` unique).
