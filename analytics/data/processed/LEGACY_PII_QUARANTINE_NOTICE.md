# AVIS DE QUARANTAINE & ISOLATION — FICHIER LEGACY CONTENANT DES DONNÉES PERSONNELLES BRUTES

**Statut :** `ISOLÉ / OBSOLÈTE — LECTURE SEULE (NE PAS UTILISER EN PRODUCTION, ML OU TESTS)`  
**Action d'audit :** `ACT-A06` (Option 1 adaptée) — Cohérence B12 / B13  

## Fichier concerné

- `analytics/data/processed/session_features_oct2019.parquet` (`16,56 Mo`, attribut système `ReadOnly`)

## Motifs d'isolation

1. **Présence d'identifiants personnels bruts (`PERSONAL_DATA`)** : contient les colonnes non pseudonymisées `user_id` et `user_session`.
2. **Corruption historique liée à `pandas 3.x`** : un run Airflow antérieur (sous `pandas 3.1.2`) a exécuté `analytics/src/feature_engineering.py` avant correction du cast `.astype("int64")` sur `datetime64[us, UTC]`, corrompant ce fichier local (`290 229` lignes au lieu de `573 046`, 100 % classe `1`, horodatages en 1970). Le bug dans `analytics/src/{feature_engineering,cart_purchase_delay,data_quality}.py` est désormais corrigé (`ACT-A06`).

## Remplacement canonique officiel

- **Dataset ML canonique pseudonymisé :** `data/processed/session_features_oct2019_spark.parquet` (`573 046` sessions totales, `562 366` sessions ML hors censure et multi-utilisateurs, `0` identifiant brut, hashes HMAC-SHA256 `session_id_hash`, `user_id_hash`, `user_session_hash`, utilisé par Spark MLlib B7 et les suites de tests B5/A3/E2E).

## Pourquoi ce fichier n'est pas supprimé ici

Conformément au périmètre de l'audit B13 (`docs/compliance/compliance_action_plan.md`, action `ACT-P0-01`) et au test automatisé `tests/test_b13_compliance.py::test_06_historical_files_with_raw_identifiers_identified_and_untouched`, ce fichier est conservé intact en **lecture seule** comme preuve d'audit traçable jusqu'à exécution formellement autorisée de la purge post-soutenance.
