# AVIS DE QUARANTAINE & ISOLATION — FICHIERS PARQUET LEGACY (SPRINT 1 / PYTHON LOCAL)

**Statut :** `ISOLÉ / OBSOLÈTE — LECTURE SEULE (NE PAS UTILISER EN PRODUCTION OU BI)`  
**Action d'audit :** `ACT-A06` (Option 1 adaptée) — Cohérence B12 / B13  

## Fichiers concernés (conservés en attribut `ReadOnly`)

1. `lakehouse/data/bronze/events.parquet` (`27,9 Ko`) — contient `user_id` et `user_session` bruts.
2. `lakehouse/data/silver/events.parquet` (`22,8 Ko`) — ancien prototype local contenant `user_session` brut.
3. `lakehouse/data/gold/session_kpis.parquet` (`9,3 Ko`) — ancien prototype local contenant `user_session` brut.

## Remplacement canonique officiel

- **Lakehouse Médaillon actif (B4/B5/B6/B10) :** tables Delta Lake 3.3.1 hébergées dans le volume Docker `abandon-de-panier-main_lakehouse_delta_data` (`/opt/lakehouse/{bronze,silver,gold}`) avec pseudonymisation HMAC-SHA256 sur `user_id`, `user_session` et `session_id` en Silver/Gold, et serving BI isolé dans `abandon-de-panier-main_bi_serving_data` (`/opt/lakehouse/serving/gold_bi.sqlite`, 0 identifiant brut, 0 colonne `*_hash`).

## Pourquoi ces fichiers ne sont pas supprimés ici

Conformément au périmètre de l'audit B13 (`docs/compliance/compliance_action_plan.md`, action `ACT-P0-01`) et au test automatisé `tests/test_b13_compliance.py::test_06_historical_files_with_raw_identifiers_identified_and_untouched`, ces trois fichiers historiques sont conservés intacts en **lecture seule** comme preuves d'audit traçables jusqu'à exécution formellement autorisée de la purge post-soutenance.
