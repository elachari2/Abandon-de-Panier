# Catalogue des Tests Live (Sprint 1)

Ce catalogue recense tous les tests reproductibles utilisables lors de la soutenance, classés par statut réel.

| ID | Composant | Script / Commande | Type de test | Statut | Impact disque / données |
|---|---|---|---|---|---|
| `T-01` | Docker & Ports | `scripts/live_demo/01_check_prereqs_and_docker.ps1` | Santé conteneurs, ports `19092/18083/15432`, API Connect | **Exécutable live** | Lecture seule (`0` octet) |
| `T-02` | Kafka (`demo.ecommerce.events`) | `scripts/live_demo/02_test_kafka_live.ps1` | AdminClient + Producer JSON + validation schéma + Consumer | **Exécutable live** | Messages démo isolés (`demo_run_id`), rétention 24h |
| `T-03` | PostgreSQL (`products`) + Debezium audit | `scripts/live_demo/03_test_postgres_and_debezium.ps1` | Connexion, `wal_level`, CRUD (`999999001`) + trigger + nettoyage + audit slots/connecteurs | **Exécutable live** (CRUD) / **Audit seul** (CDC) | `0` ligne résiduelle (DELETE en fin de test) |
| `T-04` | Data Quality & Scénarios A/B/C + Parquet | `scripts/live_demo/04_test_analytics_live.ps1` | Détection anomalies + features causales $t \le t_0$ + `pytest analytics/tests -v` (`29` tests) | **Exécutable live** | Lecture seule / en mémoire |
| `T-05` | Suite complète | `scripts/live_demo/run_all_live_demo.ps1` | Enchaînement `01` → `04` avec codes retour | **Exécutable live** | Léger et non destructif |
| `T-06` | Medallion (Bronze/Silver/Gold) | — | Non implémenté | **Non exécutable (Sprint 2+)** | — |
| `T-07` | Spark & Delta Lake | — | Non installé / non déployé | **Non exécutable (Sprint 2+)** | — |
| `T-08` | Airflow / MLflow / Superset / Grafana | — | Non déployés | **Non exécutables (Sprint 2+)** | — |
