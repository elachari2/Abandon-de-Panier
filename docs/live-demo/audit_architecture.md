# Phase 1 — Audit Global de l'Architecture et de l'État Réel du Projet

**Projet :** Panier Abandonné (Module Processus décisionnel Big Data)  
**Date d'audit :** 2026-12-08  
**Espace disque mesuré :** `2,87 Go` libres sur `238,08 Go` (`235,21 Go` utilisés)

---

## 1. Distinction des niveaux de maturité

Cet audit distingue strictement :
- **Prévu dans l'architecture cible** (documenté pour les sprints suivants) ;
- **Codé** (scripts/modules présents dans le dépôt) ;
- **Configuré** (Docker Compose, SQL, variables d'environnement) ;
- **Démarré** (conteneur/processus actif) ;
- **Fonctionnel et validé** (testé en direct avec preuve d'exécution).

---

## 2. Matrice d'audit complète (Phase 1)

| Composant | 1. Code présent | 2. Configuré | 3. Docker | 4. Démarré | 5. Accessible | 6. Testé réellement | 7. Résultat | 8. Éléments manquants |
|---|---|---|---|---|---|---|---|---|
| **Docker Compose** (`docker-compose.yml`) | Oui | Oui | Oui | Oui (`4.81.0`) | Oui | Oui | `3/3` services `healthy` | Créer `.env` local (actuellement `.env.example`) |
| **Apache Kafka** (`3.9.1` KRaft) | Oui | Oui (`AUTO_CREATE=false`) | Oui | Oui (`healthy`) | Oui (`127.0.0.1:19092`) | Oui | Broker `1` actif, round-trip démo via `demo.ecommerce.events` | Topics métier Sprint 2 + producteur REES46 |
| **Producteur Python REES46** | Non (`ingestion/producers/` vide) | Non (`confluent-kafka 2.8.0` prêt) | Non | Non | N/A | Non | Absent (remplacé en démo par `02_test_kafka_live.py`) | Producteur CSV → Kafka, gestion offsets, contrats |
| **PostgreSQL** (`16.6-alpine`) | Oui (`001_catalog.sql`) | Oui (`wal_level=logical`, table `products`) | Oui | Oui (`healthy`) | Oui (`127.0.0.1:15432`) | Oui | CRUD synthétique + trigger `updated_at` vérifiés | Chargement catalogue initial + rôle CDC |
| **Debezium / Kafka Connect** (`3.0.0.Final`) | Oui (runtime `connect`) | Partiel (plugin PG présent, **0 connecteur**) | Oui | Oui (`healthy`) | Oui (`http://127.0.0.1:18083/`) | Oui (REST + PG slots) | `PostgresConnector 3.0.0.Final` disponible ; `0` slot / `0` publication | Rôle réplication minimal, publication PG, JSON connecteur |
| **Analytics & ML Python** (`analytics/`) | Oui (6 modules, 3 notebooks, 5 rapports) | Oui (`analytics/requirements.txt`) | Non (`.venv`) | N/A | Oui | Oui | `29/29` tests `pytest` passés ; `session_features_oct2019.parquet` (`573 097` sessions) | Entraînement modèle final, enrichissement features, Ticket 4 |
| **Data Quality** (`data_quality.py` vs Great Expectations) | Partiel (Python custom oui ; **GE non**) | Oui (10 contrôles Python) | Non | N/A | Oui | Oui | `8/8` tests + audit `42,45M` lignes (`30 220` doublons, `0` inversion) | Package `great_expectations` et validation streaming |
| **Medallion (`Bronze / Silver / Gold`)** | **Non** | Non | Non | Non | Non | Non | Non implémenté *(Parquet Sprint 1 ≠ Bronze/Silver/Gold)* | Pipelines Bronze, Silver et Gold |
| **Apache Spark & Delta Lake** | **Non** | Non | Non | Non | Non | Non | Absents (`pyspark` / `delta-spark` absents) | Cluster/conteneur Spark, dépendances Delta, jobs streaming |
| **Apache Airflow** | **Non** | Non | Non | Non | Non | Non | Absent (aucun DAG) | Service Airflow et DAGs d'orchestration |
| **MLflow** | **Non** | Non | Non | Non | Non | Non | Absent (`mlflow` / `scikit-learn` absents) | Serveur MLflow, scripts d'entraînement et registry |
| **Superset & Grafana** | **Non** | Non | Non | Non | Non | Non | Absents | Conteneurs BI/monitoring, datasources, dashboards |

---

## 3. Données brutes et stockage disponible

- **Dataset brut :** `data/raw/2019-Oct.csv` (`5 668 612 855` octets, `42 448 764` lignes × `9` colonnes, période `2019-10-01` → `2019-10-31` UTC). Non dupliqué et jamais modifié.
- **Dataset expérimental préparé (Ticket 7 Analytics) :** `analytics/data/processed/session_features_oct2019.parquet` (`33 098 149` octets, `573 097` sessions uniques avec `cart`, `0` valeur manquante).
- **Contrainte matérielle :** avec `~2,87 Go` libres sur disque, aucun conteneur lourd supplémentaire (Spark, Airflow, Superset) ni `2019-Nov.csv` ne doit être téléchargé avant libération d'espace disque.
