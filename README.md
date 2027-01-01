# PANIER ABANDON — Plateforme Big Data & IA de Prédiction de Conversion après Ajout au Panier

Plateforme Big Data décisionnelle et Machine Learning (Projet de Fin d'Année — Ingénierie Informatique, option IA & DATA, EMSI) dédiée à la prédiction de la conversion d'achat dans les **2 heures (`H = 7 200 s`)** suivant le premier ajout au panier (`t0`), à partir du dataset e-commerce **REES46 (`2019-Oct.csv`, `5,67 Go`, `42,45 M` d'événements)**.

---

## 1. Objectif métier & problématique scientifique

- **Problématique :** identifier dès le premier événement `cart` d'une session (`t0`) la probabilité qu'un achat (`purchase`) survienne dans `(t0, t0 + 2h]`, afin de déclencher des actions métier ciblées sans utiliser aucune information future (*zéro data leakage*).
- **Contrainte volumétrique :** le fichier brut `data/raw/2019-Oct.csv` (`42 448 764` lignes) est systématiquement traité par chunks ou par Spark distribué (jamais chargé intégralement en RAM).
- **Honnêteté du périmètre démontré :**
  - Le modèle MLlib **B7/B8** est entraîné et évalué sur l'ensemble du mois d'octobre 2019 (`573 046` sessions éligibles → `562 366` sessions ML hors censure à droite et `5` sessions multi-utilisateurs).
  - Le Lakehouse Delta local (**B1–B6 / B10**) contient un **échantillon contrôlé** (`605` événements Kafka RAW, `8` événements CDC PostgreSQL, `505` événements Silver valides, `215` sessions Silver, `1` heure Gold) validant la chaîne de bout en bout sans saturer le poste local.

---

## 2. Architecture globale (Kappa / Lakehouse Médaillon)

L'architecture combine une **ingestion streaming continue en couche Bronze** (Kafka KRaft + Debezium CDC + Spark Structured Streaming) et des **transformations incrémentales idempotentes en couches Silver et Gold** (Delta Lake 3.3.1 + Great Expectations + pseudonymisation HMAC-SHA256), orchestrées par Apache Airflow et servies en lecture seule vers Superset.

```mermaid
flowchart LR
    CSV["REES46 CSV (5,67 Go / 42,4M)"] -->|"Chunks B1"| PROD["Producer Kafka"]
    PROD -->|"Valides"| KRAW["Kafka: ecommerce.raw.events (3p)"]
    PROD -->|"Rejets"| KDLQ["Kafka: ecommerce.dlq.events (1p)"]

    PG["PostgreSQL 16.6 (products, TLS)"] -->|"WAL logical + debezium_cdc"| DEB["Debezium Connect 3.0.0"]
    DEB -->|"CDC c/u/d"| KCDC["Kafka: cdc.public.products (1p)"]

    KRAW -->|"Spark Structured Streaming (B3/B4)"| BRZ["Delta Bronze (identifiants bruts)"]
    KCDC -->|"Spark Structured Streaming (B3/B4)"| BRZ

    BRZ -->|"HMAC-SHA256 + Dédup + GE (B5)"| SLV["Delta Silver (pseudonymisé)"]
    SLV -->|"Agrégats + Features + GE (B6)"| GLD["Delta Gold (KPIs & Features)"]

    GLD -->|"Export atomique sans *_hash (ACT-A07)"| SQLITE["Volume isolé bi_serving_data (gold_bi.sqlite :ro)"]
    SQLITE -->|"5 dashboards / 32 charts"| SUP["Apache Superset 6.1.0"]

    PARQ["Parquet Spark B7 (562 366 sessions, HMAC)"] -->|"Spark MLlib (B7)"| MLF["MLflow 2.17.2 (panier_abandon_gbt v1)"]
    AF["Airflow 3.4.1 (5 DAGs B9)"] -->|"HTTP allowlist"| PRX["spark-docker-proxy (read-only)"]
    PRX -->|"CLI B3-B8"| BRZ
    PROM["Prometheus 2.55.1 + Exporters"] -->|"12/12 requêtes PromQL"| GRAF["Grafana 11.3.1"]
```

---

## 3. Stack déployée (12 conteneurs Docker, `127.0.0.1` uniquement)

Tous les services sont configurés avec `restart: unless-stopped` et leurs ports hôtes sont liés exclusivement à `127.0.0.1`.

| Service / Conteneur | Technologie & Version | Port hôte (`127.0.0.1`) | Rôle principal |
|---|---|---:|---|
| `abandon-de-panier-main-kafka-1` | Apache Kafka `3.9.1` (KRaft) | `19092` | Bus événementiel (`ecommerce.raw.events`, `ecommerce.dlq.events`, `cdc.public.products`) |
| `abandon-de-panier-main-postgres-1` | PostgreSQL `16.6-alpine` (TLS) | `15432` | 3 bases isolées (`ecommerce`, `mlflow`, `airflow`) et rôles dédiés à privilèges minimaux (`debezium_cdc`, `mlflow_svc`, `airflow_svc`, `monitor_ro`) |
| `abandon-de-panier-main-connect-1` | Debezium Connect `3.0.0.Final` | `18083` | CDC WAL logique (`postgres-products-cdc`, rôle `debezium_cdc`, `sslmode=require`) |
| `panier-abandon-spark-b3` | Apache Spark `3.5.3` + Delta `3.3.1` + GE `0.18.21` | *(interne)* | Streaming Bronze, transformations Silver/Gold, MLlib B7, export SQLite BI |
| `panier-abandon-mlflow` | MLflow `2.17.2` (Basic Auth) | `5000` | Tracking Server & Model Registry (`panier_abandon_gbt` v1), backend `mlflow_svc` |
| `panier-abandon-airflow` | Apache Airflow `3.4.1` (LocalExecutor) | `8080` | Orchestration modulaire (5 DAGs B9, pool sérialisé `spark_lakehouse_pool`), backend `airflow_svc` |
| `panier-abandon-spark-proxy` | Proxy Docker filtrant (`read_only`, non-root) | *(interne)* | Remplace le montage direct `/var/run/docker.sock` ; allowlist stricte sur `panier-abandon-spark-b3` |
| `panier-abandon-superset` | Apache Superset `6.1.0` (`Talisman` CSP) | `8088` | 5 dashboards BI, 32 graphiques, 12 filtres ; monte **uniquement** `bi_serving_data:ro` (Bronze physiquement absent) |
| `panier-abandon-prometheus` | Prometheus `v2.55.1` (Basic Auth) | `9090` | Collecte métriques `3/3` targets `UP` (Prometheus, PostgreSQL Exporter, Kafka Exporter) |
| `panier-abandon-grafana` | Grafana `11.3.1` | `3000` | Tableau de bord technique (6 panels, 12/12 requêtes PromQL actives, suivi slot CDC) |
| `panier-abandon-postgres-exporter` | Postgres Exporter `v0.16.0` | *(interne)* | Métriques PostgreSQL & réplication logique via rôle `monitor_ro` |
| `panier-abandon-kafka-exporter` | Kafka Exporter `v1.8.0` | *(interne)* | Métriques topics/partitions/consumer groups (`--group.exclude=^connect-cluster$`) |

---

## 4. Résultats Machine Learning (Tickets A1–A3, B7, B8)

- **Cible (`H = 2 h`) :** `target_purchased = 1` si `purchase` dans `(t0, t0 + 7200 s]`, `0` sinon avec fenêtre complètement observable (`T_max - t0 >= 7200 s`).
- **Prévention du data leakage :** 9 variables causales strictement calculées à `t <= t0`, exclusion des 2 variables constantes à `t0` (`cart_count`, `unique_products_added`), exclusion des `5` sessions multi-utilisateurs et de la marge du 31 octobre (`right_censor_margin`), **split temporel strict** (`Train` 1–20 oct. : `372 132`, `Validation` 21–25 oct. : `114 220`, `Test` 26–30 oct. : `76 019` — total `562 366` sessions).
- **Modèles comparés sur Validation (Spark MLlib) :** `LogisticRegression`, `RandomForestClassifier`, `GBTClassifier`.
- **Modèle sélectionné & évalué une seule fois sur Test :** **`GBTClassifier`** (`models:/panier_abandon_gbt/1`) :
  - **ROC-AUC Test :** `0.612566` *(vs `0.50` aléatoire)*
  - **PR-AUC Test :** `0.632839` *(vs `~0.506` prévalence positive)*
  - **Interprétation honnête :** signal comportemental réel mais modeste, attendu sur des features de première session sans historique client multi-sessions ni contexte marketing/prix concurrent ; le modèle reste volontairement au statut **`not_promoted_manual_gate`**.

---

## 5. Organisation du dépôt : Modules Actifs vs Modules Legacy

### Modules actifs de la plateforme finale (B1–B13)
- `streaming/producer/` — Producer Kafka chunked REES46 avec validation & DLQ (`B1`).
- `infrastructure/debezium/` & `infrastructure/postgres/` — DDL `products`, TLS, rôle `debezium_cdc` et enregistrement connecteur CDC (`B2`, `B11`).
- `streaming/spark_jobs/` & `streaming/lakehouse/` — Spark Structured Streaming Bronze (`B3`/`B4`), Silver HMAC-SHA256 + Great Expectations (`B5`), Gold KPIs/Features + export BI sans `*_hash` (`B6`, `B10`).
- `ml/prepare_spark_dataset.py`, `ml/spark_mllib_pipeline.py`, `ml/mlflow_*.py`, `ml/cli.py` — Dataset Spark pseudonymisé (`data/processed/session_features_oct2019_spark.parquet`), entraînement Spark MLlib (`B7`) et Registry MLflow (`B8`).
- `orchestration/dags/{bronze,silver,gold,ml,global}_pipeline_dag.py` — 5 DAGs modulaires Airflow (`B9`).
- `monitoring/{superset,prometheus,grafana}/` — Provisioning BI Superset (`5` dashboards, `32` charts), Prometheus et Grafana (`B10`).
- `security/` — Pseudonymisation HMAC-SHA256, proxy Docker filtrant (`docker_exec_proxy.py`), certificats TLS locaux et scripts de durcissement (`B11`).
- `docs/governance/`, `docs/compliance/`, `docs/final_audit/` — Gouvernance (`B12`), audit RGPD / Loi marocaine 09-08 (`B13`) et dossier d'audit final pré-soutenance.

### Modules et fichiers historiques conservés (non utilisés par le pipeline actif)
- `ingestion/producers/`, `lakehouse/`, `ml/train_pipeline.py`, `orchestration/dags/panier_abandon_dag.py` (`[LEGACY — PAUSED]`) : prototypes Python locaux du Sprint 1 / Ticket B initial, conservés pour compatibilité des tests unitaires/E2E.
- `analytics/data/processed/session_features_oct2019.parquet` et `lakehouse/data/{bronze/events,silver/events,gold/session_kpis}.parquet` : **isolés en lecture seule (`ReadOnly`)** avec avis de quarantaine (`LEGACY_PII_QUARANTINE_NOTICE.md`) ; conservés intacts sans suppression afin de préserver les preuves de l'audit B13 (`tests/test_b13_compliance.py::test_06`).

---

## 6. Prérequis, démarrage et vérifications rapides

### Prérequis
- Windows 11 avec Docker Desktop (conteneurs Linux) et Docker Compose v2 (`32 Go` RAM recommandés pour les 12 conteneurs).
- Python `3.12` (`.venv`) pour les utilitaires et suites de tests locales.
- Fichier `.env` local créé depuis `.env.example` (ne jamais committer `.env` ni exposer ses secrets).

### Vérifier l'état de la plateforme (lecture seule)

```powershell
# 1. Vérifier les 12 conteneurs
docker ps --format "table {{.Names}}\t{{.Status}}"

# 2. Vérifier le connecteur Debezium CDC (RUNNING)
Invoke-RestMethod http://127.0.0.1:18083/connectors/postgres-products-cdc/status

# 3. Vérifier les 5 dashboards et 32 graphiques Superset (lecture seule)
docker exec panier-abandon-superset python /opt/superset-scripts/validate_bi_dashboards.py

# 4. Exécuter les suites de tests non destructives sur l'hôte
.\.venv\Scripts\python.exe -m pytest -v analytics/tests/ tests/test_b5_quality.py tests/test_b12_governance.py tests/test_b13_compliance.py
```

> **Protection des données locales :** ne jamais exécuter `docker compose down -v` (supprimerait Kafka, PostgreSQL, Delta Lake, MLflow et Superset) et ne jamais lancer l'ingestion massive des `42,4 M` d'événements sur un poste local sans dimensionnement dédié.

---

## 7. Documentation de référence

| Domaine | Document principal |
|---|---|
| **Audit final & préparation soutenance** | [`docs/final_audit/FINAL_PROJECT_AUDIT.md`](docs/final_audit/FINAL_PROJECT_AUDIT.md) · [`DEMO_RUNBOOK.md`](docs/final_audit/DEMO_RUNBOOK.md) · [`DEFENSE_QA.md`](docs/final_audit/DEFENSE_QA.md) · [`PROJECT_READINESS_SCORE.md`](docs/final_audit/PROJECT_READINESS_SCORE.md) |
| **Streaming & Lakehouse (B1–B6)** | [`docs/streaming/ticket_b3_validation.md`](docs/streaming/ticket_b3_validation.md) · [`docs/lakehouse/ticket_b4_validation.md`](docs/lakehouse/ticket_b4_validation.md) · [`docs/lakehouse/ticket_b5_validation.md`](docs/lakehouse/ticket_b5_validation.md) · [`docs/lakehouse/ticket_b6_validation.md`](docs/lakehouse/ticket_b6_validation.md) |
| **MLlib, MLflow & Airflow (B7–B9)** | [`docs/ticket_b7_validation.md`](docs/ticket_b7_validation.md) · [`docs/mlflow_documentation.md`](docs/mlflow_documentation.md) · [`docs/airflow_documentation.md`](docs/airflow_documentation.md) · [`docs/reports/ticket_b9_validation.md`](docs/reports/ticket_b9_validation.md) |
| **BI & Observabilité (B10)** | [`docs/reports/ticket_b10_validation.md`](docs/reports/ticket_b10_validation.md) |
| **Sécurité, Gouvernance & Conformité (B11–B13)** | [`docs/reports/ticket_b11_security_audit.md`](docs/reports/ticket_b11_security_audit.md) · [`docs/governance/data_governance_policy.md`](docs/governance/data_governance_policy.md) · [`docs/compliance/b13_compliance_audit_report.md`](docs/compliance/b13_compliance_audit_report.md) |

---

## 8. Limites assumées (environnement local PFA)

- Déploiement local mono-nœud Docker (`replication.factor = 1` sur Kafka, `LocalExecutor` sur Airflow, pas de haute disponibilité).
- Kafka fonctionne en `PLAINTEXT` sur le réseau interne Docker et Debezium Connect REST ne dispose pas d'authentification dédiée (exposition restreinte à `127.0.0.1`).
- Le conteneur Spark conserve les privilèges par défaut de son image de base (remédiation non-root planifiée en industrialisation).
- La purge automatisée Delta (`DELETE` / `VACUUM`) et la suppression définitive des 4 Parquets legacy isolés relèvent du plan d'action post-soutenance (B12/B13).
