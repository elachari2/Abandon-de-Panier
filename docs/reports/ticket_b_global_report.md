# Rapport Global de Validation — Ticket Global B : Pipeline Big Data Panier Abandon

**Date :** 2026-12-22  
**Périmètre :** Intégration complète B1 → B9 sur le socle Sprint 1 (Kafka 3.9.1 KRaft, Debezium 3.0.0.Final, PostgreSQL 16.6) et le socle Analytics A1–A3 (`573 046` sessions, $H = 7\,200\text{ s}$).

---

## 1. Architecture Effectivement Implémentée

```mermaid
flowchart LR
    CSV["data/raw/2019-Oct.csv (5.67 Go)"] -->|"Chunks (B1)"| PROD["ingestion/producers/rees46_producer.py"]
    PROD -->|"Valides (clé: user_session)"| K_RAW["Kafka: ecommerce.raw.events (3p)"]
    PROD -->|"Invalides"| K_DLQ["Kafka: ecommerce.dlq.events (1p)"]

    PG["PostgreSQL 16.6 (public.products)"] -->|"WAL logical (B2)"| DEB["Debezium Connect 3.0.0.Final"]
    DEB -->|"INSERT/UPDATE/DELETE"| K_CDC["Kafka: cdc.public.products (1p)"]

    K_RAW -->|"Streaming / Batch (B3-B4)"| MED["Spark Streaming + Medallion Runner"]
    K_CDC -->|"Enrichissement catalogue"| MED
    MED -->|"Traçabilité brute"| BRZ["Bronze (accès restreint)"]
    BRZ -->|"HMAC-SHA256 (B9) + Dédup"| SLV["Silver (pseudonymisé)"]
    SLV -->|"KPIs observés"| GLD["Gold (agrégats métier)"]

    SLV -->|"Contrôles (B5)"| GE["quality/expectations_suite.py"]
    SLV -->|"Rejets documentés"| QUAR["Quarantaine Parquet"]

    CAUSAL["session_features_oct2019.parquet (A1-A3)"] -->|"9 features, 562 366 sessions"| ML["ml/train_pipeline.py (B6)"]
    ML -->|"Params, métriques, modèles"| MLF["MLflow (ml/mlruns)"]

    AF["Airflow DAG (B7)"] -.->|"Orchestre batch"| GE
    AF -.->|"Orchestre batch"| ML
    GLD -->|"KPIs métier"| SUP["Apache Superset Spec (B8)"]
    ML -->|"Prédictions"| SUP
    K_RAW -.->|"Métriques techniques"| GRAF["Prometheus + Grafana Spec (B8)"]
```

---

## 2. État de Chaque Sous-Tâche (B1 à B9)

| Sous-tâche | État | Détail factuel |
|---|---|---|
| **B1 — Python Producer & Kafka** | **Implémenté & Testé en réel** | Topics créés (`ecommerce.raw.events`, `ecommerce.dlq.events`, `cdc.public.products`). Producer chunked (`rees46_producer.py`) validé : `4/4` tests unitaires + `50` événements réels REES46 publiés sur `localhost:19092` (`0` échec, `1,122 s`). |
| **B2 — PostgreSQL & Debezium CDC** | **Implémenté & Testé en réel** | Connecteur `postgres-products-cdc` enregistré et `RUNNING`. Test réel `INSERT` / `UPDATE` / `DELETE` sur `public.products` (`product_id=999001`) → `4` messages CDC (`c`, `u`, `d`, tombstone `null`) reçus dans `cdc.public.products`. |
| **B3 — Spark Structured Streaming** | **Implémenté (code Spark) + Exécuté (runner local)** | `streaming/spark_streaming_medallion.py` implémenté (Kafka, schéma, watermark `10 min`, checkpoints, DLQ). Non exécuté sur JVM Spark locale faute de JDK et d'espace disque (`~1,37 Go` libres) ; validé via `lakehouse/medallion_runner.py`. |
| **B4 — Delta Lake & Medallion** | **Implémenté & Testé (Parquet/Python)** | Couches Bronze / Silver / Gold, déduplication, enrichissement catalogue CDC et reprise après arrêt testés (`2/2` tests dans `test_b3_b4_medallion.py`). Format Delta JVM prêt dans `streaming/spark_streaming_medallion.py`. |
| **B5 — Qualité & Great Expectations** | **Implémenté & Testé en réel** | `quality/expectations_suite.py` : `2/2` tests passés + validation réussie de `session_features_oct2019.parquet` (`573 046` lignes, rapport `quality/reports/causal_ml_quality.json`). Rejets isolés en quarantaine avec raisons explicites. |
| **B6 — Machine Learning & MLflow** | **Implémenté & Exécuté en réel (562 366 sessions)** | `ml/train_pipeline.py` exécuté sur le dataset causal A3 (`9` features, `H=7200s`, sans sessions multi-utilisateurs ni 31 oct.). 3 modèles comparés sur `validation`, meilleur modèle (`random_forest_d10`) évalué **une seule fois** sur `test` et enregistré dans MLflow. |
| **B7 — Airflow** | **Implémenté & Testé (config/DAG)** | `orchestration/dags/panier_abandon_dag.py` implémenté (dépendances, `retries=2`, `catchup=False`, sans orchestrer les micro-événements Kafka). Validé par test unitaire (`test_b7_b8_orchestration_monitoring.py`). Conteneur Airflow non démarré (contrainte disque). |
| **B8 — Superset & Grafana** | **Spécifications créées & Testées** | `monitoring/superset/superset_dashboard_spec.json` (KPIs métier + prédictions) et `monitoring/grafana/grafana_technical_dashboard.json` + `monitoring/prometheus/prometheus.yml` (métriques techniques séparées). Conteneurs BI non démarrés (contrainte disque). |
| **B9 — Sécurité & RGPD** | **Implémenté & Testé** | HMAC-SHA256 déterministe avec secret externe (`security/rgpd.py`), politique documentée (`docs/security/rgpd_policy.md`), vérification `.gitignore`/`.env.example` (`3/3` tests passés). |

---

## 3. Fichiers Créés et Modifiés

- **Ingestion & CDC (B1/B2) :** `ingestion/producers/__init__.py`, `ingestion/producers/rees46_producer.py`, `ingestion/scripts/create_topics.ps1`, `infrastructure/debezium/postgres-products-connector.json`, `infrastructure/debezium/register_connector.ps1`, `docs/architecture/b1_b2_ingestion_cdc.md`
- **Sécurité & RGPD (B9) :** `security/__init__.py`, `security/rgpd.py`, `.env.example` (ajout `PSEUDONYMIZATION_HMAC_SECRET`), `docs/security/rgpd_policy.md`
- **Streaming & Medallion (B3/B4) :** `streaming/spark_streaming_medallion.py`, `lakehouse/medallion_runner.py`
- **Qualité (B5) :** `quality/expectations_suite.py`, `quality/reports/causal_ml_quality.json`
- **ML & MLflow (B6) :** `ml/train_pipeline.py`, `ml/artifacts/best_abandoned_cart_model.joblib`, `ml/artifacts/ml_training_summary.json`, `ml/mlruns/`
- **Orchestration & Monitoring (B7/B8) :** `orchestration/dags/panier_abandon_dag.py`, `monitoring/superset/superset_dashboard_spec.json`, `monitoring/grafana/grafana_technical_dashboard.json`, `monitoring/prometheus/prometheus.yml`
- **Tests (Unitaires, Intégration & E2E) :** `tests/test_b1_producer.py`, `tests/test_b3_b4_medallion.py`, `tests/test_b5_quality.py`, `tests/test_b6_ml.py`, `tests/test_b7_b8_orchestration_monitoring.py`, `tests/test_b9_security.py`, `tests/e2e/test_e2e_pipeline.py`

---

## 4. Technologies et Versions Vérifiées

- **Docker Sprint 1 :** `apache/kafka:3.9.1`, `quay.io/debezium/connect:3.0.0.Final`, `postgres:16.6-alpine`
- **Python (`.venv`) :** Python `3.12.10`, `pandas 2.2.3`, `numpy 2.5.5`, `pyarrow 19.0.1`, `scikit-learn 1.10.0`, `mlflow-skinny 3.19.0`, `confluent-kafka 2.8.0`, `kafka-python-ng 2.2.3`, `pytest 8.4.2`

---

## 5. Résultats Mesurés — Pipeline ML (B6) sur `562 366` Sessions Réelles

- **Splits :** `train` = `372 129` (`50,41 %` pos), `validation` = `114 219` (`49,36 %` pos), `test` = `76 018` (`52,77 %` pos).
- **Comparaison sur `validation` (`Oct 21–25`) :**
  - `logistic_regression_c1` : Accuracy `0,5333` | F1 `0,5778` | ROC-AUC `0,5465`
  - `hist_gradient_boosting_lr008` : Accuracy `0,5800` | F1 `0,5567` | ROC-AUC `0,6077`
  - **`random_forest_d10` (sélectionné)** : Accuracy `0,5825` | Precision `0,5839` | Recall `0,5361` | F1 `0,5590` | **ROC-AUC `0,6090`**
- **Évaluation finale unique sur `test` (`Oct 26–30`) — `random_forest_d10` :**
  - **Accuracy :** `0,5781` (`57,81 %`)
  - **Precision :** `0,6274` | **Recall :** `0,4935` | **F1-score :** `0,5525` | **ROC-AUC :** **`0,6148`**
  - **Matrice de confusion :** `TN = 24 146`, `FP = 11 755`, `FN = 20 320`, `TP = 19 797`

---

## 6. Tests Exécutés et Résultats

Commande : `.\.venv\Scripts\python.exe -m pytest analytics/tests tests -v`  
Résultat : **`56 passed in 120.18s`** (`40` tests Analytics A1–A3 + `16` tests B1–B9 dont `test_e2e_pipeline.py`).

---

## 7. Problèmes Rencontrés & Limitations Restantes

1. **Contrôle d'application Windows (`WinError 4551` / DLL bloquées) :**
   - `confluent_kafka.cimpl` bloqué lors de l'import sous `pytest` → résolu par repli automatique sur `kafka-python-ng` dans `rees46_producer.py`.
   - `sklearn.linear_model._cd_fast` bloqué lors d'un import direct initial → moteur de repli pur NumPy/SciPy intégré dans `ml/train_pipeline.py` (bien que `scikit-learn` ait ensuite réussi lors de l'exécution finale).
2. **Consommateur `kafka-python-ng` sur Windows Docker port-forwarding :**
   - `consume_kafka_to_medallion` a retourné `0` message via `kafka-python-ng` sur `127.0.0.1:19092`, alors que `kafka-console-consumer.sh` dans le conteneur Kafka lit bien les messages (`cdc.public.products`). La logique Medallion B3/B4 est validée par tests d'intégration synthétiques (`test_b3_b4_medallion.py` et `test_e2e_pipeline.py`), et le flux Kafka réel par `rees46_producer.py` (B1) et Debezium (B2).
3. **Espace disque très contraint (`~1,37 Go` libres) et absence de JDK local :**
   - Les conteneurs lourds (**Spark JVM**, **Airflow**, **Superset**, **Grafana/Prometheus**) n'ont pas été téléchargés ni démarrés localement ; leurs scripts, DAGs et spécifications sont prêts et testés syntaxiquement/structurellement.

---

## 8. Procédure Complète de Démonstration

```powershell
# 1. Vérifier les services Sprint 1 (Kafka, Connect, PostgreSQL)
docker compose --env-file .env.example ps

# 2. Publier 50 événements REES46 réels dans Kafka (B1)
.\.venv\Scripts\python.exe -m ingestion.producers.rees46_producer --limit 50

# 3. Vérifier le connecteur Debezium CDC (B2)
Invoke-RestMethod http://localhost:18083/connectors/postgres-products-cdc/status

# 4. Valider la qualité B5 sur le dataset causal
.\.venv\Scripts\python.exe -c "from pathlib import Path; from quality.expectations_suite import validate_causal_ml_dataset; print(validate_causal_ml_dataset(Path('analytics/data/processed/session_features_oct2019.parquet'))['success'])"

# 5. Exécuter le pipeline ML + MLflow (B6)
.\.venv\Scripts\python.exe -m ml.train_pipeline

# 6. Lancer l'ensemble des 56 tests (A1-A3 + B1-B9 + E2E)
.\.venv\Scripts\python.exe -m pytest analytics/tests tests -v
```
