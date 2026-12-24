# Phase 6 & 7 — État et Plan de Test Airflow et MLflow / Machine Learning

## 1. Apache Airflow (Phase 6)

- **Présence dans le projet :** **aucun** service Airflow dans `docker-compose.yml`, aucun dossier `dags/`, aucun package `apache-airflow` dans `.venv`.
- **Statut :** **GRIS (Sprint ultérieur)**.
- **Transparence soutenance :** les scripts et notebooks actuels sont exécutés manuellement ou via PowerShell ; aucune orchestration Airflow n'existe encore au Sprint 1.
- **Contrôles prévus dès déploiement Airflow :** accessibilité UI (`:8080`), `airflow dags list`, `airflow dags list-import-errors`, `airflow tasks list <dag_id>`, déclenchement manuel `airflow dags trigger`, vérification des dépendances et logs.

---

## 2. Machine Learning & MLflow (Phase 7)

### État réel constaté
- **MLflow :** **absent** (ni serveur Docker, ni package `mlflow` dans `.venv`).
- **Modèle ML entraîné :** **non développé au Sprint 1** (conformément au Ticket 6 qui excluait l'entraînement).
- **Travaux Analytics & ML réellement terminés (Sprint 1) :**
  1. Exploration complète (`42 448 764` événements) : `analytics/notebooks/01_dataset_exploration.ipynb`.
  2. Analyse événementielle & entonnoir : `analytics/notebooks/02_event_analysis.ipynb`.
  3. Qualité des données : `analytics/src/data_quality.py` + `analytics/reports/data_quality_report.md`.
  4. Définition formelle ML anti-leakage : `analytics/reports/ml_problem_definition.md`.
  5. Dataset expérimental causal au niveau session ($t \le t_0 = t_{\text{first\_cart}}$) : `analytics/data/processed/session_features_oct2019.parquet` (`573 097` sessions, `17` colonnes, `0` valeur manquante) + `analytics/notebooks/04_feature_preparation.ipynb`.
  6. Suite de tests automatisés : `29/29` tests `pytest` passés.

### Travaux restants (Sprint 2)
1. Compléter l'analyse des délais sessionnels (Ticket 4) pour figer la fenêtre d'observation $H$.
2. Valider les décisions métier avec Salma (moment $t_0$, règle sur les `30 220` doublons et `348` sessions multi-utilisateurs, coût FP/FN).
3. Installer `scikit-learn` / `lightgbm` / `mlflow` et lancer le tracking des baselines sur les splits temporels (`train` 01–20 oct., `validation` 21–25 oct., `test` 26–30 oct.).
4. Test de disponibilité MLflow prévu : vérifier `mlflow --version`, `GET http://localhost:5000/`, création d'une expérience de test et lecture d'un run enregistré.
