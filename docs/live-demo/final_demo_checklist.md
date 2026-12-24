# Checklist Finale avant Soutenance Live

## 1. Vérifications techniques pré-soutenance (`-5 min`)
- [ ] Docker Desktop démarré (mode conteneurs Linux).
- [ ] Conteneurs `kafka`, `postgres`, `connect` tous `healthy` (`.\scripts\live_demo\01_check_prereqs_and_docker.ps1`).
- [ ] Espace disque vérifié (`>= 2 Go` libres ; aucune copie du CSV `5,67 Go`).
- [ ] Aucun autre conteneur concurrent sur `19092`, `18083`, `15432`.
- [ ] Exécution à blanc de `powershell -ExecutionPolicy Bypass -File .\scripts\live_demo\run_all_live_demo.ps1` → `[ALL LIVE DEMO CHECKS PASSED]` (`exit 0`).

## 2. Onglets / Fenêtres à préparer à l'écran
- Terminal PowerShell positionné sur `C:\ABONDON PANIER PRJ`.
- Navigateur sur `http://127.0.0.1:18083/` et `http://127.0.0.1:18083/connectors` (API REST Kafka Connect).
- VS Code / JupyterLab ouvert sur :
  - `analytics/notebooks/01_dataset_exploration.ipynb`
  - `analytics/notebooks/02_event_analysis.ipynb`
  - `analytics/notebooks/04_feature_preparation.ipynb`
  - `analytics/reports/sprint1_final_report.md`

## 3. Règles de sécurité pendant la démo
- **NE JAMAIS** exécuter `docker compose down -v`.
- **NE JAMAIS** modifier ou supprimer `data/raw/2019-Oct.csv`.
- **NE JAMAIS** afficher `.env` ou les mots de passe à l'écran.
- **NE JAMAIS** prétendre que Debezium CDC, Spark/Delta, Airflow, MLflow, Superset ou Grafana sont déjà actifs.
