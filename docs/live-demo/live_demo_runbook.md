# Phase 9 — Runbook de Démonstration Technique Live

## 1. Parcours réel démontrable devant l'encadrante

| Étape | Action live | Composant prouvé | État réel |
|---:|---|---|---|
| 1 | Vérifier les conteneurs Docker, ports et API Connect (`01_check_prereqs_and_docker.ps1`) | Docker, Kafka, PostgreSQL, Connect REST | **Live OK** |
| 2 | Vérifier les topics et exécuter `PRODUCER -> demo.ecommerce.events -> CONSUMER` (`02_test_kafka_live.ps1`) | Kafka broker KRaft + validation JSON/clé | **Live OK** |
| 3 | Exécuter CRUD `products` + vérifier `wal_level=logical` et l'absence de connecteur CDC (`03_test_postgres_and_debezium.ps1`) | PostgreSQL + trigger `updated_at` + readiness Debezium | **Live OK (CRUD) / Audit seul (CDC)** |
| 4 | Démontrer la détection d'anomalies, les scénarios A/B/C et les `29` tests (`04_test_analytics_live.ps1`) | Data Quality + Feature Engineering causal $t \le t_0$ + Parquet (`573 097` sessions) | **Live OK** |
| 5 | Ouvrir les notebooks exécutés (`01`, `02`, `04`) et `analytics/reports/sprint1_final_report.md` | Résultats sur `42,45M` lignes et cadrage ML | **Live OK (lecture)** |
| 6 | Présenter honnêtement la roadmap Sprint 2 (CDC actif, Spark/Delta Bronze-Silver-Gold, Airflow, MLflow, Superset/Grafana) | Transparence architecturale | **Documenté** |

---

## 2. Trois scénarios métier (résultats attendus et limites d'interprétation)

Tous les événements ci-dessous utilisent des identifiants isolés (`demo-scen-A`, `demo-scen-B`, `demo-scen-C`, `product_id = 9001..9003`) :

### Scénario A : `view -> cart -> purchase` (`demo-scen-A`)
- **Comportement :** consultation (`10:00`), ajout panier à `t0 = 10:03`, achat (`10:08`).
- **Résultat dans le moteur causal (`feature_engineering.py`) :** `view_count=1`, `cart_count=1`, `session_duration=180.0s`, `total_cart_value=200.0`, **`target_purchased=1`**.
- **Limite d'interprétation :** si plusieurs ajouts panier surviennent *après* `t0`, ils ne sont pas comptés dans les features à `t0 = first_cart` pour éviter le *data leakage*.

### Scénario B : `view -> cart -> aucune purchase observée` (`demo-scen-B`)
- **Comportement :** consultation (`11:00`), ajout panier à `t0 = 11:05`, aucun achat observé.
- **Résultat :** `view_count=1`, `cart_count=1`, `session_duration=300.0s`, `total_cart_value=350.0`, **`target_purchased=0`** (panier abandonné observé).
- **Limite d'interprétation :** risque de censure droite (*right-censoring*) si la fenêtre d'observation s'interrompt avant un achat tardif ou si l'utilisateur achète dans une session suivante (`user_id` identique : `49,07 %` d'abandon au niveau session vs `39,85 %` au niveau utilisateur sur octobre 2019).

### Scénario C : `view -> cart -> remove_from_cart` (`demo-scen-C` — synthétique)
- **Comportement :** consultation (`12:00`), ajout panier à `t0 = 12:01`, retrait synthétique (`12:04`).
- **Résultat observé :** `view_count=1`, `cart_count=1`, `session_duration=60.0s`, `total_cart_value=120.0`, `remove_from_cart_count=0` à $t_0$ (car le retrait a lieu à `12:04 > t0`), **`target_purchased=0`**.
- **Limite critique à signaler :** dans le dataset réel `data/raw/2019-Oct.csv`, **`remove_from_cart` n'existe pas (`0` occurrence sur `42 448 764` lignes)**. Ce scénario est purement synthétique pour montrer comment le code gère ce type s'il apparaissait dans une future source.

---

## 3. Ordre de présentation recommandé (10 à 15 minutes)

1. **0:00 – 2:00 | Contexte & Architecture Sprint 1 vs Sprint 2 :** montrer le `README.md`, `docker-compose.yml` et `docs/live-demo/audit_architecture.md` (distinction stricte entre ce qui est déployé et les briques Sprint 2+).
2. **2:00 – 4:30 | Santé Docker & Kafka Live (`01` + `02`) :** exécuter `01_check_prereqs_and_docker.ps1` puis `02_test_kafka_live.ps1` → montrer le broker, le rejet d'un payload invalide et la circulation réelle des 4 messages JSON dans `demo.ecommerce.events`.
3. **4:30 – 7:00 | PostgreSQL & Préparation Debezium (`03`) :** exécuter `03_test_postgres_and_debezium.ps1` → montrer `wal_level=logical`, le CRUD sur `products`, le trigger `updated_at` et l'état réel des plugins Connect (`PostgresConnector` prêt, 0 connecteur enregistré).
4. **7:00 – 11:00 | Analytics & Data Science sur `42,45M` lignes (`04` + Notebooks) :** exécuter `04_test_analytics_live.ps1`, montrer les scénarios A/B/C, la détection d'anomalies, les graphiques de `02_event_analysis.ipynb` (absence de `remove_from_cart`, achats directs sans `cart`) et le Parquet causal `session_features_oct2019.parquet` (`573 097` sessions, `0` nul) + `29/29` tests `pytest`.
5. **11:00 – 13:30 | Limites, décisions métier et suite Sprint 2 :** conclure sur `analytics/reports/sprint1_final_report.md` (espace disque, Ticket 4, CDC Debezium, Spark/Delta, MLflow).
