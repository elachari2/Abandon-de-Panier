# Phase 3 — État et Tests des Couches Medallion (`Bronze -> Silver -> Gold`)

## 1. Constat d'audit réel

À la date du **2026-12-08 (Sprint 1)**, **les couches Medallion (Bronze, Silver, Gold) ne sont pas encore implémentées** dans le dépôt ni dans Docker :
- Aucun dossier `bronze/`, `silver/`, `gold/` n'existe.
- Aucun job Spark Structured Streaming ne consomme les topics Kafka pour écrire en Delta Lake.
- Le fichier `analytics/data/processed/session_features_oct2019.parquet` (`33,10 Mo`, `573 097` sessions) est **uniquement un dataset expérimental Analytics/ML préparé en Python (Ticket 7)** ; il ne doit pas être présenté comme une couche Bronze, Silver ou Gold streaming.

---

## 2. Ce qui est déjà préparé côté Analytics en vue de Bronze / Silver / Gold

| Couche cible | Critères attendus (Phase 3) | État réel actuel | Base déjà validée dans le dépôt |
|---|---|---|---|
| **Bronze** | Arrivée depuis Kafka, conservation brute, timestamps, traçabilité source, format Delta/Parquet, relecture | **Non implémentée** | Flux Kafka `127.0.0.1:19092` vérifié ; format brut `2019-Oct.csv` profilé (`42 448 764` lignes, timestamps UTC valides à 100 %). |
| **Silver** | Nettoyage, gestion nuls/doublons, types, normalisation timestamps, pseudonymisation, quarantaine invalides | **Non implémentée** | Règles identifiées dans `analytics/src/data_quality.py` et `analytics/reports/data_quality_report.md` (`30 220` doublons exacts, `2` `user_session` nulles, `348` sessions multi-users, `137` produits multi-marques). |
| **Gold** | Agrégats analytiques (sessions, vues, paniers, achats, abandons, taux de conversion avec dénominateur) | **Non implémentée** | Formules et dénominateurs validés dans `analytics/reports/event_analysis.md` et `analytics/src/feature_engineering.py` (taux préliminaire d'abandon sur sessions `cart` : `49,07 %` / `573 097` sessions ; `remove_from_cart` absent = `0`). |

---

## 3. Ce qu'il faut expliquer en soutenance (sans fausse démonstration)

- Expliquer clairement à l'encadrante que **le Sprint 1 couvrait le socle Kafka/Postgres/Connect et le cadrage Analytics/ML**, et que **l'implémentation Bronze → Silver → Gold appartient au Sprint 2** avec Spark Structured Streaming et Delta Lake.
- Montrer en complément réel les **contrôles qualité (`data_quality.py`)** et la **table sessionnelle expérimentale (`session_features_oct2019.parquet`)** comme préfiguration exacte des règles Silver et Gold.
