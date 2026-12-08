# Rapport Final de Revue et Validation — Sprint 1 (Analytics & ML)

**Projet :** Panier Abandonné (Module Processus décisionnel Big Data)  
**Périmètre audité :** Tickets 1 à 8 du module `analytics/`  
**Date de revue :** 2026-12-08  
**Statut global du Sprint 1 Analytics & ML :** **PARTIELLEMENT TERMINÉ** (Tickets 1, 2, 3, 5, 6, 7 et 8 terminés et testés ; Ticket 4 non assigné séparément et partiellement couvert par les Tickets 3 et 7).

---

## 1. Objectif du Sprint 1 (Analytics & ML)

Préparer l'environnement Analytics & Machine Learning sur le dataset **REES46 (`2019-Oct.csv`)** sans impacter le socle Docker/Kafka/PostgreSQL existant ni modifier ou dupliquer les données brutes :
- Mettre en place une structure `analytics/` reproductible et adaptée aux données volumineuses (`5,67 Go`) par traitement progressif (chunks).
- Profiler le dataset réel, analyser les événements e-commerce et auditer la qualité des données.
- Cadrer formellement le problème ML d'abandon de panier (cible, $t_0$, anti-leakage, split temporel) et préparer un premier dataset expérimental causal au niveau session.

---

## 2. Bilan par ticket (Tickets 1 à 7)

| Ticket | Intitulé | Statut | Justification factuelle |
|---|---|---:|---|
| **Ticket 1** | Dataset Acquisition & Setup | **TERMINÉ** | Structure `analytics/` créée, `requirements.txt` & `README.md` rédigés, source brute `data/raw/2019-Oct.csv` vérifiée sans duplication, configuration de lecture par chunks (`chunk_reader.py`), tests `test_ticket1_setup.py` (7) et `test_chunk_reader.py` (4) passés. |
| **Ticket 2** | Dataset Exploration & Profiling | **TERMINÉ** | `dataset_profiler.py`, notebook `01_dataset_exploration.ipynb` exécuté sans erreur (`8/8` cellules, `3` graphiques), rapport `dataset_profile.md` produit avec séparation explicite complet/partiel, `3` tests passés. |
| **Ticket 3** | E-Commerce Event Analysis | **TERMINÉ** | `event_analyzer.py`, notebook `02_event_analysis.ipynb` exécuté sans erreur (`6/6` cellules, `6` graphiques), rapport `event_analysis.md` avec distinction événements/sessions/utilisateurs et dénominateurs explicites, `2` tests passés. |
| **Ticket 4** | *(Analyse approfondie des sessions)* | **PARTIEL** | **Aucun ticket dédié ni notebook `03_*` n'a été assigné/exécuté dans ce sprint.** Des métriques sessionnelles préliminaires sont disponibles via les Tickets 3 et 7 (`9 244 421` sessions totales, `573 097` sessions `cart`), mais l'analyse empirique complète des délais `cart -> purchase` (pour calibrer la fenêtre $H$) et des séquences sessionnelles reste à compléter. |
| **Ticket 5** | Data Quality Analysis | **TERMINÉ** | `data_quality.py` (10 contrôles réutilisables + détection exacte en 2 passes des doublons globaux), `data_quality_report.md` chiffré sur 100 % des `42,45M` lignes, `8` tests unitaires sur données synthétiques passés. |
| **Ticket 6** | ML Problem Definition | **TERMINÉ** | `ml_problem_definition.md` complet (unité, classes `0`/`1`, $t_0 = t_{\text{first\_cart}}$, anti-leakage, déséquilibre/dérive, split temporel, censure droite, décisions métier), test de complétude `test_ml_problem_definition.py` (1) passé. |
| **Ticket 7** | Feature Engineering Preparation | **TERMINÉ** | `feature_engineering.py`, notebook `04_feature_preparation.ipynb` exécuté sans erreur (`4/4` cellules, `1` figure multi-panneaux), dataset `analytics/data/processed/session_features_oct2019.parquet` (`33,10 Mo`, `573 097` sessions, `0` nul), `4` tests passés. |

---

## 3. Inventaire des fichiers créés

- **Configuration, documentation et dépendances :**
  - `analytics/__init__.py`, `analytics/.gitignore`, `analytics/README.md`, `analytics/requirements.txt`, `analytics/data/raw/README.md`
  - Dossiers initialisés (`.gitkeep`) : `analytics/notebooks/`, `analytics/reports/`, `analytics/data/raw/`, `analytics/data/processed/`, `analytics/data/samples/`
- **Code source réutilisable (`analytics/src/`) :**
  - `analytics/src/dataset_config.py` (`4 469` octets)
  - `analytics/src/chunk_reader.py` (`4 074` octets)
  - `analytics/src/dataset_profiler.py` (`13 336` octets)
  - `analytics/src/event_analyzer.py` (`16 913` octets)
  - `analytics/src/data_quality.py` (`23 771` octets)
  - `analytics/src/feature_engineering.py` (`18 224` octets)
- **Notebooks exécutés (`analytics/notebooks/`) :**
  - `analytics/notebooks/01_dataset_exploration.ipynb` (`194 937` octets — `8/8` cellules exécutées, `0` erreur, `3` graphiques)
  - `analytics/notebooks/02_event_analysis.ipynb` (`575 570` octets — `6/6` cellules exécutées, `0` erreur, `6` graphiques)
  - `analytics/notebooks/04_feature_preparation.ipynb` (`229 853` octets — `4/4` cellules exécutées, `0` erreur, `1` figure à 4 sous-graphiques)
- **Données transformées (`analytics/data/processed/`) :**
  - `analytics/data/processed/session_features_oct2019.parquet` (`33 098 149` octets = `33,10 Mo`)
- **Rapports (`analytics/reports/`) :**
  - `analytics/reports/dataset_profile.md` (`7 587` octets)
  - `analytics/reports/event_analysis.md` (`8 705` octets)
  - `analytics/reports/data_quality_report.md` (`7 479` octets)
  - `analytics/reports/ml_problem_definition.md` (`14 586` octets)
  - `analytics/reports/sprint1_final_report.md` (le présent rapport)
- **Tests (`analytics/tests/`) :**
  - `test_ticket1_setup.py`, `test_chunk_reader.py`, `test_dataset_profiler.py`, `test_event_analyzer.py`, `test_data_quality.py`, `test_ml_problem_definition.py`, `test_feature_engineering.py`

> **Intégrité du socle existant :** `data/raw/2019-Oct.csv` (`5 668 612 855` octets), `docker-compose.yml`, `infrastructure/postgres/init/001_catalog.sql` et `requirements.txt` racine n'ont subi aucune modification.

---

## 4. Synthèse des résultats chiffrés réels et cohérence inter-rapports

### 4.1 Dataset brut (`data/raw/2019-Oct.csv`)
- **Volumétrie :** `42 448 764` lignes × `9` colonnes (`5 668 612 855` octets / `5,669 Go`), du `2019-10-01T00:00:00+00:00` au `2019-10-31T23:59:59+00:00` (`0` date invalide, `0` inversion chronologique).
- **Types d'événements réels :** `view` = `40 779 399` (`96,0673 %`), `cart` = `926 516` (`2,1827 %`), `purchase` = `742 849` (`1,7500 %`), **`remove_from_cart` = `0`** (absent).
- **Entités distinctes :** `9 244 421` `user_session` distinctes (`2` lignes sans `user_session`), `3 022 290` `user_id` distincts, `166 794` `product_id`, `126` `category_code`, `3 444` `brand`.
- **Qualité des données (audit complet) :**
  - Manquants : `category_code` (`13 515 609` / `31,84 %`), `brand` (`6 117 080` / `14,41 %`), `user_session` (`2`).
  - Doublons exacts globaux (2 passes sans collision) : `30 220` (`30 219` intra-blocs + `1` inter-bloc).
  - Anomalies structurelles : `68 673` événements à `price == 0.0` (`0` sur `purchase`), `348` `user_session` partagées entre plusieurs `user_id`, `137` `product_id` avec plusieurs `brand` différentes (`0` conflit sur `category_id`).
- **Taux préliminaires par session (Ticket 3) :**
  - `573 097` sessions avec `cart` (`6,1994 %` des sessions) ; parmi elles, `291 861` (`50,93 %`) ont un `purchase` dans la session et `281 236` (`49,07 %`) n'en ont pas.
  - **`337 699` sessions acheteuses** (`53,64 %` des `629 560` sessions acheteuses) n'ont **aucun événement `cart`** (achats directs sans `cart`).

### 4.2 Cohérence du dataset expérimental (`session_features_oct2019.parquet`)
- **Granularité sessionnelle vérifiée :** `573 097` lignes pour `573 097` `user_session` uniques (`0` doublon de session, `0` valeur manquante sur les `17` colonnes).
- **Respect strict de $t_0 = t_{\text{first\_cart}}$ (anti-leakage) :**
  - Seuls les événements `event_time <= t0` (hors `purchase`) alimentent les features ; `13 740` événements `purchase` antérieurs à $t_0$ ont été ignorés dans le calcul de `target_purchased`.
  - Réconciliation exacte Ticket 3 vs Ticket 7 : `291 861` sessions (`cart` + `purchase` anywhere) − `290 229` sessions (`purchase >= t0`) = `1 632` sessions où le seul achat a précédé le premier `cart`.
  - `session_duration >= 0.0` (`médiane = 62,0s`, `max = 1 577 404,0s`), `cart_count >= 1`, `remove_from_cart_count` absente.
- **Splits temporels vérifiés sans chevauchement :**
  - `train` (`2019-10-01` → `2019-10-20`) : `372 132` sessions (`50,4372 %` achats)
  - `validation` (`2019-10-21` → `2019-10-25`) : `114 220` sessions (`49,3714 %` achats)
  - `test` (`2019-10-26` → `2019-10-30`) : `76 019` sessions (`52,7842 %` achats)
  - `right_censor_margin` (`2019-10-31`) : `10 726` sessions (`56,1067 %` achats — isolé contre la censure droite)

---

## 5. Tests exécutés et résultats réels

- **Suite unitaire et d'intégration (`.\.venv\Scripts\python.exe -m pytest analytics/tests -v`) :**  
  **`29 passed in 4.41s`** (exécutée le 2026-12-08 après le dernier fichier de code/test créé) :
  - `test_ticket1_setup.py` : 7/7 `PASSED`
  - `test_chunk_reader.py` : 4/4 `PASSED`
  - `test_dataset_profiler.py` : 3/3 `PASSED`
  - `test_event_analyzer.py` : 2/2 `PASSED`
  - `test_data_quality.py` : 8/8 `PASSED`
  - `test_ml_problem_definition.py` : 1/1 `PASSED`
  - `test_feature_engineering.py` : 4/4 `PASSED`
- **Cohérence de l'environnement Python (`.\.venv\Scripts\python.exe -m pip check`) :**  
  `No broken requirements found.`
- **Espace disque résiduel vérifié après génération de tous les livrables :**  
  `2,82 Go` libres sur `238,08 Go`.

---

## 6. Problèmes identifiés et limites restantes

1. **Ticket 4 (analyse sessionnelle approfondie) non réalisé séparément :** absence d'étude dédiée des distributions de délais `view -> cart -> purchase` et des sessions sans `cart` dans un notebook `03_session_analysis.ipynb`.
2. **Variance nulle de `cart_count` et `unique_products_added` à $t_0 = t_{\text{first\_cart}}$ :** après déduplication, ces deux variables valent `1` sur `100 %` des `573 097` sessions à la seconde exacte du premier ajout panier ; elles ne deviennent informatives que si le moment de prédiction est différé ($t_0 + \Delta t$).
3. **Dérive temporelle du suivi `cart` :** doublement des événements `cart` entre le `14` et le `27 octobre` (`~34k–49k/jour` vs `~17k–21k/jour` en début et toute fin de mois) pouvant influencer la calibration du modèle entre `train`, `validation` et `test`.
4. **Couverture d'un seul mois (`2019-Oct.csv`) et espace disque limité (`2,82 Go` libres) :** pas d'évaluation sur novembre (`2019-Nov.csv`) à ce stade.
5. **Features contextuelles manquantes :** les features produit/catégorie/marque (calculées strictement sur `train`) et l'historique utilisateur causal (`user_id` sur les jours `< t0`) ne sont pas encore intégrées dans le Parquet expérimental.

---

## 7. Décisions métier à valider avec Salma avant le Sprint 2

1. **Moment de prédiction final ($t_0$) :** conserver le scoring immédiat au 1er `cart` ($t_{\text{first\_cart}}$, temps réel strict) ou adopter un délai court $t_{\text{first\_cart}} + \Delta t$ (ex. `+5 min`) permettant d'exploiter l'activité panier multi-produits (`cart_count`, `unique_products_added`).
2. **Fenêtre d'observation $H$ et définition de l'achat :** retenir l'achat dans la même `user_session` vs dans une fenêtre de `24h` par `user_id` (et confirmer si tout `purchase` post-$t_0$ valide la conversion ou uniquement le même `product_id`).
3. **Périmètre des `337 699` sessions d'achat direct sans `cart` :** confirmer leur exclusion du modèle « abandon de panier » (et décider si un suivi analytique séparé est prévu pour `apparel` / achats directs).
4. **Règles de nettoyage Silver (Ticket 5) :** valider la déduplication des `30 220` doublons exacts, le traitement des `348` sessions multi-`user_id` (`5` dans le périmètre `cart`), la politique sur les `68 673` prix nuls (`87` sessions `cart`), et le seuil de coupure pour les sessions extrêmement longues (`max = 18 jours` sur cookie persistant).
5. **Coût métier FP/FN :** définir le coût relatif d'une relance inutile vs un abandon manqué pour fixer le seuil de probabilité optimal en validation.

---

## 8. Recommandations pour le Sprint 2

1. **Compléter l'analyse des délais sessionnels (ex-Ticket 4) :** mesurer la distribution empirique des délais `first_cart -> purchase` sur `train` (`2019-10-01` → `2019-10-20`) afin de justifier quantitativement la fenêtre $H$ et l'éventuel $\Delta t$.
2. **Enrichir les features causales :** ajouter les caractéristiques produit/catégorie/marque à $t_0$ (`category_id`, `category_code` niveau 1, `brand` imputés) et les historiques `user_id` strictement antérieurs à $t_0$, sans aucune fuite sur validation/test.
3. **Intégrer la qualité dans Great Expectations et Spark/Delta Lake :** traduire les assertions de `data_quality.py` (unicité de `user_session`, `price >= 0`, `event_type` fermé, absence de `user_session` nulles) dans le pipeline Silver.
4. **Démarrer la modélisation baseline sous MLflow :** comparer une régression logistique (baseline simple sur `BASE_MODEL_FEATURES`) et un modèle ensembliste (LightGBM / XGBoost / RandomForest) sur les splits temporels stricts, en excluant `right_censor_margin` (`2019-10-31`) et en retirant les features constantes (`cart_count`, `unique_products_added` si $t_0 = t_{\text{first\_cart}}$).
5. **Surveiller l'espace disque (`2,82 Go` libres) :** libérer de l'espace avant de déployer Spark / Delta Lake / MLflow / Superset ou d'ajouter `2019-Nov.csv`.
