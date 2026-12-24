# Rapport d'Audit Final du Dataset Causal — Ticket A3

**Date :** 2026-12-22  
**Dataset audité :** `analytics/data/processed/session_features_oct2019.parquet` (`573 046` lignes × `17` colonnes, `0` valeur manquante, `0` doublon)  
**Sauvegarde A2 préservée :** `analytics/data/processed/session_features_oct2019.pre_a2_backup.parquet`  
**Tests automatisés :** [`test_feature_engineering.py`](../tests/test_feature_engineering.py) — **`40/40` passés** sur `pytest analytics/tests -v`

---

## 1. Audit des Colonnes (Retenues vs Exclues de l'Entraînement)

L'audit complet des cardinalités (`nunique`) sur les `573 046` sessions confirme :
- **Aucune variable calculée après $t_0$ :** toutes les features proviennent strictement des événements `t <= t0` (hors `purchase`), vérifié par les tests unitaires anti-leakage.
- **Colonnes constantes identifiées (`nunique == 1`) :** `cart_count` (`= 1` sur 100 % des sessions) et `unique_products_added` (`= 1` sur 100 % des sessions) à $t_0 = t_{\text{first\_cart}}$ après déduplication exacte.
  - Elles sont **conservées dans le Parquet** pour traçabilité, et **exclues des features d'entraînement** (`CONSTANT_FEATURES_AT_T0` retirées de `BASE_MODEL_FEATURES` dans [`feature_engineering.py`](../src/feature_engineering.py)).

| Catégorie | Colonnes | Rôle |
|---|---|---|
| **Features d'entraînement retenues (`9`)** | `view_count`, `unique_products_viewed`, `session_duration`, `average_view_price`, `total_cart_value`, `session_start_hour`, `session_day_of_week`, `has_pre_cart_view`, `has_zero_price_cart` | `BASE_MODEL_FEATURES` (toutes `nunique >= 2`, strictement causales $t \le t_0$) |
| **Features constantes exclues (`2`)** | `cart_count`, `unique_products_added` | `CONSTANT_FEATURES_AT_T0` (`nunique == 1` à $t_0$, sans pouvoir discriminant) |
| **Identifiants & métadonnées (`4`)** | `user_session`, `user_id`, `t0_first_cart_time`, `temporal_split` | Clés de jointure, horodatage de référence et routage des splits |
| **Flag qualité (`1`)** | `is_multi_user_session` | Filtre d'exclusion pour l'entraînement/évaluation |
| **Cible (`1`)** | `target_purchased` | Label binaire ($t_0 < t_{\text{purchase}} \le t_0 + 7\,200\text{ s}$) |

---

## 2. Isolation des Sessions Multi-Utilisateurs (`5` sessions)

Les **`5` sessions** (`0,00087 %` du dataset) partagées entre plusieurs `user_id` (`is_multi_user_session == 1`) sont **conservées dans le Parquet source** mais **isolées ci-dessous et exclues de l'entraînement/évaluation** via `prepare_training_dataset()` (aucune règle d'attribution fiable entre utilisateurs distincts sur un même `user_session`).

| `user_session` | `user_id` (1er `cart`) | `t0_first_cart_time` (UTC) | `temporal_split` | `view_count` | `total_cart_value` | `target_purchased` |
|---|---|---|---:|---:|---:|---:|
| `9a90065f-1929-4bf5-8aea-b3725e975981` | `555673356` | `2019-10-04 05:33:27+00:00` | `train` | `2` | `617,51` | `0` |
| `ad4730df-f59b-4cd4-8612-10ebb9f842c8` | `557328437` | `2019-10-06 10:54:42+00:00` | `train` | `2` | `76,90` | `0` |
| `9a2bd2b2-f764-40fa-8cb5-d75e6890cabd` | `559312545` | `2019-10-11 22:30:26+00:00` | `train` | `4` | `160,88` | `1` |
| `686d5fe4-5165-4bdc-8c3f-1ce60e6f1969` | `541301798` | `2019-10-21 07:05:47+00:00` | `validation` | `1` | `142,57` | `0` |
| `30061658-39ab-488e-b0a6-fdcee427ec46` | `564469057` | `2019-10-26 18:28:05+00:00` | `test` | `2` | `1 544,17` | `0` |

---

## 3. Actualisation du Notebook `04_feature_preparation.ipynb`

Le notebook [`04_feature_preparation.ipynb`](../notebooks/04_feature_preparation.ipynb) a été actualisé et ré-exécuté intégralement (`4/4` cellules exécutées sans erreur) sur le Parquet `H = 7 200 s` :
- Comptages alignés avec [`session_features_a2_summary.json`](session_features_a2_summary.json) : `573 046` sessions (`290 111` positives, `282 935` négatives, `51` censurées exclues, `118` achats tardifs classés `0`).
- Statistiques descriptives recalculées sur les `9` features retenues (`BASE_MODEL_FEATURES`).
- Anciennes sorties obsolètes (`573 097` lignes) remplacées.

---

## 4. Vérification du Split Temporel (Séparation Chronologique Stricte)

| Split | Sessions Parquet | Sessions nettoyées (`prepare_training_dataset`) | $\min(t_0)$ observé (UTC) | $\max(t_0)$ observé (UTC) |
|---|---:|---:|---|---|
| `train` | `372 132` | `372 129` (`-3` multi-user) | `2019-10-01 00:05:14+00:00` | `2019-10-20 23:59:50+00:00` |
| `validation` | `114 220` | `114 219` (`-1` multi-user) | `2019-10-21 00:02:16+00:00` | `2019-10-25 23:59:52+00:00` |
| `test` | `76 019` | `76 018` (`-1` multi-user) | `2019-10-26 00:02:36+00:00` | `2019-10-30 23:58:28+00:00` |
| `right_censor_margin` | `10 675` | `0` (exclu de l'éval.) | `2019-10-31 00:01:19+00:00` | `2019-10-31 23:56:11+00:00` |
| **Total exploitable ML** | **`573 046`** | **`562 366`** | — | — |

- **Zéro chevauchement :** $\max(\text{train}) < \min(\text{validation}) < \max(\text{validation}) < \min(\text{test}) < \max(\text{test}) < \text{2019-10-31 00:00:00 UTC}$.
- **Aucune session du 31 octobre dans `test`** : `right_censor_margin` (`10 675` sessions) isole intégralement la journée du 31 octobre (horizon d'observation final et marge contre la censure droite) et est exclue des métriques d'entraînement/test via `prepare_training_dataset()`.

---

## 5. Anomalies Résiduelles Documentées
1. **Asymétrie forte de `session_duration`, `view_count` et `total_cart_value`** (quelques sessions persistantes sur plusieurs jours, `max(session_duration) ≈ 18 jours`), à gérer par transformation logarithmique ou modèles à base d'arbres.
2. **Dérive temporelle mi-octobre** (`14–27 oct.`) sur le volume `cart` déjà documentée en Sprint 1 : le split temporel strict permet justement de mesurer son impact sur `validation` et `test`.
3. **Absence de features contextuelles produit/catégorie/marque et historique `user_id` causal** : à enrichir au Sprint 2 strictement sur `train` / fenêtres `< t0`.
