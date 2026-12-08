# Profil du Dataset REES46 — Octobre 2019 (`2019-Oct.csv`)

**Projet :** Panier Abandonné (Module Processus décisionnel Big Data)  
**Source analysée :** `data/raw/2019-Oct.csv` (lecture par chunks de `500 000` lignes, sans chargement complet en mémoire et sans modification des données brutes)  
**Notebook associé :** [`analytics/notebooks/01_dataset_exploration.ipynb`](../notebooks/01_dataset_exploration.ipynb)

---

## 1. Description du dataset

- **Nom du jeu de données :** REES46 – *eCommerce Behavior Data from Multi-Category Store*
- **Fichier disponible :** `data/raw/2019-Oct.csv`
- **Format :** CSV UTF-8, séparateur `,`, fins de ligne `LF`
- **Taille exacte sur disque :** `5 668 612 855` octets (`5,669 Go` / `5,279 Gio`)
- **Volumétrie exacte (Analyse COMPLÈTE — 85 chunks) :** `42 448 764` lignes × `9` colonnes
- **Période couverte (Analyse COMPLÈTE) :** du `2019-10-01T00:00:00+00:00` au `2019-10-31T23:59:59+00:00` (31 jours complets d'octobre 2019)

---

## 2. Structure des données

| # | Colonne | Type configuré (lecture chunks) | Description métier observée | Pertinence pour la prédiction d'abandon de panier |
|---:|---|---|---|---|
| 1 | `event_time` | `object` (parsé UTC à la volée) | Horodatage de l'événement (`YYYY-MM-DD HH:MM:SS UTC`) | **Élevée** — ordre chronologique, durée de session, écarts temporels, heure/jour |
| 2 | `event_type` | `object` (`string`) | Type d'action (`view`, `cart`, `purchase`) | **Critique** — définit les étapes du tunnel et le label d'abandon (`cart` sans `purchase`) |
| 3 | `product_id` | `Int64` (entier nullable) | Identifiant unique du produit | **Élevée** — popularité produit, historique, future jointure catalogue PostgreSQL |
| 4 | `category_id` | `Int64` (entier nullable) | Identifiant numérique de catégorie | **Élevée** — disponible sur 100 % des lignes même lorsque `category_code` manque |
| 5 | `category_code` | `object` (`string`) | Taxonomie hiérarchique (`a.b.c`) | **Moyenne à élevée** — segment produit lisible (nécessite gestion des `31,84 %` manquants) |
| 6 | `brand` | `object` (`string`) | Marque du produit | **Moyenne** — effet marque sur la conversion (nécessite gestion des `14,41 %` manquants) |
| 7 | `price` | `float64` | Prix unitaire du produit | **Élevée** — valeur du panier, sensibilité prix (isoler les prix nuls `0.00`) |
| 8 | `user_id` | `Int64` (entier nullable) | Identifiant de l'utilisateur | **Élevée** — comportement multi-sessions (attention aux fuites temporelles en ML) |
| 9 | `user_session` | `object` (`string` UUID) | Identifiant de session de navigation | **Critique** — clé d'agrégation des séquences d'événements et des paniers |

---

## 3. Qualité générale

### 3.1 Valeurs manquantes et chaînes vides (Analyse COMPLÈTE — 100 % des lignes)

| Colonne | Valeurs manquantes | Pourcentage | Chaînes vides |
|---|---:|---:|---:|
| `category_code` | `13 515 609` | `31,8398 %` | `0` |
| `brand` | `6 117 080` | `14,4105 %` | `0` |
| `user_session` | `2` | `0,0000 %` (~`0,000005 %`) | `0` |
| `event_time` | `0` | `0,0 %` | `0` |
| `event_type` | `0` | `0,0 %` | `0` |
| `product_id` | `0` | `0,0 %` | — |
| `category_id` | `0` | `0,0 %` | — |
| `price` | `0` | `0,0 %` | — |
| `user_id` | `0` | `0,0 %` | — |

### 3.2 Formats et valeurs anormales (Analyse COMPLÈTE — 100 % des lignes)

- **Format `event_time` :** `0` format invalide et `0` échec de parsing sur `42 448 764` lignes (tous conformes à `YYYY-MM-DD HH:MM:SS UTC`).
- **Format `user_session` :** `0` valeur non conforme au format UUID parmi les `42 448 762` valeurs non nulles (`2` lignes avec `user_session` manquant à écarter ou traiter lors de la sessionnalisation).
- **Identifiants numériques (`product_id`, `category_id`, `user_id`) :** `0` valeur `<= 0`.
- **Prix (`price`) :**
  - `min` = `0.0` | `max` = `2 574,07` | `moyenne` = `290,3237` | `écart-type` = `358,2692`
  - `price < 0` : **`0`**
  - `price == 0` : **`68 673`** (`0,1618 %` des événements) — anomalie métier potentielle (produits gratuits/non tarifés) à examiner avant modélisation.
  - `price > 0` : `42 380 091` (`99,8382 %`).

### 3.3 Doublons et quantiles (Analyse PARTIELLE — contrôles bornés en mémoire)

> **Précision méthodologique :** Les indicateurs suivants ne couvrent pas la déduplication croisée sur l'intégralité du fichier de `5,67 Go`.

- **Doublons intra-bloc (PARTIEL — somme sur 85 blocs contigus de `500 000` lignes) :** `30 219` doublons exacts détectés à l'intérieur des blocs (ne détecte pas d'éventuels doublons distants séparés par plus d'un bloc).
- **Échantillon initial des `500 000` premières lignes (PARTIEL) :**
  - Doublons exacts sur la ligne complète : `288` (`0,0576 %` de l'échantillon)
  - Doublons sur la clé `(event_time, event_type, product_id, user_id, user_session)` : `288`
  - Quantiles de `price` sur cet échantillon : `p25 = 63,195` | `médiane = 157,79` | `p75 = 360,11` | `p95 = 1 027,05` | `p99 = 1 747,79`
  - Cardinalités observées sur cet échantillon : `89 124` utilisateurs, `117 455` sessions, `46 897` produits, `540` `category_id`, `123` `category_code`, `2 028` marques.

---

## 4. Premières observations

1. **Répartition des événements (`event_type` — Analyse COMPLÈTE) :**
   - `view` : `40 779 399` (`96,0673 %`)
   - `cart` : `926 516` (`2,1827 %`)
   - `purchase` : `742 849` (`1,7500 %`)
   - Aucune valeur inattendue hors `{view, cart, purchase}`. Le passage au panier et à l'achat représente une minorité des événements bruts (déséquilibre fort).
2. **Activité temporelle (Analyse COMPLÈTE) :**
   - Les `31` jours d'octobre 2019 sont tous présents sans trou calendaire, avec un volume journalier compris entre `1 127 303` (`2019-10-03`) et `1 639 071` (`2019-10-13`) événements/jour.
3. **Catégories et marques dominantes (Analyse COMPLÈTE sur valeurs non nulles) :**
   - `126` `category_code` distincts et `3 444` marques distinctes.
   - `electronics.smartphone` concentre `11 507 231` événements à lui seul (suivi de `electronics.clocks` `1 311 033`, `computers.notebook` `1 137 623`).
   - Top 3 des marques : `samsung` (`5 282 775`), `apple` (`4 122 554`), `xiaomi` (`3 083 763`).
4. **Asymétrie des prix :**
   - La moyenne globale (`290,32`) est nettement supérieure à la médiane observée sur les 500 000 premières lignes (`157,79`), traduisant une distribution étirée vers les produits coûteux (électronique/électroménager, jusqu'à `2 574,07`).

---

## 5. Limites de l'analyse

1. **Couverture temporelle d'un seul mois :** seul `2019-Oct.csv` est présent dans `data/raw/` (`2019-Nov.csv` n'est pas disponible sur la machine).
2. **Analyse événementielle et non sessionnelle :** ce ticket décrit les événements bruts ligne par ligne. Le calcul du taux réel d'abandon de panier (sessions avec `cart` sans `purchase`) et la gestion des sessions chevauchant deux jours nécessitent l'agrégation par `user_session` prévue dans les tickets suivants.
3. **Portée partielle des doublons globaux et des quantiles :** la détection exacte des doublons globaux sur `42,45` millions de lignes et le calcul des quantiles exacts globaux dépassent le coût raisonnable d'un profilage en mémoire locale ; ils devront être exécutés via un traitement partitionné/distribué (Spark / Parquet) lors de la phase de transformation.
4. **Absence d'unités monétaires explicites dans le CSV brut :** la colonne `price` ne contient pas de code devise dans le dataset REES46 brut.
