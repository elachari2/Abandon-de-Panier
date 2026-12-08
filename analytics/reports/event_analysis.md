# Analyse des Événements E-Commerce REES46 (`2019-Oct.csv`)

**Projet :** Panier Abandonné (Module Processus décisionnel Big Data)  
**Source analysée :** `data/raw/2019-Oct.csv` — Analyse **COMPLÈTE** sur `42 448 764` événements (`85` chunks de `500 000` lignes)  
**Notebook associé :** [`analytics/notebooks/02_event_analysis.ipynb`](../notebooks/02_event_analysis.ipynb)

---

## 1. Vérification réelle et répartition des `event_type`

| `event_type` | Présent dans `2019-Oct.csv` | Nombre d'événements | Pourcentage du total |
|---|---|---:|---:|
| `view` | **Oui** | `40 779 399` | `96,0673 %` |
| `cart` | **Oui** | `926 516` | `2,1827 %` |
| `purchase` | **Oui** | `742 849` | `1,7500 %` |
| `remove_from_cart` | **Non** | `0` | `0,0000 %` |
| **Total** | — | **`42 448 764`** | **`100,0000 %`** |

**Constat clé :** `remove_from_cart` n'existe pas dans ce dataset multi-catégories (`0` occurrence sur 42,45M de lignes). L'identification de l'abandon de panier ne peut donc pas s'appuyer sur un événement explicite de retrait du panier, mais sur l'absence d'événement `purchase` suite à un `cart` au sein de la session.

---

## 2. Évolution temporelle (analyse complète UTC)

- **Dynamique journalière (`2019-10-01` → `2019-10-31`) :**
  - Le volume total quotidien varie de `1 127 303` événements (`2019-10-03`) à `1 639 071` (`2019-10-13`).
  - **Rupture notable sur `cart` :** Entre le `2019-10-01` et le `2019-10-13` (hors `04–06 oct.`), on observe `~16,7k` à `24,8k` `cart`/jour (`cart/view` ≈ `1,4–1,8 %`). Du `2019-10-14` au `2019-10-27`, `cart` double à `34,3k–49,5k`/jour (`cart/view` ≈ `2,6–3,4 %`), avant de retomber à `~16,8k–17,8k`/jour du `2019-10-28` au `2019-10-31`.
- **Profil horaire UTC (`00h` → `23h`) :**
  - Creux nocturne entre `22h` et `01h UTC` (`222k–559k` événements/heure).
  - Double pic : les événements `cart` et `purchase` culminent à `08h–09h UTC` (`~67k cart`, `~55k purchase`), tandis que les `view` atteignent leur maximum à `15h–16h UTC` (`2,89M–2,97M` `view`/heure).
- **Profil hebdomadaire (UTC) :**
  - Le mardi (`6 801 885`) et le mercredi (`6 652 532`) concentrent le plus d'événements ; le vendredi affiche le plus grand nombre d'ajouts panier (`142 238`), tandis que le mercredi enregistre le plus grand volume d'achats (`119 159`).

---

## 3. Produits les plus consultés, ajoutés au panier et achetés

Sur `166 794` produits distincts (`product_id`) observés en octobre 2019, le Top 5 est identique sur les trois étapes (à l'ordre près) et dominé par `electronics.smartphone` et `electronics.audio.headphone` :

| Rang | Top `view` (`product_id`) | `view` | Top `cart` (`product_id`) | `cart` | Top `purchase` (`product_id`) | `purchase` |
|---:|---|---:|---|---:|---|---:|
| 1 | `1004856` (`samsung`) | `419 287` | `1004856` (`samsung`) | `52 123` | `1004856` (`samsung`) | `28 944` |
| 2 | `1004767` (`samsung`) | `378 777` | `1004767` (`samsung`) | `37 649` | `1004767` (`samsung`) | `21 806` |
| 3 | `1005115` (`apple`) | `327 715` | `4804056` (`apple`, headphone) | `22 761` | `1004833` (`samsung`) | `12 697` |
| 4 | `1004249` (`apple`) | `207 422` | `1004833` (`samsung`) | `21 830` | `1005115` (`apple`) | `12 543` |
| 5 | `1004833` (`samsung`) | `203 018` | `1004870` (`samsung`) | `19 451` | `4804056` (`apple`, headphone) | `12 381` |

- **Corrélation entre événements par produit (`N = 166 794` produits) :**
  - Pearson linéaire très élevé : `r(view, cart) = 0,9032`, `r(view, purchase) = 0,9293`, `r(cart, purchase) = 0,9895` (tiré par les produits phares à très fort trafic).
  - Spearman (rangs) plus modéré : `ρ(view, cart) = 0,3547`, `ρ(cart, purchase) = 0,4191`, `ρ(view, purchase) = 0,6444` (beaucoup de produits consultés ne génèrent ni panier ni achat, ou reçoivent des achats directs sans `cart`).

---

## 4. Catégories et marques

- **Secteurs niveau 1 (100 % des lignes, valeurs manquantes explicitées) :**
  - `electronics` : `16 135 623` événements (`15 038 390` `view`, `674 205` `cart`, `423 028` `purchase`, soit `4,48 %` de ratio événementiel `cart/view`).
  - `<MISSING>` (`category_code` absent) : `13 515 609` événements (`13 236 458` `view`, `105 726` `cart`, `173 425` `purchase`).
  - `appliances` : `4 967 294` événements (`92 362` `cart`, `74 996` `purchase`).
  - `computers` : `2 324 217` événements (`27 434` `cart`, `27 855` `purchase`).
  - `apparel` : `1 542 924` événements (`1 534 896` `view`, seulement **`26` `cart`** contre **`8 002` `purchase`**).
- **Marques (`brand`) :**
  - `<MISSING>` : `6 117 080` événements (`18 806` `cart`, `58 305` `purchase`).
  - `samsung` (`5 282 775` événements, `6,31 %` `cart/view`), `apple` (`4 122 554`, `5,55 %` `cart/view`), `xiaomi` (`3 083 763`, `3,58 %` `cart/view`), `huawei` (`1 111 205`), `lucente` (`655 861` événements dont **`0` `cart`** et **`11 578` `purchase`**).

---

## 5. Relations `view` / `cart` / `purchase` et indicateurs préliminaires (dénominateurs définis)

### 5.1 Distinction stricte des unités d'analyse
- **Événements :** `42 448 764` lignes.
- **Sessions distinctes (`user_session` non nul) :** `9 244 421` sessions (`2` événements sans `user_session` exclus du regroupement sessionnel).
- **Utilisateurs distincts (`user_id`) :** `3 022 290` utilisateurs.

### 5.2 Ratios au niveau Événement *(non assimilables à des taux de conversion)*
- `cart / view` = `926 516 / 40 779 399` = **`2,2720 %`**
- `purchase / cart` = `742 849 / 926 516` = **`80,1766 %`** *(biaisé à la hausse par les achats directs sans événement `cart`)*
- `purchase / view` = `742 849 / 40 779 399` = **`1,8216 %`**

### 5.3 Indicateurs préliminaires au niveau Session (`N = 9 244 421` sessions)

Décomposition complète des combinaisons d'événements par `user_session` :
- `view` uniquement : `8 333 625` sessions (`90,1476 %`)
- `view` + `purchase` **sans `cart`** : **`337 121` sessions** (`3,6467 %`)
- `view` + `cart` + `purchase` : `291 500` sessions (`3,1533 %`)
- `view` + `cart` **sans `purchase`** : `280 407` sessions (`3,0333 %`)
- `cart` uniquement : `829` sessions (`0,0090 %`)
- `purchase` uniquement : `578` sessions (`0,0063 %`)
- `cart` + `purchase` sans `view` : `361` sessions (`0,0039 %`)

Indicateurs préliminaires avec dénominateurs explicites :
- **Part des sessions avec ajout panier :** `573 097 / 9 244 421` = **`6,1994 %`**
- **Taux `view -> cart` (dénominateur = `9 242 653` sessions avec `view`) :** `571 907 / 9 242 653` = **`6,1877 %`**
- **Conversion globale en achat (dénominateur = `9 244 421` sessions totales) :** `629 560 / 9 244 421` = **`6,8102 %`**
- **Conversion `cart -> purchase` (dénominateur = `573 097` sessions avec `cart`) :** `291 861 / 573 097` = **`50,9270 %`**
- **Taux préliminaire d'abandon de panier (dénominateur = `573 097` sessions avec `cart`) :** `281 236 / 573 097` = **`49,0730 %`**

### 5.4 Indicateurs préliminaires au niveau Utilisateur (`N = 3 022 290` utilisateurs)
- **Utilisateurs ayant consulté (`view`) :** `3 022 130` (`99,9947 %`)
- **Utilisateurs ayant ajouté au panier (`cart`) :** `337 117` (`11,1544 %`)
- **Utilisateurs ayant acheté (`purchase`) :** `347 118` (`11,4853 %`)
- **Conversion `cart -> purchase` par utilisateur (dénominateur = `337 117` utilisateurs avec `cart`) :** `202 777 / 337 117` = **`60,1503 %`**
- **Utilisateurs avec panier sans aucun achat en octobre (dénominateur = `337 117`) :** `134 340 / 337 117` = **`39,8497 %`**

---

## 6. Limites et points d'attention pour la suite

1. **Achats sans `cart` préalable :** Plus de la moitié des sessions acheteuses (`337 699 / 629 560`, soit `53,64 %`) n'ont pas d'événement `cart` enregistré (fréquent sur `apparel` ou `lucente`, ou achat direct). Le périmètre de modélisation « abandon de panier » devra cibler explicitement les sessions contenant au moins un événement `cart` (ou traiter séparément le canal d'achat direct).
2. **Hétérogénéité temporelle du tracking `cart` :** Les variations brusques du volume `cart` (notamment `14–27 oct.` vs `01–13 oct.` et `28–31 oct.`) doivent être prises en compte lors de la validation temporelle des modèles.
3. **Agrégation sessionnelle par hash 64 bits :** Pour rester sous `250 Mo` de RAM sur `42,45M` de lignes, le regroupement par `user_session` a utilisé un hachage 64 bits (probabilité théorique de collision $\approx 2 \times 10^{-6}$, négligeable au niveau exploratoire) et exclu les `2` événements sans `user_session`.
4. **Effet de bord fin de mois :** Des paniers ajoutés le `2019-10-31` tard le soir peuvent avoir été achetés en novembre (non présent dans `data/raw/`).
