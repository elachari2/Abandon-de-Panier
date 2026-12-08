# Rapport d'Analyse de la Qualité des Données — REES46 (`2019-Oct.csv`)

**Projet :** Panier Abandonné (Module Processus décisionnel Big Data)  
**Source auditée :** `data/raw/2019-Oct.csv` — Audit **COMPLET** sur `42 448 764` lignes (`85` chunks de `500 000` lignes, lecture seule sans aucune suppression ni modification des données brutes)  
**Code & Tests associés :** [`analytics/src/data_quality.py`](../src/data_quality.py) | [`analytics/tests/test_data_quality.py`](../tests/test_data_quality.py)

---

## 1. Bilan chiffré des 10 contrôles qualité (Analyse COMPLÈTE — 100 % des lignes)

| # | Contrôle effectué | Résultat chiffré réel (`N = 42 448 764` lignes) | Observation |
|---:|---|---|---|
| 1 | **Valeurs manquantes et chaînes vides** | `category_code` : `13 515 609` (`31,8398 %`)<br>`brand` : `6 117 080` (`14,4105 %`)<br>`user_session` : `2` (`0,000005 %`)<br>6 autres colonnes : `0` (`0,0 %`)<br>Chaînes vides : `0` partout | Aucune chaîne blanche cachée ; les `NaN` sont concentrés sur `category_code` et `brand`. |
| 2 | **Doublons exacts** *(2 passes sans collision)* | Intra-bloc (`500k` lignes/bloc) : `30 219`<br>**Global ligne complète : `30 220` (`0,0712 %`)**<br>**Global clé événement : `30 220` (`0,0712 %`)** | `1` doublon traverse une frontière de bloc ; tous les doublons sur `(event_time, event_type, product_id, user_id, user_session)` sont des doublons exacts complets. |
| 3 | **Identifiants utilisateur (`user_id`)** | Manquants : `0`<br>Non positifs (`<= 0`) : `0` | Qualité technique irréprochable sur `user_id`. |
| 4 | **Identifiants de session (`user_session`)** | Manquants : `2`<br>Chaînes vides : `0`<br>Non-UUID (parmi les non-nuls) : `0` | Seules `2` lignes sur `42,45M` n'ont pas de `user_session`. |
| 5 | **Identifiants produit & catégorie** | `product_id` manquant / `<= 0` : `0` / `0`<br>`category_id` manquant / `<= 0` : `0` / `0` | Aucun identifiant numérique invalide. |
| 6 | **Format et plage des dates (`event_time`)** | Manquantes : `0`<br>Format invalide (`!= YYYY-MM-DD HH:MM:SS UTC`) : `0`<br>Hors plage octobre 2019 : `0` | Plage exacte : `2019-10-01T00:00:00+00:00` → `2019-10-31T23:59:59+00:00`. |
| 7 | **Validité des prix (`price`)** | Manquants : `0` \| Non finis (`NaN`/`inf`) : `0`<br>Négatifs (`< 0`) : `0`<br>**Nuls (`== 0.0`) : `68 673` (`0,1618 %`)**<br>Positifs (`> 0`) : `42 380 091` (`99,8382 %`) | Aucun prix négatif ou corrompu, mais `68 673` événements affichent `price = 0.0`. |
| 8 | **Types d'événements (`event_type`)** | Manquants : `0`<br>Inconnus (hors `view`, `cart`, `purchase`) : `0`<br>`view` : `40 779 399` \| `cart` : `926 516` \| `purchase` : `742 849` | Domaine fermé à 3 valeurs (`remove_from_cart` absent). |
| 9 | **Incohérences structurelles et métier** | `purchase` avec `price == 0` : `0`<br>`category_code` sans `category_id` : `0`<br>`category_id` sans `category_code` : `13 515 609`<br>**`user_session` multi-`user_id` : `348`**<br>`product_id` multi-`category_id` : `0`<br>**`product_id` multi-`brand` : `137`** | Référentiel `product_id -> category_id` 100 % stable ; `348` sessions partagées entre plusieurs `user_id` et `137` produits avec plusieurs marques. |
| 10 | **Chronologie (`event_time`)** | Inversions d'ordre chronologique : **`0`** | Le fichier CSV brut est strictement monotone croissant sur l'ensemble des `42 448 764` lignes. |

---

## 2. Classification des constats qualité

### 2.1 Anomalies réellement invalides (erreurs techniques à traiter en pipeline)
1. **`2` lignes avec `user_session` manquant (`NaN`)** (`0,000005 %`) : inutilisables pour toute agrégation sessionnelle et modélisation d'abandon de panier ; doivent être écartées ou isolées en quarantaine lors du passage Bronze → Silver.
2. **`30 220` doublons exacts globaux** (`0,0712 %` des lignes) : enregistrements strictement identiques sur les 9 colonnes (probablement issus de double-émissions côté tracking client/serveur).

### 2.2 Valeurs manquantes acceptables (non bloquantes, imputables)
1. **`category_code` manquant sur `13 515 609` lignes (`31,84 %`)** : acceptable structurellement car `category_id` est renseigné sur `100 %` des lignes (`0` manquant, `category_code_without_category_id = 0`). Les traitements analytiques et ML peuvent conserver `category_id` et imputer `category_code` par `UNKNOWN` / `<MISSING>`.
2. **`brand` manquant sur `6 117 080` lignes (`14,41 %`)** : acceptable pour les produits génériques ou non rattachés à une marque dans le catalogue source ; imputable par `UNKNOWN` / `<MISSING>`.

### 2.3 Anomalies détectées (à documenter et surveiller sans invalidation brute)
1. **`68 673` événements à `price == 0.0` (`0,1618 %`)** : il ne s'agit pas d'achats gratuits (`purchase_with_zero_price = 0`), uniquement d'événements `view` ou `cart` sur des fiches produits non tarifées ou gratuites.
2. **`348` `user_session` associées à plus d'un `user_id`** (~`0,0038 %` des `9,24M` sessions) : cas marginal pouvant refléter un changement de compte ou une réutilisation de cookie sur le même navigateur.
3. **`137` `product_id` associés à plus d'une `brand` distincte** : correspond probablement à des corrections ou normalisations de libellé marque dans le catalogue au cours d'octobre 2019 (alors que `product_id -> category_id` reste `100 %` stable avec `0` conflit).

### 2.4 Problèmes nécessitant une décision métier explicite (avant Silver / ML)
1. **Politique de déduplication (`30 220` doublons exacts) :**
   - *Question :* Faut-il supprimer les `30 220` doublons exacts en couche Silver (hypothèse : rejeu technique dans la même seconde), ou les conserver pour les événements `cart`/`purchase` si plusieurs clics dans la même seconde sont considérés valides ?
   - *Recommandation :* Dédupliquer sur la ligne complète en couche Silver tout en conservant le brut intact en Bronze et en journalisant le volume dédupliqué via Great Expectations.
2. **Traitement des prix nuls (`68 673` lignes à `price == 0.0`) :**
   - *Question :* Faut-il exclure les produits à `price == 0.0` du calcul du montant de panier, ou les conserver avec un flag dédié `has_zero_price_item` ?
   - *Recommandation :* Ne pas supprimer les événements bruts ; ajouter un indicateur explicite et vérifier leur part dans les paniers abandonnés.
3. **Clé de sessionnalisation pour les `348` sessions multi-utilisateurs :**
   - *Question :* Regrouper par `user_session` seul ou par `(user_id, user_session)` ?
   - *Recommandation :* Documenter la règle retenue (ex. `(user_id, user_session)` ou rattachement au dernier `user_id` de la session) afin d'assurer la cohérence entre Spark Streaming, Silver et ML.
4. **Catalogue produit (`137` produits multi-marques) :**
   - *Question :* Quelle marque retenir dans la table `products` PostgreSQL / Silver ?
   - *Recommandation :* Retenir la dernière marque non nulle observée chronologiquement (mise à jour idempotente type SCD Type 1).
5. **Achats sans événement `cart` préalable (constat du Ticket 3) et absence de `remove_from_cart` :**
   - *Question :* Quel périmètre définit un « panier » éligible à la prédiction d'abandon (sessions avec au moins un événement `cart` uniquement, ou prise en compte des `337 699` sessions acheteuses sans `cart`) ?
   - *Recommandation :* Cadrer la définition officielle du label d'abandon de panier avant l'étape de sessionnalisation / feature engineering.
