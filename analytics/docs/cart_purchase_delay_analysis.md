# Analyse des Délais `cart → purchase` et Calibration de la Fenêtre $H$ (Ticket A1)

**Projet :** Panier Abandonné  
**Source brute :** `data/raw/2019-Oct.csv` (`42 448 764` événements, période jusqu'à `T_max = 2019-10-31 23:59:59 UTC`)  
**Script d'analyse :** [`analytics/src/cart_purchase_delay.py`](../src/cart_purchase_delay.py)  
**Données intermédiaires :** `analytics/data/processed/cart_purchase_delays_oct2019.parquet`  
**Tests automatisés :** [`analytics/tests/test_cart_purchase_delay.py`](../tests/test_cart_purchase_delay.py) (`9/9` passés ; `38/38` sur l'ensemble du module `analytics/tests/`)

---

## 1. Méthodologie et Formules

L'analyse est exécutée en **deux passes en streaming par chunks** (`chunksize = 500 000`) via `chunk_reader.py`, sans jamais charger les `42,45M` de lignes en mémoire :

1. **Passe 1 (Identification de $t_0$ et $T_{\max}$) :**
   - Pour chaque `user_session` contenant au moins un événement `cart`, le moment de prédiction est défini comme l'horodatage du **premier événement `cart`** :
     $$t_0(s) = \min \{ t \mid (s, \text{cart}, t) \}$$
   - L'horodatage maximal global du dataset est mesuré : $T_{\max} = \max \{ t \}$.
   - Les lignes sans `user_session`/`event_type` (`2`) ou à timestamp invalide (`0`) sont comptabilisées et écartées sans erreur.

2. **Passe 2 (Calcul de $\Delta t$ et contrôle qualité) :**
   - Déduplication exacte intra-bloc (`28 464` doublons écartés sur le périmètre des sessions `cart`).
   - Les événements `purchase` antérieurs à $t_0$ ($t < t_0(s)$, soit `13 740` événements) sont **exclus** du calcul de conversion post-panier.
   - Pour les achats postérieurs ou simultanés ($t \ge t_0(s)$), on retient le **premier `purchase` post-$t_0$** :
     $$t_{\text{purchase}}(s) = \min \{ t \mid (s, \text{purchase}, t) \text{ et } t \ge t_0(s) \}$$
     $$\Delta t(s) = t_{\text{purchase}}(s) - t_0(s) \quad (\text{en secondes})$$

3. **Gestion de la censure à droite (*Right-Censoring*) :**
   - La durée d'observation disponible après $t_0$ est :
     $$\text{obs\_window}(s) = T_{\max} - t_0(s)$$
   - Pour une fenêtre candidate $H$, une session est dite **suffisamment observée** si :
     $$\text{obs\_window}(s) \ge H \iff t_0(s) \le T_{\max} - H$$
   - Une session sans achat observé dont $\text{obs\_window}(s) < H$ est **censurée à droite** pour l'horizon $H$ et ne doit pas être étiquetée comme abandon définitif.

---

## 2. Résultats Statistiques Globaux

| Indicateur | Valeur mesurée |
|---|---:|
| **Sessions contenant au moins un `cart`** | **573 097** |
| Sessions avec achat post-$t_0$ (`t >= t0`) | **290 229** (`50,6422 %`) |
| Sessions sans achat post-$t_0$ | **282 868** (`49,3578 %`) |
| *dont sessions avec achat uniquement avant $t_0$ (exclues)* | *1 632* |
| Sessions avec achat simultané à $t_0$ ($\Delta t = 0\text{ s}$) | `0` |
| Sessions `cart` multi-utilisateurs (`user_id` distincts > 1) | `5` |
| Sessions avec `purchase` par un `user_id` différent du 1er `cart` | `0` |

> **Cohérence exacte :** `290 229` + `1 632` = `291 861` sessions (`cart` + `purchase` anywhere du Ticket 3), et `290 229` correspond exactement aux `target_purchased == 1` de `session_features_oct2019.parquet` (Ticket 7).

### Statistiques descriptives de $\Delta t$ (sur les `290 229` sessions converties)

| Métrique | Secondes | Minutes |
|---|---:|---:|
| Minimum | `4,0 s` | `0,07 min` |
| Moyenne | `185,29 s` | `3,09 min` |
| Écart-type | `3 546,81 s` | `59,11 min` |
| **P25** | `44,0 s` | `0,73 min` |
| **P50 (Médiane)** | **`92,0 s`** | **`1,53 min`** |
| **P75** | **`179,0 s`** | **`2,98 min`** |
| **P90** | **`335,0 s`** | **`5,58 min`** |
| **P95** | **`517,0 s`** | **`8,62 min`** |
| **P99** | **`1 458,0 s`** | **`24,30 min`** |
| Maximum | `1 717 128,0 s` | `28 618,80 min` (~19,87 jours) |

---

## 3. Distribution des Délais par Tranches Temporelles

| Tranche de $\Delta t$ | Sessions converties | Part (%) | Cumul | Cumul (%) |
|---|---:|---:|---:|---:|
| `[0s, 1m)` | `99 415` | `34,25 %` | `99 415` | `34,25 %` |
| `[1m, 5m)` | `156 328` | `53,86 %` | `255 743` | `88,12 %` |
| `[5m, 10m)` | `22 997` | `7,92 %` | `278 740` | `96,04 %` |
| `[10m, 15m)` | `5 414` | `1,87 %` | `284 154` | `97,91 %` |
| `[15m, 30m)` | `3 999` | `1,38 %` | `288 153` | `99,28 %` |
| `[30m, 1h)` | `1 382` | `0,48 %` | `289 535` | `99,76 %` |
| `[1h, 2h)` | `576` | `0,20 %` | `290 111` | `99,96 %` |
| `[2h, 6h)` | `105` | `0,04 %` | `290 216` | `100,00 %` |
| `[6h, 12h)` | `2` | `0,00 %` | `290 218` | `100,00 %` |
| `[12h, 24h)` | `3` | `0,00 %` | `290 221` | `100,00 %` |
| `[24h, 48h)` | `5` | `0,00 %` | `290 226` | `100,00 %` |
| `>= 48h` | `3` | `0,00 %` | `290 229` | `100,00 %` |

![Distribution des délais cart -> purchase](../reports/figures/cart_purchase_delay_distribution.png)
![Zoom 0-60 minutes et percentiles](../reports/figures/cart_purchase_delay_zoom_60m.png)

---

## 4. Comparaison des Fenêtres Candidates $H$

| Fenêtre $H$ | Conversions capturées | % conversions capturées | Sessions suffisamment observées ($\text{obs} \ge H$) | % observées | Sessions censurées non converties | Taux conversion (sur observées) | Taux abandon (sur observées) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `5m` | `255 937` | `88,18 %` | `573 094` | `100,00 %` | `1` | `44,66 %` | `55,34 %` |
| `10m` | `278 777` | `96,05 %` | `573 090` | `100,00 %` | `4` | `48,64 %` | `51,36 %` |
| `15m` | `284 167` | `97,91 %` | `573 086` | `100,00 %` | `7` | `49,58 %` | `50,42 %` |
| `30m` | `288 157` | `99,29 %` | `573 072` | `100,00 %` | `14` | `50,28 %` | `49,72 %` |
| `45m` | `289 087` | `99,61 %` | `573 059` | `99,99 %` | `19` | `50,44 %` | `49,56 %` |
| `1h` | `289 535` | `99,76 %` | `573 049` | `99,99 %` | `23` | `50,52 %` | `49,48 %` |
| **`2h`** | **`290 111`** | **`99,96 %`** | **`572 986`** | **`99,98 %`** | **`51`** | **`50,62 %`** | **`49,38 %`** |
| `3h` | `290 201` | `99,99 %` | `572 900` | `99,97 %` | `86`** | `50,64 %` | `49,36 %` |
| `6h` | `290 216` | `100,00 %` | `572 097` | `99,83 %` | `488` | `50,64 %` | `49,36 %` |
| `12h` | `290 218` | `100,00 %` | `568 694` | `99,23 %` | `2 084` | `50,62 %` | `49,38 %` |
| `24h` | `290 221` | `100,00 %` | `562 371` | `98,13 %` | `4 708` | `50,54 %` | `49,46 %` |
| `48h` | `290 226` | `100,00 %` | `551 653` | `96,26 %` | `9 305` | `50,41 %` | `49,59 %` |
| `72h` | `290 226` | `100,00 %` | `540 892` | `94,38 %` | `14 032` | `50,30 %` | `49,70 %` |

![Arbitrage de la fenêtre H](../reports/figures/cart_purchase_horizon_tradeoff.png)

---

## 5. Proposition Argumentée et Justification de $H$

### Fenêtre recommandée : **$H = 2\text{ heures}$ (`7 200 s`)** *(variante conservatrice : $3\text{h}$)*

**Pourquoi $H = 2\text{h}$ est statistiquement optimal :**
1. **Couverture quasi-intégrale des conversions (`99,96 %`) :**
   - `P99` se situe à `24,30 min`, mais `1 954` achats supplémentaires surviennent entre `30m` et `2h`.
   - À `2h`, **`290 111` conversions sur `290 229`** sont capturées (seules `118` sessions très lentes sur toute la base achètent après `2h`, soit `0,04 %`).
   - Passer de `2h` à `24h` n'apporte que **`+110` conversions (`+0,038 %`)**, un gain négligeable.
2. **Perte quasi nulle par censure à droite (`0,019 %`) :**
   - Avec $H = 2\text{h}$, **`572 986` sessions (`99,981 %`)** disposent d'au moins `2h` d'observation avant $T_{\max}$ (seules `111` sessions en toute fin du 31 octobre sont insuffisamment observées, dont `51` non converties).
   - À l'inverse, une fenêtre de `24h` sacrifierait **`10 726` sessions (`1,87 %`)** de la journée du 31 octobre (`4 708` censurées non converties) pour un gain de seulement `110` achats.
3. **Compromis délai de décision marketing / architecture Kappa :**
   - En production streaming (Kafka + Spark Structured Streaming), un horizon de `2h` permet de clôturer la fenêtre d'évaluation 12× plus vite qu'à `24h` et de déclencher les relances marketing le jour même, sans relancer à tort les acheteurs qui finalisent entre `30m` et `2h`.

---

## 6. Limites de l'Analyse

1. **Périmètre intra-session uniquement :** l'analyse mesure `cart -> purchase` au sein de la même `user_session`. Un utilisateur qui revient acheter dans une session ultérieure (déjà estimé à ~`9,2` points d'écart entre niveau session et niveau `user_id` au Ticket 3) n'est pas compté ici.
2. **Sessions à cookie persistant très long (`max = 19,87 jours`) :** quelques sessions REES46 restent ouvertes plusieurs jours ; la moyenne (`185,3 s`) est tirée vers le haut par ces rares valeurs extrêmes (`P99 = 24,3 min` contre `max = 19,87 jours`).
3. **Absence d'événement `remove_from_cart` :** impossible de distinguer un abandon passif d'un retrait explicite du panier.
4. **Dérive temporelle d'octobre 2019 :** la validation de $H = 2\text{h}$ est établie sur octobre 2019 et devra être vérifiée sur novembre (`2019-Nov.csv`) dès disponibilité d'espace disque.

---

## 7. Corrections Proposées au Cadrage ML et au Feature Engineering (en attente de validation)

Avant de modifier `ml_problem_definition.md` et `feature_engineering.py` :

1. **Figer $H = 2\text{h}$ (`7 200 s`) dans la définition de `target_purchased` :**
   - Actuellement, `feature_engineering.py` étiquette `target_purchased = 1` pour tout `purchase >= t0` sans borne supérieure $H$ (ce qui inclut `118` achats > `2h`).
   - *Proposition :* définir `target_purchased = 1` si `t0 <= purchase_time <= t0 + 2h`, et exclure les `111` sessions du `2019-10-31 22:00–23:59 UTC` (`obs_window < 2h`) du jeu d'entraînement/évaluation afin d'éliminer toute censure à droite.
2. **Récupérer la quasi-totalité du `2019-10-31` dans le split temporel :**
   - Dans `ml_problem_definition.md`, toute la journée du `2019-10-31` (`10 726` sessions) était mise en réserve `right_censor_margin` par précaution pour $H = 24\text{h}$. Avec $H = 2\text{h}$, seules les **2 dernières heures** (`2019-10-31 22:00:00` → `23:59:59 UTC`, `111` sessions) sont censurées.
3. **Confirmation de la règle sur `purchase == t0` :**
   - `0` session observée à $\Delta t = 0$, donc `>= t0` et `> t0` sont empiriquement équivalents sur `2019-Oct.csv` ; conserver `purchase_time > t0` (strictement postérieur) est plus propre conceptuellement.
