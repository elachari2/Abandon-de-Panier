# Définition du Problème Machine Learning — Prédiction de l'Abandon de Panier

**Projet :** Panier Abandonné (Module Processus décisionnel Big Data)  
**Dataset de référence :** REES46 – `data/raw/2019-Oct.csv` (`42 448 764` événements, `9 244 421` sessions distinctes, `3 022 290` utilisateurs distincts, période du `2019-10-01` au `2019-10-31` UTC)  
**Sources empiriques utilisées :** [`dataset_profile.md`](dataset_profile.md), [`event_analysis.md`](event_analysis.md), [`data_quality_report.md`](data_quality_report.md)  
**Périmètre du document :** cadrage formel du problème ML avant feature engineering et entraînement (aucun modèle entraîné dans ce ticket).

---

## 1. Unité de prédiction

L'unité de prédiction retenue est **une session utilisateur (`user_session`) éligible**, c'est-à-dire une session ayant enregistré **au moins un événement `cart`**.

- **Justification :**
  - Sur les `9 244 421` sessions distinctes d'octobre 2019 (`2` lignes sans `user_session` exclues), **`8 333 625` (`90,15 %`)** ne contiennent que des événements `view`. Prédire l'abandon de panier sur des sessions sans panier confondrait la prédiction de navigation générale avec l'abandon de panier.
  - Le périmètre ciblé représente **`573 097` sessions avec `cart`** (`6,1994 %` des sessions totales).
- **Point d'attention structurel (`user_id` vs `user_session`) :**
  - L'audit qualité (Ticket 5) a identifié **`348` `user_session`** associées à plus d'un `user_id` (`~0,0038 %` des sessions). La clé exacte de regroupement (`user_session` seule vs couple `(user_id, user_session)`) devra être figée avant la couche Silver.

---

## 2. Définition des deux classes envisagées (avec $H = 2\text{ heures}$)

La tâche est formulée comme une **classification binaire supervisée** évaluée sur chaque session contenant au moins un événement `cart`, avec le moment de prédiction $t_0 = t_{\text{first\_cart}}$ et une **fenêtre d'observation validée $H = 2\text{ heures} = 7\,200\text{ secondes}$** (voir [`cart_purchase_delay_analysis.md`](../docs/cart_purchase_delay_analysis.md)) :

- **Classe `1` (`target_purchased = 1` — Conversion / Session avec achat dans $H$) :**  
  Session ayant au moins un événement `cart` **et** au moins un événement `purchase` strictement postérieur à $t_0$ et inclus dans la fenêtre $H$ :
  $$t_0 < t_{\text{purchase}} \le t_0 + 7\,200\text{ secondes}$$
  *(En cas d'achats multiples, seul le premier `purchase` postérieur à $t_0$ est retenu. Les sessions dont l'achat dans $H$ est déjà observé sont conservées même si $T_{\max} - t_0 < 7\,200\text{ s}$.)*
- **Classe `0` (`target_purchased = 0` — Abandon observé dans $H$) :**  
  Session ayant au moins un événement `cart`, **aucun** événement `purchase` dans $(t_0, t_0 + 7\,200\text{ s}]$, **et** disposant d'une fenêtre d'observation complète dans le dataset ($T_{\max} - t_0 \ge 7\,200\text{ s}$).
- **Sessions censurées à droite (exclues de l'étiquetage) :**  
  Toute session sans achat observé dans $(t_0, T_{\max}]$ dont la durée d'observation disponible est strictement inférieure à $H$ ($T_{\max} - t_0 < 7\,200\text{ s}$) est **censurée à droite** et **exclue** du dataset d'entraînement/évaluation afin d'éviter de faux négatifs.
- **Gestion des achats tardifs ($t_{\text{purchase}} > t_0 + 7\,200\text{ s}$) :**  
  Un achat survenant après la fenêtre de `2 heures` (`118` sessions sur `2019-Oct.csv`, soit `0,04 %` des conversions post-panier) n'est **pas** comptabilisé comme une conversion positive : la session est étiquetée `0` (abandon dans l'horizon opérationnel de `2h`) si la fenêtre complète est observable.

### Justification statistique de $H = 2\text{ heures}$ (`7 200 s`)
L'analyse empirique des `42 448 764` événements d'octobre 2019 (`573 097` sessions `cart`, `290 229` achats post-$t_0$) montre :
- **Délais très concentrés** : médiane `P50 = 92 s` (`1,53 min`), `P90 = 335 s` (`5,58 min`), `P95 = 517 s` (`8,62 min`), `P99 = 1 458 s` (`24,30 min`).
- **Couverture quasi-totale** : $H = 2\text{h}$ capture **`290 111` achats sur `290 229` (`99,96 %`)**, ne manquant que `118` achats tardifs (`0,04 %`).
- **Censure à droite minimale** : sur `573 097` sessions, seules `111` se situent à moins de `2h` de $T_{\max}$ (`2019-10-31 22:00–23:59 UTC`), dont `60` ont déjà converti (conservées) et seulement **`51` sessions négatives censurées (`0,0089 %`)** sont exclues.
- **Compromis métier/streaming** : permet de clôturer la fenêtre de décision 12× plus vite qu'un horizon de `24h` (qui sacrifierait `10 726` sessions pour `+110` achats) et de déclencher des relances marketing le jour même.

> **Convention métier :** Même si le label `1` code la présence d'achat dans $H$ et `0` l'abandon dans $H$, la probabilité d'abandon de panier exploitée par les équipes métier et les tableaux de bord (Superset/Grafana) correspond directement à $P(\text{abandon}) = 1 - P(Y = 1 \mid X)$. Les métriques par classe devront donc être reportées explicitement pour `0` (abandon) et `1` (achat).

---

## 3. Limites de cette définition

1. **Absence d'événement `remove_from_cart` (`0` occurrence dans `2019-Oct.csv`) :**  
   Le dataset ne permet pas de distinguer un utilisateur qui a explicitement vidé son panier d'un utilisateur qui a quitté le site en laissant des articles dans son panier.
2. **Existence massive d'achats directs sans événement `cart` (`337 699` sessions) :**  
   L'analyse des événements (Ticket 3) a montré que **`337 121` sessions** ont `view + purchase` sans `cart` (plus `578` `purchase` seuls), soit **`53,64 %` des `629 560` sessions acheteuses** (phénomène massif sur certains segments comme `apparel` : `26` `cart` contre `8 002` `purchase`, ou la marque `lucente` : `0` `cart` contre `11 578` `purchase`). En restreignant l'unité de prédiction aux sessions avec `cart`, ce canal d'achat direct est volontairement hors périmètre du modèle d'abandon de panier.
3. **Achats inter-sessions différés (`user_id`) :**  
   Un utilisateur peut ajouter un produit au panier lors d'une session $S_1$ (étiquetée `0`) et revenir acheter dans une nouvelle session $S_2$. Empiriquement, sur octobre 2019, `49,07 %` des sessions avec `cart` n'ont pas d'achat dans la même session, contre `39,85 %` seulement à l'échelle des `337 117` utilisateurs ayant mis au panier.
4. **Hétérogénéité du périmètre produit dans le panier :**  
   Dans une même session, un achat peut concerner un produit différent de celui ajouté au panier, ou suivre un `purchase` antérieur au `cart` si la séquence temporelle n'est pas vérifiée produit par produit.
5. **Troncature en fin de fichier (`2019-10-31 23:59:59 UTC`) :**  
   Sans le mois suivant (`2019-Nov.csv`), aucune confirmation d'achat n'est observable au-delà de minuit le 31 octobre.

---

## 4. Moment auquel la prédiction est réalisée ($t_0$)

Pour être exploitable en temps réel (architecture cible Kafka + Spark Structured Streaming) tout en restant sans fuite, le moment de prédiction $t_0$ doit être fixé **avant la fin de la session**.

- **Option principale recommandée : au premier événement `cart` de la session ($t_0 = t_{\text{first\_cart}}$)** :
  - *Fonctionnement :* dès qu'un premier `cart` est détecté pour une session, le système calcule les features causales disponibles jusqu'à cet instant ($t \le t_0$) et prédit si la session convertira (`1`) ou abandonnera (`0`) dans la fenêtre d'observation suivante $(t_0, t_0 + H]$.
  - *Avantages :* une seule prédiction canonique par session (pas de sur-pondération des sessions à multiples ajouts panier), compatible avec un déclenchement temps réel et une séparation stricte passé/futur.
- **Variante possible (à arbitrer selon le cas d'usage métier) :**
  - *Scoring différé à $t_0 = t_{\text{first\_cart}} + \Delta t$* (par ex. `+5` ou `+10` minutes d'observation post-ajout, si aucun `purchase` n'a encore eu lieu) pour capter les actions immédiates post-panier (vues complémentaires, second ajout) avant d'envoyer une relance marketing.

---

## 5. Risques de data leakage (fuites de données)

| Type de fuite | Mécanisme concret sur REES46 | Gravité |
|---|---|---|
| **Fuite intra-session post-$t_0$** | Calculer des agrégats sur la session complète (`durée totale`, `nb total de view`, `nb total de cart`, `prix max de la session`, `heure de fin`) inclut des événements postérieurs à $t_0$ qui trahissent directement l'issue (`purchase` ou sortie). | **Critique** |
| **Fuite temporelle sur `user_id`** | Calculer des statistiques utilisateur sur l'ensemble du mois (`taux d'achat mensuel`, `nb total d'achats du user_id`) injecte dans une session passée la connaissance des achats futurs de cet utilisateur. | **Critique** |
| **Fuite via agrégats globaux produits / marques / catégories** | Calculer des taux de conversion historiques par `product_id`, `brand` ou `category_code` sur l'ensemble du dataset (incluant validation et test) transfère de l'information future vers l'entraînement. | **Élevée** |
| **Fuite par séparation aléatoire (`random split`)** | Mélanger les sessions aléatoirement place des sessions du même utilisateur ou de la même journée (et du même régime de tracking) à la fois dans train et test. | **Élevée** |
| **Fuite de prétraitement** | Ajuster encodeurs, imputeurs ou scalers avant la séparation train/validation/test. | **Moyenne** |

---

## 6. Informations à écarter explicitement après $t_0$

Toute variable calculée avec des événements de timestamp $t > t_0$ est strictement exclue des features :

1. **Tout indicateur dérivé des événements `purchase` futurs** (nombre d'achats, montant acheté, délai jusqu'à l'achat).
2. **Toute statistique de session postérieure à $t_0$ :**
   - Durée totale de la session ou temps restant après $t_0$.
   - Nombre total d'événements `view` ou `cart` sur toute la session (seuls les comptes **jusqu'à $t_0$ inclus**, $t \le t_0$, sont autorisés).
   - Montant total final du panier si des articles sont ajoutés après $t_0$.
   - Dernier produit consulté ou dernière catégorie de la session.
3. **Toute statistique future de `user_id` :** seules des fenêtres strictement causales antérieures à $t_0$ (ex. historique `user_id` sur les $J$ jours précédents strictement `< t_0`) peuvent être utilisées.
4. **Variables inexistantes dans ce dataset :** ne pas concevoir de features reposant sur `remove_from_cart` (`0` ligne dans `2019-Oct.csv`).

---

## 7. Étude du déséquilibre potentiel des classes

Les volumes mesurés sur l'intégralité de `2019-Oct.csv` (Ticket 3) montrent deux situations très différentes selon le périmètre :

1. **Dans le périmètre ciblé (sessions avec au moins un `cart`, `N = 573 097`) :**
   - Classe `1` (`cart` + `purchase` dans la session) : `291 861` sessions (**`50,9270 %`**)
   - Classe `0` (`cart` sans `purchase` dans la session) : `281 236` sessions (**`49,0730 %`**)
   - **Constat :** à l'échelle du mois complet sur le périmètre `cart`, les classes sont **quasi équilibrées** (~51 % / ~49 %), ne nécessitant pas de rééchantillonnage agressif par défaut.
2. **Risques de déséquilibre conditionnel et de dérive temporelle :**
   - **Dérive temporelle observée :** entre le `14` et le `27 octobre`, le volume quotidien d'événements `cart` double (`~34k–49k/jour` vs `~17k–21k/jour` du `01–13 oct.` hors `04–06 oct.` et du `28–31 oct.`), faisant passer le ratio événementiel `purchase/cart` de `~100–125 %` à `~53–70 %`. La proportion exacte de classe `0` vs `1` peut donc varier entre la période d'entraînement et la période de test !
   - **Extension éventuelle hors `cart` :** si le périmètre était élargi à toutes les sessions (`9 244 421`), les sessions acheteuses tomberaient à `6,81 %` (déséquilibre fort).
   - **Conséquence sur l'évaluation :** suivre systématiquement **PR-AUC**, **ROC-AUC**, **F1-score**, **Precision/Recall** par classe, ainsi que la calibration (**Log-Loss**, **Brier score**) et vérifier les taux de classes séparément dans Train, Validation et Test.

---

## 8. Stratégie de séparation Train / Validation / Test

Une **séparation temporelle stricte (out-of-time split)** ordonnée selon l'instant de prédiction $t_0$ est retenue pour éviter toute fuite temporelle et évaluer la robustesse face à la dérive observée en octobre 2019.

### Découpage proposé sur `2019-Oct.csv` (`31` jours complets)

| Jeu | Période cible ($t_0$) | Durée | Rôle |
|---|---|---|---|
| **Train** | `2019-10-01` → `2019-10-20` | 20 jours | Apprentissage des modèles et calcul des statistiques historiques causales (`product_id`, `category_id`, `brand`) |
| **Validation** | `2019-10-21` → `2019-10-25` | 5 jours | Sélection de modèle, réglage d'hyperparamètres et calibrage du seuil de décision |
| **Test** | `2019-10-26` → `2019-10-30` | 5 jours | Évaluation finale indépendante (inclut la transition du 28 oct.) |
| **Marge fin de mois** | `2019-10-31` | 1 jour | Exclu de la génération de labels $t_0$ (ou utilisé uniquement comme horizon d'observation pour les paniers du `2019-10-30`) afin de limiter la censure droite |

### Règles complémentaires anti-fuite pour le split
- **Cohérence de session :** chaque session est affectée à un seul split selon son $t_0$ ; les sessions démarrées dans les dernières heures avant une coupure doivent utiliser une fenêtre d'observation bornée ou un court embargo (ex. `2h`) pour ne pas croiser deux splits.
- **Vérification pré-entraînement :** mesurer la taille exacte et le ratio classe `0` / classe `1` dans chacun des 3 splits avant de lancer l'entraînement.

---

## 9. Risque de mauvais étiquetage si la fenêtre d'observation est insuffisante

Une session sans `purchase` observé dans la fenêtre $(t_0, t_0 + H]$ est étiquetée `0`, mais peut être **mal étiquetée (faux abandon)** si la fenêtre d'observation $H$ est trop courte :

1. **Censure à droite (*Right-Censoring*) :**  
   Si $t_0$ survient à `23:45` et que la fenêtre s'arrête à minuit (ou à la fin du fichier `2019-10-31 23:59:59 UTC`), un achat réalisé `30` minutes plus tard n'est pas capté et génère une fausse classe `0`.
2. **Temps de réflexion utilisateur (intra-session ou multi-sessions) :**  
   Un acheteur peut comparer des produits ou attendre une validation bancaire pendant plus d'une heure. Une fenêtre d'observation de `15` ou `30` minutes après le `cart` convertirait artificiellement des acheteurs lents en abandons (`0`), introduisant un **bruit d'étiquetage asymétrique** (des `1` déguisés en `0`, jamais l'inverse) qui dégrade la calibration des probabilités et fausse l'importance des variables temporelles.
3. **Contre-mesure appliquée (Ticket A2) :**  
   La fenêtre d'observation est définitivement fixée à **$H = 2\text{ heures} = 7\,200\text{ secondes}$** d'après la distribution empirique réelle (`99,96 %` des achats capturés). Toute session sans achat observé dont $T_{\max} - t_0 < 7\,200\text{ s}$ (`51` sessions en fin du `2019-10-31`) est **exclue pour censure à droite**, tandis que les sessions ayant déjà converti dans $H$ (`60` sessions) sont conservées. Les splits temporels (`train` Oct 1–20, `validation` Oct 21–25, `test` Oct 26–30) restent inchangés et sont entièrement à l'abri de la censure de fin de fichier.

---

## 10. Décisions métier à valider avant l'entraînement

Avant de passer au feature engineering avancé et à l'entraînement du modèle, les points suivants doivent être validés :

1. **Périmètre exact du modèle :**  
   Confirmer que le modèle prédit l'abandon uniquement sur les sessions contenant au moins un événement `cart` (`573 097` sessions), en traitant à part les `337 699` sessions avec achat direct sans `cart`.
2. **Définition précise de la cible et de la fenêtre d'observation $H$ :**  
   - L'achat est-il évalué dans la **même `user_session`** (taux préliminaire : `49,07 %` sans achat) ou sur une fenêtre temporelle fixe par `user_id` (ex. achat dans les `24h` suivant $t_0$) ?
   - Faut-il exiger que le `purchase` porte sur le **même `product_id`** que le `cart`, ou tout `purchase` dans la session suffit-il ?
3. **Moment exact de déclenchement $t_0$ :**  
   Prédire immédiatement au **1er `cart`** de la session ($t_0 = t_{\text{first\_cart}}$) ou après un délai court $\Delta t$ (ex. `+5 min`) ?
4. **Règles de nettoyage Silver issues du Ticket 5 :**  
   - Déduplication des `30 220` doublons exacts.
   - Exclusion des `2` événements sans `user_session`.
   - Règle de séparation pour les `348` `user_session` associées à plusieurs `user_id`.
   - Inclusion/flagging des `68 673` événements à `price == 0.0` (qui ne donnent lieu à aucun achat : `0` `purchase` à prix nul).
5. **Coût métier des erreurs et seuil d'action :**  
   Préciser l'action déclenchée (email de relance, notification, bon de réduction) et le coût relatif d'un faux positif (relancer à tort un acheteur déjà convaincu) par rapport à un faux négatif (manquer un panier qui va être abandonné), afin d'optimiser le seuil de décision en validation.
