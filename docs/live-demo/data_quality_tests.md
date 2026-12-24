# Phase 5 — Tests Data Quality (Python / Pandas vs Great Expectations)

## 1. État réel

- **Great Expectations :** **non installé** dans `.venv` et absent de `requirements.txt` (prévu pour un sprint ultérieur).
- **Contrôle qualité réel implémenté :** module réutilisable [`analytics/src/data_quality.py`](../../analytics/src/data_quality.py) + 8 tests unitaires dans [`analytics/tests/test_data_quality.py`](../../analytics/tests/test_data_quality.py).

---

## 2. Contrôles couverts et validés en direct

Le script [`scripts/live_demo/04_test_data_quality_and_features_live.py`](../../scripts/live_demo/04_test_data_quality_and_features_live.py) démontre en direct la détection sur un mini-lot isolé contenant des anomalies injectées volontairement :

| Contrôle | Anomalie injectée dans le test isolé | Résultat réel observé |
|---|---|---|
| Doublons exacts | 2 lignes identiques | `full_row_duplicates: 1` |
| `user_session` | 1 valeur `None` + 1 chaîne `"not-a-uuid"` | `missing_count: 1`, `non_uuid_count: 1` |
| `product_id` | 1 valeur `-5` | `non_positive_product_id: 1` |
| `event_time` | `"bad-timestamp"` + régression `09:50 < 10:00` | `invalid_format_count: 1`, `chronology_inversions: 1` |
| `price` | 1 valeur `-19.9` et 1 valeur `0.0` | `negative_count: 1`, `zero_count: 1` |
| `event_type` | 1 valeur `"unknown_evt"` | `unknown_counts: {'unknown_evt': 1}` |
| Incohérence métier | 1 `purchase` à `price = 0.0` | `purchase_with_zero_price: 1` |

## 3. Rappel du bilan chiffré sur le dataset réel (`42 448 764` lignes)
- `30 220` doublons exacts globaux (`0,0712 %`), `2` `user_session` nulles, `0` `user_id` manquant, `0` prix négatif, `68 673` prix nuls (`0` sur `purchase`), `0` inversion chronologique, `348` sessions multi-utilisateurs, `137` produits multi-marques.

## 4. Commande PowerShell
```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\live_demo\04_test_analytics_live.ps1
```
