# Phase 4 — État et Plan de Test Spark & Delta Lake

## 1. Audit réel

- **Apache Spark :** **absent** de `docker-compose.yml`, de `requirements.txt` et de `.venv` (`pyspark` non installé).
- **Delta Lake :** **absent** (`delta-spark` non installé).
- *(Remarque : la présence éventuelle de conteneurs d'autres projets sur la machine hôte, comme `tp_cdc-jupyter-1`, ne fait pas partie du projet `ABONDON PANIER PRJ`.)*

**Verdict :** **ROUGE / GRIS (prévu pour le Sprint 2+)** — aucune démonstration Spark / Delta Lake n'est exécutable dans le périmètre actuel, et `~2,87 Go` d'espace libre sur disque ne permettent pas de déployer des images Spark complètes avant nettoyage disque.

---

## 2. Protocole de test léger prévu pour le Sprint 2 (dès déploiement Spark + Delta)

1. Vérifier la version : `spark-submit --version` et `python -c "import pyspark, delta; print(pyspark.__version__)"`.
2. Initialiser une `SparkSession` locale avec extension Delta (`io.delta.sql.DeltaSparkSessionExtension`).
3. Lire un **échantillon léger** (`data/samples/` <= `10 000` lignes, jamais `2019-Oct.csv` complet en mémoire driver).
4. Appliquer une transformation simple (filtre `user_session IS NOT NULL`, parsing `to_timestamp(event_time)`).
5. Vérifier le décompte (`df.count()`).
6. Écrire une petite table Delta temporaire (`format("delta").save(...)`).
7. Relire la table Delta, vérifier `printSchema()` et le nombre de lignes.
8. Tester un `MERGE` idempotent uniquement si la couche Silver/Gold utilise la mise à jour par clé (`user_session` ou `product_id`).
