# Dépannage Live Demo (Troubleshooting)

1. **Docker Desktop arrêté / `pipe/docker_engine` inaccessible :**
   - Lancer Docker Desktop (conteneurs Linux) et attendre que `docker version` réponde.
2. **Conteneurs arrêtés après redémarrage PC :**
   - Lancer sans toucher aux volumes : `docker compose --env-file .env.example up -d` (jamais `down -v`!).
3. **Port déjà utilisé (`19092`, `18083`, `15432`) :**
   - Vérifier les autres projets actifs avec `docker ps` (ex. anciens conteneurs d'autres TP). Ne pas modifier `docker-compose.yml` ; arrêter l'autre pile ou adapter `.env`.
4. **`ModuleNotFoundError: No module named 'analytics'` :**
   - Toujours exécuter Python via `.\.venv\Scripts\python.exe` depuis `C:\ABONDON PANIER PRJ`.
5. **Avertissement Matplotlib `.matplotlib` en lecture seule :**
   - Définir `$env:MPLCONFIGDIR = "$env:TEMP\mpl_cache_rees46"` (déjà géré automatiquement dans les notebooks `01`, `02` et `04`).
6. **Espace disque faible (`~2,8 Go` libres) :**
   - Ne télécharger aucun mois supplémentaire (`2019-Nov.csv`) et ne pas lancer d'images Docker lourdes (Spark, Airflow, Superset) avant nettoyage disque.
7. **Topic `demo.ecommerce.events` manquant lors d'une commande CLI manuelle :**
   - `KAFKA_AUTO_CREATE_TOPICS_ENABLE` est à `"false"` : lancer `02_test_kafka_live.ps1` qui le crée proprement avec 1 partition et rétention 24h.
