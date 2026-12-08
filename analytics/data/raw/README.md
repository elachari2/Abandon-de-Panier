# Données brutes Analytics (`analytics/data/raw/`)

Ce dossier fait partie de l'arborescence Analytics demandée, mais **le dataset brut REES46 n'y est pas dupliqué**.

- Source canonique unique des données brutes : `../../data/raw/` (à la racine du dépôt).
- Fichier présent vérifié : `../../data/raw/2019-Oct.csv` (`5 668 612 855` octets, ~5,67 Go).
- Raison technique : préserver l'intégrité des données brutes déjà placées pour l'ingestion et éviter toute duplication inutile sur disque (l'espace disque libre mesuré au 2026-12-08 est de ~1,54 Go).

Utilisez `analytics/src/dataset_config.py` (ou la variable d'environnement `REES46_RAW_DIR`) pour résoudre le chemin des données brutes sans les copier.
