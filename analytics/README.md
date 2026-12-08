# Module Analytics & Machine Learning — Préparation (Sprint 1)

Ce dossier regroupe l'espace de travail Analytics & ML du projet **Panier Abandonné** sur le dataset **REES46 – eCommerce Behavior Data from Multi-Category Store**, sans modifier les configurations Docker ni les fichiers d'infrastructure existants.

## 1. Structure du module

```text
analytics/
├── README.md
├── requirements.txt
├── .gitignore
├── notebooks/          # Notebooks d'exploration (EDA) et prototypage
├── reports/            # Rapports d'analyse et figures générées
├── src/                # Code Python réutilisable (accès données, utilitaires)
│   └── dataset_config.py
├── tests/              # Tests unitaires vérifiables
│   └── test_ticket1_setup.py
└── data/
    ├── raw/            # Laisser vide : référence vers ../../data/raw/ sans duplication
    ├── processed/      # Jeux de données nettoyés / agrégés (séparés du brut)
    └── samples/        # Échantillons contrôlés pour tests rapides et EDA
```

## 2. Séparation brut / transformé et non-duplication

- **Données brutes (`data/raw/` à la racine)** : source canonique unique, en lecture seule. Aucun traitement ne doit modifier ou écraser les fichiers bruts.
- **Non-duplication** : `analytics/data/raw/` reste volontairement vide afin de ne pas dupliquer plusieurs gigaoctets sur disque. Le module `analytics/src/dataset_config.py` résout automatiquement `data/raw/` à la racine (ou le chemin défini dans la variable d'environnement `REES46_RAW_DIR` si les données sont déplacées sur un autre disque).
- **Données dérivées** : tous les échantillons et jeux transformés doivent être écrits uniquement dans `analytics/data/samples/` ou `analytics/data/processed/`.

## 3. État actuel du dataset REES46 et acquisition

### Fichiers détectés dans le dépôt
Au contrôle initial (2026-12-08) :
- `data/raw/2019-Oct.csv` : **présent** (`5 668 612 855` octets, soit ~5,67 Go, format CSV séparé par `,`, fins de ligne `LF`).
- Colonnes vérifiées en en-tête :
  `event_time`, `event_type`, `product_id`, `category_id`, `category_code`, `brand`, `price`, `user_id`, `user_session`.
- `data/samples/` et `analytics/data/processed/` : vides (prêts pour les prochains tickets).

### Si le dataset est absent (ou pour ajouter `2019-Nov.csv`)
1. **Vérifier l'espace disque disponible avant tout téléchargement** :
   - `2019-Oct.csv` pèse ~5,67 Go et `2019-Nov.csv` plusieurs gigaoctets supplémentaires.
   - Commande rapide :
     ```powershell
     .\.venv\Scripts\python.exe -c "import shutil; u=shutil.disk_usage('.'); print(f'Libre: {u.free/1e9:.2f} Go')"
     ```
2. **Télécharger depuis Kaggle** :
   - Jeu de données : *eCommerce behavior data from multi category store* (REES46) — `https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store`
   - Soit manuellement depuis Kaggle (téléchargement de l'archive puis décompression), soit via Kaggle CLI :
     ```powershell
     kaggle datasets download -d mkechinov/ecommerce-behavior-data-from-multi-category-store -p data/raw --unzip
     ```
3. **Emplacement attendu** :
   - Placer les fichiers CSV bruts dans `data/raw/` à la racine du projet (ex. `data/raw/2019-Oct.csv`).
   - En cas d'espace insuffisant sur le disque courant, placer les CSV sur un autre volume et définir `REES46_RAW_DIR` avant d'exécuter les scripts Analytics.

## 4. Environnement Python et dépendances

L'environnement virtuel existant `.venv` (Python `3.12.10`) contient déjà les bibliothèques de base du dépôt racine (`pandas==2.2.3`, `numpy==2.5.5`, `python-dotenv==1.0.1`, `confluent-kafka==2.8.0`).

Les dépendances dédiées à l'Analytics sont listées dans [`analytics/requirements.txt`](requirements.txt) (ajout de `matplotlib`, `seaborn`, `pyarrow`, `ipykernel`, `jupyterlab`, `pytest`) sans modifier le `requirements.txt` racine.

### Installation des dépendances Analytics manquantes
Depuis la racine du dépôt :
```powershell
.\.venv\Scripts\python.exe -m pip install -r analytics/requirements.txt
```

## 5. Vérification de l'installation et tests

1. **Audit automatique (chemins, espace disque, en-tête CSV sans charger le fichier, paquets Python)** :
   ```powershell
   .\.venv\Scripts\python.exe -m analytics.src.dataset_config
   ```
2. **Exécution des tests unitaires** :
   ```powershell
   .\.venv\Scripts\python.exe -m unittest discover -s analytics/tests -v
   ```
   *(ou `.\.venv\Scripts\python.exe -m pytest analytics/tests -v`).*

## 6. Lecture par chunks des fichiers CSV volumineux

Le module `analytics/src/chunk_reader.py` fournit une configuration dédiée (`ChunkReaderConfig` et `iter_rees46_chunks`) pour lire `2019-Oct.csv` sans jamais charger le fichier complet en mémoire :
- Taille de bloc par défaut : `200 000` lignes (modifiable via `REES46_CHUNK_SIZE` ou `ChunkReaderConfig(chunksize=...)`).
- Typage explicite des 9 colonnes vérifiées (`Int64` nullable pour les identifiants, `string` pour les champs textuels, `float64` pour `price`).
- Sélection optionnelle de colonnes (`usecols`) et parsing horaire à la volée (`parse_event_time=True`).
