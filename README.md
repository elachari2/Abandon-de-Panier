# Prédiction de l'abandon de panier e-commerce

Plateforme Big Data décisionnelle pour analyser les événements de navigation
e-commerce et identifier les sessions présentant un risque d'abandon de panier.
Le jeu de données cible est REES46 (Kaggle).

## Objectifs métier

- Comprendre le parcours de navigation et les signaux précédant un abandon.
- Alimenter à terme des indicateurs de suivi et des modèles de prédiction.
- Fournir une base technique reproductible pour le travail conjoint
  Plateforme et Analytics & ML.

## Architecture cible : Kappa et Medallion

Le flux d'événements est traité en continu (Kappa) : collecte via Kafka,
traitement Spark Structured Streaming, puis stockage organisé en zones Bronze,
Silver et Gold dans Delta Lake. PostgreSQL héberge le catalogue produit ;
Debezium capturera ses changements via CDC vers Kafka. Great Expectations,
Airflow, MLflow, Superset et Grafana sont prévus dans l'architecture complète,
mais ne sont pas déployés au Sprint 1.

## Technologies préparées au Sprint 1

- Apache Kafka 3.9.1 en mode KRaft (broker de développement unique).
- Kafka Connect avec runtime Debezium 3.0.0.Final.
- PostgreSQL 16.6 avec `wal_level=logical` et le schéma `products`.
- Python 3.12 recommandé pour les dépendances épinglées ; environnement `venv`.
- Docker Compose pour démarrer les services localement.

La présence du runtime Debezium ne signifie pas que le CDC est opérationnel :
aucun connecteur PostgreSQL n'est enregistré ou testé dans ce sprint.

## Prérequis

- Windows 11 avec Docker Desktop démarré et configuré pour les conteneurs Linux.
- Docker Engine et le plugin Docker Compose v2 (`docker compose`).
- Python 3.12 et `venv`.
- Git (facultatif : le dossier de livraison peut ne pas être un clone Git).
- Ports hôtes disponibles : 19092, 18083 et 15432. Ils sont paramétrables.

## Installation et variables d'environnement

Depuis la racine du projet, dans PowerShell :

```powershell
Copy-Item .env.example .env
notepad .env
```

Remplacez `POSTGRES_PASSWORD` par une valeur locale avant le lancement.
Le fichier `.env` est ignoré par Git. Les valeurs de `.env.example` sont
uniquement des exemples pour un environnement local et ne conviennent pas à la
production. Les ports hôtes sont configurables avec `KAFKA_EXTERNAL_PORT`,
`CONNECT_PORT` et `POSTGRES_PORT`.

## Lancement des services

```powershell
docker compose config
docker compose pull
docker compose up -d
docker compose ps
```

Les services exposés à l'hôte sont liés uniquement à `127.0.0.1` :

- Kafka externe : `localhost:19092` (conteneurs : `kafka:9092`)
- Kafka Connect REST : `http://localhost:18083`
- PostgreSQL : `localhost:15432`

Vérifications de disponibilité :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
Invoke-RestMethod http://localhost:18083/
docker compose exec postgres pg_isready -U ecommerce -d ecommerce
docker compose exec postgres psql -U ecommerce -d ecommerce -c "\dt"
docker compose exec postgres psql -U ecommerce -d ecommerce -c "SHOW wal_level;"
```

`docker compose ps` doit afficher les trois services comme `healthy`. Pour
tester la connexion PostgreSQL avec le port hôte, utilisez un client `psql`
local sur `localhost:15432`, l'utilisateur et la base indiqués dans `.env`.

## Environnement Python

Créez un environnement virtuel et installez les dépendances :

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Les dépendances épinglées préparent la future publication Kafka
(`confluent-kafka`), la lecture CSV (`pandas`) et le chargement de variables
d'environnement (`python-dotenv`). Le producteur REES46 sera développé au
Sprint 2 ; aucun producteur complet n'est inclus.

## Arrêt et persistance

```powershell
docker compose down
```

Cette commande conserve les volumes. Pour arrêter puis relancer en vérifiant
la persistance, exécutez `docker compose up -d` et vérifiez de nouveau le
catalogue. La suppression des volumes (`docker compose down -v`) efface les
données locales et ne doit être utilisée que volontairement.

Le script `infrastructure/postgres/init/001_catalog.sql` est exécuté seulement
lors de l'initialisation d'un volume PostgreSQL vide. Il crée `products` et un
trigger qui actualise `updated_at` à chaque modification.

## Structure du dépôt

```text
.
├── docker-compose.yml
├── .env.example
├── requirements.txt
├── infrastructure/
│   └── postgres/init/001_catalog.sql
├── ingestion/
│   ├── producers/
│   └── scripts/
├── data/
│   ├── raw/
│   └── samples/
├── docs/architecture/architecture-sprint1.md
└── tests/
```

Les dossiers réservés au producteur, aux scripts, aux données et aux tests
seront remplis avec les travaux correspondants ; aucun pipeline futur n'est
pré-développé dans ce sprint.

## Difficultés connues et solutions

- **Port déjà utilisé :** modifiez la variable de port correspondante dans
  `.env`, puis recréez le service avec `docker compose up -d`.
- **Docker Desktop indisponible :** démarrez Docker Desktop et vérifiez
  `docker version` avant Compose.
- **Schéma absent après modification SQL :** les scripts d'initialisation ne
  sont pas rejoués sur un volume déjà initialisé. Utilisez une migration
  explicite ; ne supprimez pas le volume sans sauvegarde/accord.
- **Connecteur PostgreSQL absent :** Kafka Connect est un runtime prêt à
  accueillir des plugins, mais le connecteur, ses privilèges et son test CDC
  restent des tâches du Sprint 2.
- **Limite de la configuration locale :** broker unique, réplication à 1 et
  aucune sécurité TLS/SASL ; ne pas déployer cette configuration en production.

## Validation du Sprint 1

Les commandes réellement exécutées et leurs résultats sont consignés dans
[`docs/reports/sprint1-validation.md`](docs/reports/sprint1-validation.md).

## Suite prévue au Sprint 2

1. Charger un échantillon REES46 contrôlé et créer les topics Kafka avec leurs
   partitions, rétentions et conventions de nommage.
2. Développer et tester le producteur Python, la gestion d'offsets/erreurs et
   les contrôles de schéma.
3. Créer un rôle PostgreSQL à privilèges minimaux pour CDC et enregistrer le
   connecteur Debezium PostgreSQL ; tester insert/update/delete de bout en bout.
4. Définir les contrats d'événements et les premières stratégies de validation.
