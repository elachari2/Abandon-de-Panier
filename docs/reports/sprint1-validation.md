# Rapport de validation – Sprint 1

Date d'exécution : 2026-12-04  
Environnement : Windows 11, Docker Desktop Linux containers, Python 3.12.10

Les contrôles ci-dessous ont été exécutés dans cet environnement. Les services
ont été laissés démarrés à la fin de la validation. Le fichier
`.env.example` a servi aux essais locaux ; il contient un mot de passe fictif
de démonstration et ne doit pas être utilisé en dehors du développement local.

## Résultats

| Contrôle | Résultat observé |
|---|---|
| Syntaxe Compose | Réussi avec `docker compose --env-file .env.example config --quiet` (code retour 0). |
| Téléchargement des images | Réussi pour `apache/kafka:3.9.1`, `quay.io/debezium/connect:3.0.0.Final` et `postgres:16.6-alpine`. |
| Démarrage initial | Réussi avec `docker compose --env-file .env.example up -d`. |
| État des conteneurs | Kafka, Connect et PostgreSQL en état `healthy`, avant et après redémarrage. |
| Kafka KRaft | Le healthcheck broker passe ; création de topic et round-trip producteur/consommateur réussis depuis le réseau Docker. |
| Accès Kafka depuis l'hôte | Round-trip `confluent-kafka` vers `localhost:19092` réussi. |
| Kafka Connect REST | `GET http://localhost:18083/connectors` répond correctement ; aucun connecteur enregistré. |
| Plugin Debezium PostgreSQL | `GET /connector-plugins` liste `io.debezium.connector.postgresql.PostgresConnector` en version `3.0.0.Final`. |
| PostgreSQL et initialisation SQL | La base répond ; `products` et ses huit colonnes existent. `SHOW wal_level` retourne `logical`. |
| Réseau Docker PostgreSQL | Connexion TCP avec `psql -h postgres` réussie depuis un conteneur du réseau ; le port hôte 15432 accepte les connexions TCP. |
| Stratégie de suivi | Insert puis update réussis ; le test a confirmé `updated_at > created_at`. |
| Persistance après redémarrage | Après redémarrage des trois services, l'enregistrement de test PostgreSQL, le topic Kafka et ses deux messages étaient toujours présents. |
| Dépendances Python | Installation dans `.venv` réussie ; imports et versions confirmés : `confluent-kafka 2.8.0`, `pandas 2.2.3`, `python-dotenv 1.0.1`. |

Le produit de test PostgreSQL a été supprimé après le contrôle. Le topic de
test Kafka a également été supprimé. Les topics internes Kafka Connect restent
présents dans le volume.

## Commandes principales utilisées

```powershell
docker --version
docker compose version
docker compose --env-file .env.example config --quiet
docker compose --env-file .env.example pull
docker compose --env-file .env.example up -d
docker compose --env-file .env.example ps

docker compose --env-file .env.example exec kafka `
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
Invoke-RestMethod http://localhost:18083/connector-plugins
Invoke-RestMethod http://localhost:18083/connectors
docker compose --env-file .env.example exec postgres `
  psql -U ecommerce -d ecommerce -c "SHOW wal_level;"

docker compose --env-file .env.example restart
docker compose --env-file .env.example up -d --wait --wait-timeout 180
docker compose --env-file .env.example ps
```

Le test de round-trip Kafka a utilisé une courte publication/lecture sur un
topic temporaire, depuis un client conteneurisé puis depuis Python sur l'hôte.
Le test PostgreSQL a exécuté un insert, un update et une lecture avant et après
redémarrage. La vérification de persistance n'a donc pas été déduite du seul
état des volumes.

## Échecs de contrôle corrigés

- Une première assertion PowerShell n'a pas reconnu le résultat du champ JSON
  `class`. La sélection a été rendue explicite (`$_.'class'`) ; le plugin a
  alors été détecté.
- Le module `python-dotenv` n'expose pas d'attribut `__version__`. La version
  installée a été vérifiée via `importlib.metadata` ; les dépendances sont
  correctement installées.
- Le premier test PostgreSQL sur TCP n'avait pas transmis de mot de passe au
  client `psql`. Le contrôle a été relancé avec le mot de passe local fourni à
  l'exécution ; la connexion réseau, la mise à jour et le trigger ont réussi.

Ces erreurs concernaient les commandes/assertions de vérification, pas un
échec des services.

## Limites non couvertes

- Aucun test de production Kafka avec les événements réels REES46 ni de
  producteur applicatif n'a été exécuté.
- Le connecteur PostgreSQL Debezium n'est pas enregistré ; aucun événement
  CDC n'a été capturé. La disponibilité du plugin et `wal_level=logical` ne
  prouvent pas le fonctionnement du flux CDC.
- Le mode mono-broker, la réplication à un exemplaire et les identifiants
  d'exemple limitent cette configuration au développement local.
