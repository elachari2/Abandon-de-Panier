# Architecture – Sprint 1

## Périmètre

Cette architecture prépare la plateforme locale de développement du projet
de prédiction d'abandon de panier. Elle met en place Kafka en mode KRaft,
Kafka Connect avec les plugins Debezium et PostgreSQL configuré pour
l'écriture logique. Aucun connecteur Debezium n'est encore enregistré :
la capture CDC sera configurée et testée au Sprint 2.

## Composants

| Composant | Rôle | Port hôte | Communication |
|---|---|---:|---|
| Kafka (`apache/kafka:3.9.1`) | Broker unique KRaft pour le développement local | 19092 | Les clients hôtes utilisent `localhost:19092`; les conteneurs utilisent `kafka:9092`. |
| Kafka Connect / Debezium (`quay.io/debezium/connect:3.0.0.Final`) | Runtime Connect prêt à charger des connecteurs Debezium | 18083 | REST disponible sur `localhost:18083`; le runtime rejoint Kafka via `kafka:9092`. |
| PostgreSQL (`postgres:16.6-alpine`) | Catalogue produits et source CDC à venir | 15432 | Connexion hôte sur `localhost:15432`; les conteneurs peuvent joindre `postgres:5432`. |

Les ports hôtes sont configurables dans `.env` et ne sont publiés que sur
`127.0.0.1`. Les trois services partagent le réseau privé Docker `platform`.
Kafka et PostgreSQL utilisent des volumes nommés pour conserver leurs données.

## Flux prévus

1. Au Sprint 2, le producteur Python lira les événements REES46 et publiera
   dans un topic Kafka via l'adresse hôte `localhost:19092`.
2. Les consommateurs conteneurisés, dont Kafka Connect, utilisent
   `kafka:9092` sur le réseau Docker.
3. Le connecteur PostgreSQL Debezium à venir se connectera à
   `postgres:5432`, lira le WAL logique et publiera les changements dans Kafka.
4. Les futurs jobs Spark consommeront les topics avant d'écrire dans les zones
   Bronze, Silver et Gold. Ces composants ne sont pas déployés dans ce sprint.

## Persistance et limites

- `kafka_data` stocke les segments Kafka et les métadonnées KRaft.
- `postgres_data` stocke le catalogue et les journaux PostgreSQL.
- Le broker unique, les facteurs de réplication à 1 et les identifiants
  d'exemple conviennent uniquement au développement local, pas à la production.
- `wal_level=logical` et une clé primaire sont en place, mais la configuration
  de réplication, les privilèges du compte CDC et le connecteur PostgreSQL
  restent à créer et valider au Sprint 2.
- Le schéma d'initialisation est exécuté uniquement lors de la création d'un
  volume PostgreSQL vide. Les modifications du script ne migrent pas un volume
  existant.
