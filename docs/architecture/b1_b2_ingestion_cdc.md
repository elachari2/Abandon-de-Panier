# B1 & B2 — Ingestion Kafka & CDC Debezium PostgreSQL

## 1. Topics Kafka créés (B1 & B2)

| Topic | Partitions | Rétention | Clé de partitionnement | Rôle |
|---|---:|---|---|---|
| `ecommerce.raw.events` | `3` | `7 jours` (`604800000 ms`) | `user_session` | Événements REES46 validés (`view`, `cart`, `purchase`) |
| `ecommerce.dlq.events` | `1` | `14 jours` (`1209600000 ms`) | `user_session` ou `user_id` | Événements invalides / rejetés à la validation |
| `cdc.public.products` | `1` | `7 jours` (`604800000 ms`) | `product_id` (Debezium) | Flux CDC Debezium sur `public.products` (`c`/`u`/`d` + tombstone) |

> **Règle métier respectée :** aucun événement `remove_from_cart` n'est simulé ou généré (`ALLOWED_EVENT_TYPES = {"view", "cart", "purchase"}`).

## 2. Producer Python (`ingestion/producers/rees46_producer.py`)
- Lecture par chunks (`ChunkReaderConfig`, défaut `50 000` lignes) sans chargement en mémoire des `5,67 Go`.
- Validation schéma + sérialisation JSON (`schema_version = "1.0"`).
- Backend principal `confluent_kafka.Producer` avec repli automatique pur Python `kafka-python-ng` (`KafkaProducer`) lorsque le contrôle d'application Windows bloque `cimpl.pyd`.
- Validation réelle effectuée : `50` événements REES46 publiés (`published_count=50`, `dlq_count=0`, `failed_count=0`, `1,122 s`) + `4/4` tests unitaires passés (`tests/test_b1_producer.py`).

## 3. Connecteur Debezium (`infrastructure/debezium/postgres-products-connector.json`)
- Connecteur `postgres-products-cdc` (`PostgresConnector` `3.0.0.Final`, `pgoutput`, slot `debezium_products_slot`, `decimal.handling.mode=double`, `tombstones.on.delete=true`).
- État vérifié : `RUNNING` (connecteur et tâche `0`).
- Validation réelle effectuée : `INSERT`, `UPDATE`, `DELETE` sur `public.products` (`product_id=999001`) → `4` messages CDC reçus dans `cdc.public.products` (`op="c"`, `op="u"`, `op="d"`, `null`).
