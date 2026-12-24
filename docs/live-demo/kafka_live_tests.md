# Phase 2B — Tests Kafka Live (`PRODUCER -> TOPIC -> CONSUMER`)

## 1. Configuration réelle constatée

- **Broker :** `apache/kafka:3.9.1` en mode KRaft (broker unique ID `1`, conteneur `abondonpanierprj-kafka-1`).
- **Adresse hôte :** `127.0.0.1:19092` (interne réseau Docker `platform` : `kafka:9092`).
- **Auto-création des topics :** désactivée (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`).
- **Topics initiaux présents avant démonstration :** uniquement les topics internes Kafka / Connect (`__consumer_offsets`, `connect-configs`, `connect-offsets`, `connect-status`).
- **Pourquoi un topic de démo isolé est utilisé :** aucun topic métier Sprint 2 n'est encore configuré dans `ingestion/` ; afin de prouver le circuit complet sans polluer de futures données métier, le script crée le topic dédié `demo.ecommerce.events` (`1` partition, facteur de réplication `1`, rétention `24h`).

---

## 2. Points vérifiés en direct

1. Accès au broker et métadonnées via `AdminClient({'bootstrap.servers': '127.0.0.1:19092'})`.
2. Existence / création contrôlée de `demo.ecommerce.events` (1 partition).
3. Validation pré-publication sur un événement volontairement invalide (`event_time="bad-date"`, `event_type="unknown_evt"`, `price=-42.0`) : rejet détecté par `validate_event_payload` (`["unknown_event_type=['unknown_evt']", 'invalid_price', 'invalid_event_time_format']`).
4. Production de `4` événements JSON synthétiques (`demo-sess-a-*`, `demo-sess-b-*`) avec clé `user_session` et `acks="all"`.
5. Consommation depuis `earliest` (groupe dédié par `run_id`, sans auto-commit), vérification des clés, des offsets (`0..3`) et du schéma JSON.

---

## 3. Commandes PowerShell exactes

```powershell
# Vérification directe via CLI dans le conteneur
docker compose --env-file .env.example exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose --env-file .env.example exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic demo.ecommerce.events

# Démonstration reproductible complète (Admin + Validation + Producer + Consumer)
powershell -ExecutionPolicy Bypass -File .\scripts\live_demo\02_test_kafka_live.ps1
```

## 4. Résultat réel observé (2026-12-08)

- Broker `1:localhost:19092` joignable.
- Topic `demo.ecommerce.events` créé (1 partition, rétention 24h).
- Payload invalide bloqué avant publication.
- `4/4` messages produits et reconsommés avec clés `demo-sess-a-60b51865` (offsets `0, 1, 2`) et `demo-sess-b-60b51865` (offset `3`).
