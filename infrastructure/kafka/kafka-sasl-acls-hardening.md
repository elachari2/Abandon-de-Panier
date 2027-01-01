# Guide de durcissement cible — Apache Kafka (SASL/SCRAM + ACLs) & Debezium Kafka Connect

**Projet :** PANIER ABANDON  
**Ticket :** B11 — Sécurité Informatique (Lot P2 — Vulnérabilités `V-04` et `V-07`)  
**Statut en environnement local :** **Partiellement mitigé** (ports liés sur `127.0.0.1`, isolation réseau `observability_bi` excluant Superset/Grafana de `platform`, rôle PostgreSQL `debezium_cdc` non-superuser dédié). Le passage en `SASL_PLAINTEXT` / `SASL_SSL` avec ACLs n'a **pas** été activé à chaud sur le broker local afin de respecter les contraintes strictes B11 (*ne pas réinitialiser Kafka, ne pas modifier les checkpoints B3/B4, ne pas casser B1–B4*).

---

## 1. Analyse du risque résiduel local

| ID | Risque | Exposition locale actuelle | Mitigation active | Durcissement requis en pré-prod / prod |
|---|---|---|---|---|
| `V-07` | Broker Kafka 3.9.1 KRaft en `PLAINTEXT` sans authentification ni ACLs | `127.0.0.1:19092` (hôte local uniquement) et réseau interne `platform` (`superset` et `grafana` exclus) | Binding loopback + séparation réseau BI | Listeners `SASL_SSL` (SCRAM-SHA-256) + `StandardAuthorizer` + ACLs par service |
| `V-04` | API REST Kafka Connect `:18083` sans authentification + mot de passe Postgres en clair dans la config Connect | `127.0.0.1:18083`, Connect utilise désormais `debezium_cdc` (lecture seule sur `public.products` + réplication) | Rôle `debezium_cdc` moindre privilège + binding loopback | `EnvVarConfigProvider` / `FileConfigProvider` + Basic Auth / reverse proxy mTLS devant `:8083` |

---

## 2. Architecture Kafka SASL/SCRAM-SHA-256 + ACLs (cible hors-local)

### 2.1. Comptes de service Kafka (principe du moindre privilège)

| Principal SCRAM | Composant | Topics & opérations autorisées (ACLs) |
|---|---|---|
| `User:kafka_admin` | Administration / CI | `Cluster:ALTER,DESCRIBE`, `Topic:*` (super-user KRaft) |
| `User:producer_svc` | Producer Python (B1) | `WRITE`, `DESCRIBE` sur `ecommerce.raw.events` |
| `User:debezium_svc` | Kafka Connect / Debezium (B2) | `WRITE`, `DESCRIBE` sur `cdc.public.products` ; `READ`, `WRITE`, `CREATE` sur `connect_configs`, `connect_offsets`, `connect_statuses` |
| `User:spark_svc` | Spark Structured Streaming (B3/B4) | `READ`, `DESCRIBE` sur `ecommerce.raw.events`, `cdc.public.products` ; `WRITE` sur `ecommerce.dlq.events` ; `READ` sur consumer groups `spark-*` |
| `User:exporter_svc` | `kafka-exporter` (B10) | `DESCRIBE`, `DESCRIBE_CONFIGS` sur Cluster, Topics et Consumer Groups (lecture seule) |

### 2.2. Extrait de configuration Kafka KRaft (`docker-compose.yml` cible)

```yaml
environment:
  KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,INTERNAL:SASL_SSL,EXTERNAL:SASL_SSL
  KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
  KAFKA_SASL_ENABLED_MECHANISMS: SCRAM-SHA-256
  KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL: SCRAM-SHA-256
  KAFKA_AUTHORIZER_CLASS_NAME: org.apache.kafka.metadata.authorizer.StandardAuthorizer
  KAFKA_SUPER_USERS: User:kafka_admin
  KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND: "false"
  KAFKA_SSL_KEYSTORE_LOCATION: /etc/kafka/secrets/kafka.keystore.pkcs12
  KAFKA_SSL_KEYSTORE_TYPE: PKCS12
  KAFKA_SSL_TRUSTSTORE_LOCATION: /etc/kafka/secrets/kafka.truststore.pkcs12
```

### 2.3. Provisionnement SCRAM & ACLs (commandes cibles)

```bash
# 1. Créer les identifiants SCRAM-SHA-256 (à exécuter avant activation stricte)
kafka-configs.sh --bootstrap-server kafka:9092 --alter \
  --add-config 'SCRAM-SHA-256=[iterations=8192,password=<SECRET>]' \
  --entity-type users --entity-name producer_svc

# 2. Appliquer les ACLs moindre privilège
kafka-acls.sh --bootstrap-server kafka:9092 --add \
  --allow-principal User:producer_svc --operation Write --operation Describe \
  --topic ecommerce.raw.events

kafka-acls.sh --bootstrap-server kafka:9092 --add \
  --allow-principal User:spark_svc --operation Read --operation Describe \
  --topic ecommerce.raw.events --topic cdc.public.products

kafka-acls.sh --bootstrap-server kafka:9092 --add \
  --allow-principal User:spark_svc --operation Write \
  --topic ecommerce.dlq.events
```

### 2.4. Impact sur les clients existants

- **B1 Producer (`streaming/producer/`)** : ajouter `security.protocol=SASL_SSL`, `sasl.mechanism=SCRAM-SHA-256`, `sasl.username`, `sasl.password` via `.env`.
- **B3/B4 Spark (`streaming/spark/kafka_reader.py`)** : injecter `kafka.security.protocol`, `kafka.sasl.mechanism`, `kafka.sasl.jaas.config` depuis des variables d'environnement dédiées (jamais loggées).
- **B10 Kafka Exporter** : passer `--sasl.enabled --sasl.mechanism=scram-sha256 --sasl.username=... --sasl.password=...`.

---

## 3. Durcissement cible Kafka Connect / Debezium (`V-04`)

### 3.1. Suppression du mot de passe en clair dans le JSON du connecteur

Activer `EnvVarConfigProvider` sur le worker Kafka Connect :

```yaml
environment:
  CONNECT_CONFIG_PROVIDERS: env
  CONNECT_CONFIG_PROVIDERS_ENV_CLASS: org.apache.kafka.common.config.provider.EnvVarConfigProvider
  PG_DEBEZIUM_PASSWORD: ${PG_DEBEZIUM_PASSWORD}
```

Puis référencer la variable dans `postgres-products-cdc` au lieu d'un littéral :

```json
{
  "database.user": "debezium_cdc",
  "database.password": "${env:PG_DEBEZIUM_PASSWORD}"
}
```

Ainsi, `GET /connectors/postgres-products-cdc/config` ne stocke plus le secret en clair dans le topic interne `connect_configs`.

### 3.2. Protection de l'API REST `:18083`

- En local : ne pas exposer `:18083` en dehors de `127.0.0.1` (déjà en place).
- En pré-production / production : supprimer la publication de port hôte et placer un reverse proxy (Nginx/Traefik) avec **mTLS** ou **Basic Auth + TLS**, ou activer l'extension `BasicAuthSecurityRestExtension` sur Kafka Connect (`CONNECT_REST_EXTENSION_CLASSES=org.apache.kafka.connect.rest.basic.auth.extension.BasicAuthSecurityRestExtension`).
