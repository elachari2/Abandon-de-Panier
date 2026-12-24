# Phase 2C & 2D — Tests PostgreSQL et État Debezium CDC

## 1. PostgreSQL (`16.6-alpine` — `abondonpanierprj-postgres-1`)

### Configuration réelle
- **Port hôte :** `127.0.0.1:15432` (interne : `postgres:5432`).
- **Base / utilisateur :** `ecommerce` (mot de passe défini dans `.env.example` / `.env`, jamais affiché).
- **WAL logique :** `wal_level = logical` activé dès le démarrage du conteneur.
- **Table initialisée :** `public.products` (`8` colonnes : `product_id`, `category_id`, `category_code`, `brand`, `price`, `currency`, `created_at`, `updated_at`) + trigger `products_set_updated_at`.

### Test CRUD reproductible (script `03_test_postgres_and_debezium.ps1`)
1. Vérification base, `wal_level=logical` et liste des tables (`\dt`).
2. `INSERT` d'un produit synthétique isolé (`product_id = 999999001`, `demo-brand`, `199.99 EUR`).
3. Lecture (`SELECT`) et `UPDATE` (`249.99 EUR`) après `pg_sleep(0.1)` → vérification `(updated_at > created_at) = t`.
4. `DELETE` de nettoyage → `0` ligne résiduelle (`products` reste propre).
5. *(Optionnel en soutenance pour montrer la persistance sans détruire les volumes :)* `docker compose --env-file .env.example restart postgres`, puis vérification que les données insérées avant redémarrage sont conservées (ne **jamais** exécuter `down -v`).

---

## 2. Debezium / Kafka Connect (`3.0.0.Final` — `abondonpanierprj-connect-1`)

### État réel constaté (2026-12-08)
- **API REST Connect (`http://127.0.0.1:18083/`) :** accessible (`version: 3.8.0`, cluster `MkU3OEVBNTcwNTJENDM2Qk`).
- **Plugin PostgreSQL :** `io.debezium.connector.postgresql.PostgresConnector` (`3.0.0.Final`) présent dans `/connector-plugins`.
- **Connecteurs enregistrés (`/connectors`) :** `0` (`[]`).
- **PostgreSQL `pg_replication_slots` :** `0` ligne.
- **PostgreSQL `pg_publication` :** `0` ligne.

> **Transparence soutenance :** Le CDC Debezium **n'est pas encore configuré au Sprint 1**. Seul le runtime et le prérequis `wal_level=logical` sont prêts.

---

## 3. Étapes nécessaires au Sprint 2 pour activer et tester le CDC

1. **Créer un rôle PostgreSQL dédié à privilèges minimaux** (`REPLICATION`, `LOGIN`, `SELECT` sur `public.products`) et créer une `PUBLICATION` sur `products` (`CREATE PUBLICATION dbz_products_pub FOR TABLE public.products;`).
2. **Enregistrer le connecteur Debezium PostgreSQL** via `POST http://127.0.0.1:18083/connectors` avec `PostgresConnector`, `plugin.name: "pgoutput"`, `publication.name: "dbz_products_pub"`, `slot.name: "dbz_products_slot"`, `topic.prefix: "cdc"`.
3. **Vérifier le statut `RUNNING`** via `GET http://127.0.0.1:18083/connectors/<nom>/status` et l'apparition du slot actif dans `pg_replication_slots`.
4. **Tester le flux CDC bout en bout** : `INSERT`, `UPDATE`, `DELETE` sur `products` puis consommation du topic `cdc.public.products` dans Kafka (`op="c"`, `op="u"`, `op="d"`).

### Commande PowerShell exécutable dès maintenant
```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\live_demo\03_test_postgres_and_debezium.ps1
```
