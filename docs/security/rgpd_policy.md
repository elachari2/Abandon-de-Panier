# B9 — Politique de Sécurité, Pseudonymisation et Conformité RGPD

## 1. Pseudonymisation déterministe (HMAC-SHA256)
- Implémentée dans [`security/rgpd.py`](../../security/rgpd.py) via `pseudonymize_identifier()`.
- Utilise **HMAC-SHA256** avec un secret externe (`PSEUDONYMIZATION_HMAC_SECRET` dans `.env`, jamais commité dans Git).
- **Interdiction absolue** d'utiliser un simple `SHA-256` non salé, vulnérable aux attaques par dictionnaire sur des entiers `user_id`.
- La pseudonymisation est appliquée dès le passage **Bronze → Silver** (`user_id` remplacé par `user_pseudo_id`).

## 2. Contrôle d'accès et minimisation des données
- **Couche Bronze (accès restreint)** : contient les événements bruts pour traçabilité/audit et l'identifiant d'origine ; accès limité aux pipelines d'ingestion et administrateurs autorisés.
- **Couches Silver & Gold** : ne contiennent aucun `user_id` en clair (uniquement `user_pseudo_id`), et uniquement les colonnes nécessaires à l'analytique et au ML (`minimisation`).

## 3. Politique de rétention
- **Topics Kafka** : `ecommerce.raw.events` (`7 jours`), `ecommerce.dlq.events` (`14 jours`), `cdc.public.products` (`7 jours`).
- **Bronze** : `30 jours` (rejeu et audit).
- **Silver / Gold** : `12 mois` (agrégats anonymisés/pseudonymisés et entraînement ML).

## 4. Procédure d'effacement (Droit à l'oubli — Art. 17 RGPD)
1. Calculer `target_pseudo = pseudonymize_identifier(user_id, secret)`.
2. Supprimer les lignes correspondantes dans **Bronze** (`user_id == target_user_id`), **Silver** (`user_pseudo_id == target_pseudo`), et recalculer les agrégats **Gold** impactés.
3. Purger ou ré-entraîner les artefacts ML si nécessaire et journaliser la preuve d'effacement dans le registre d'audit.

## 5. Protection des secrets
- `.env` et `.env.*` (hors `.env.example`) sont explicitement ignorés par [`.gitignore`](../../.gitignore).
- Aucun mot de passe ou clé HMAC réel n'est stocké dans le dépôt Git.
