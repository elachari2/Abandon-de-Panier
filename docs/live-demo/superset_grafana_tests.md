# Phase 8 — État Superset et Grafana

## 1. Audit réel

- **Apache Superset :** **absent** de `docker-compose.yml` et du dépôt (aucun conteneur, aucune datasource, aucun dashboard configuré).
- **Grafana :** **absent** de `docker-compose.yml` et du dépôt (aucun conteneur, aucune datasource Prometheus/Postgres, aucun dashboard).
- **Statut :** **GRIS (prévus pour un sprint ultérieur)**.

---

## 2. Contrôles prévus lorsque Superset et Grafana seront déployés

### Apache Superset
1. Vérifier l'accessibilité de l'interface web (port configuré, ex. `http://localhost:8088`).
2. Vérifier la connexion à la base analytique / Gold (ou PostgreSQL).
3. Vérifier les datasets publiés (tables Gold / KPIs abandon de panier).
4. Vérifier que les graphiques affichent des données réelles cohérentes avec les agrégats Gold.

### Grafana
1. Vérifier l'accessibilité de l'interface (port configuré, ex. `http://localhost:3000`).
2. Vérifier le statut *Data Sources* (test de connexion `Save & test` vert).
3. Vérifier les dashboards techniques (latence Kafka/Connect, consommation ressources, métriques pipeline).

> Aucun faux dashboard ni fausse métrique n'est simulé pour cette démonstration.
