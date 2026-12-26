# Contributions individuelles · BankGuard AI

## Mohamed Assaid

**Ingestion, Delta Lake et qualité**

Préparation de PaySim et du jeu de test. Capture des changements PostgreSQL avec Debezium et Kafka. Conservation des sources en Bronze, contrôle Great Expectations, typage, déduplication et quarantaine en Silver.

Repères dans le dépôt

ingestion/data.py   /   ingestion/cdc.py   /   spark/main.py

## Zinelabidine Belkacem

**Spark SQL et apprentissage automatique**

Construction du cube et des agrégats métier. Préparation des variables et séparation chronologique. Comparaison des trois modèles MLlib et analyse des faux positifs et des fraudes manquées.

Repères dans le dépôt

spark/sql/analytics.sql   /   spark/sql/features.sql   /   ml/model.py

## Mohamed Abouhanifa

**Orchestration, tableaux de bord et gouvernance**

Orchestration avec Airflow et suivi MLflow. Restitution dans Superset et supervision Grafana. Catalogue des données, gestion des rôles, contrôles d'accès et documentation des limites du démonstrateur.

Repères dans le dépôt

airflow/dags/bankguard.py   /   superset/seed.py   /   docs/03_technique/gouvernance.md
