# Présenter BankGuard AI en suivant un paiement

Ouvrir ce document dans VS Code et appuyer sur Ctrl + Maj + V pour afficher les liens. Dans un fichier Python, Ctrl + Maj + O permet de retrouver une fonction par son nom.

**Question de départ** — Que se passe-t-il quand une transaction déjà connue arrive une deuxième fois par Kafka ?

## 1. Mohamed Assaid · De la source à Silver

| Ouvrir | Ce que je montre |
|---|---|
| [Fichier de test](../data/samples/test.csv) et [préparation](../ingestion/data.py) | Dans `prepare`, je montre comment la source, son empreinte et le numéro de ligne identifient chaque transaction. Le jeu de démonstration contient 1 200 opérations. PaySim reste une archive distincte. |
| [Simulateur](../scripts/simulation.py) et [CDC](../ingestion/cdc.py) | Une nouvelle opération reçoit une nouvelle clé. Le rejeu conserve la clé existante. L’écriture se fait dans PostgreSQL. |
| [Connecteur](../debezium/config.json) | Debezium observe les changements et les dirige vers le topic transactions.raw. |
| [Blocs du CSV](../ingestion/bronze.py) et [traitement Spark](../spark/main.py) | raw conserve la source batch. process_batch conserve les enveloppes Kafka. clean applique les contrôles Spark et Great Expectations avant Silver et isole les rejets. |

**Transition** — Bronze garde la trace des événements. Pour les indicateurs, nous voulons compter chaque transaction une seule fois.

## 2. Zinelabidine Belkacem · De Silver à la décision

| Ouvrir | Ce que je montre |
|---|---|
| [Rapprochement](../spark/main.py) et [mise à jour incrémentale](../spark/incremental.py) | Dans gold et refresh, la jointure left_anti écarte les clés du flux déjà présentes dans le batch. |
| [Cube et agrégats](../spark/sql/analytics.sql) | CUBE donne les totaux par type et niveau de risque. ROLLUP produit des sous-totaux hiérarchiques. |
| [Variables](../spark/sql/features.sql) et [modèles](../ml/model.py) | INPUTS montre ce que connaît le modèle. train sépare les périodes, evaluate compare les résultats et infer calcule le score. Les soldes après transaction sont exclus. |
| [Résultats PaySim](04_preuves/paysim-ml.txt) | Sur la période de test, la forêt aléatoire détecte 3 936 fraudes et en manque 70. Le flux Live ne dispose pas de ces étiquettes. |

**Transition** — Le score propose une opération à examiner. Comment vérifier la chaîne et permettre à un analyste de décider ?

## 3. Mohamed Abouhanifa · Orchestration et démonstration

| Ouvrir | Ce que je montre |
|---|---|
| [DAG Airflow](../airflow/dags/bankguard.py) et [worker](../scripts/worker.py) | Montrer bankguard_qualification et ses cinq tâches réussies. Le DAG principal entraîne un candidat et la promotion reste séparée. |
| [Publication SQL](../spark/serving.py) et [droits](../scripts/provision.py) | Je relie les tables Gold aux tables de service, au catalogue et aux rôles SQL. |
| [API](../console/api.py) et [interface React](../console/main.tsx) | Je suis une requête depuis la vue d’ensemble jusqu’à overview. Je distingue une alerte d’une fraude confirmée. |
| [Superset](../superset/seed.py), [collecteur](../monitoring/collect.py) et [Grafana](../grafana/dashboard.json) | Superset présente les indicateurs métier. Grafana permet de repérer un retard de traitement. |
| [Contrôle du rejeu](../scripts/qualification.py) et [preuve](04_preuves/qualification-20261226.md) | Je compare les totaux avant et après le rejeu de huit clés. |

**Conclusion** — Le rejeu a conservé 1 550 transactions distinctes et 171 alertes. Le résultat porte sur ce scénario testé. Le modèle est évalué sur des données synthétiques.

## Repères pratiques

- [Docker Compose](../docker-compose.yml) décrit les services et les volumes. [Le lanceur Windows](../scripts/windows.py) contrôle leur disponibilité.
- [Tests locaux](../tests/test_contract.py), [contrôle des DAG](../tests/test_livraison.py), [permissions](../tests/permissions.py) et [intégration](../tests/test_live.py).
- [Présentation](01_livrables/Soutenance.pdf) et [questions du jury](02_soutenance/QUESTIONS_JURY.md).
- Le dossier data/raw contient les sources locales, data/ready les exports préparés et data/samples le petit exemple versionné. Les données Delta résident dans le volume Docker lake.
- Les références courtes des anciens PDF et journaux datent de leur rédaction. L’[index](README.md) permet de retrouver chaque pièce par son nom.
