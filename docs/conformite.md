# Matrice de conformité

Évaluation limitée au périmètre des preuves locales disponibles. Les résultats détaillés figurent dans [execution.md](execution.md) et [results.txt](results.txt).

| Exigence | Solution | Fichier | Preuve ou écart | Statut |
|---|---|---|---|---|
| Audit Windows et WSL2 | CIM, Docker Desktop | PROGRESS.md | Relevés réels du poste | conforme |
| Versions, coût, isolation | Compose local et images versionnées | docker-compose.yml | Pas de latest, dépendances transitives non figées intégralement | partiel |
| PaySim | API publique Kaggle et CSV local | ingestion/data.py | paysim.json, SHA-256, 6 362 620 lignes et 8 213 positives | conforme |
| Échantillon distinct | Graine 42 | ingestion/data.py | test_contract.py et test.json | conforme |
| Deux voies Lambda | Spark et Delta par couche | spark/main.py | Batch test, flux réel et rapprochement | conforme |
| Source relationnelle et CDC | PostgreSQL logique, pgoutput, Debezium | debezium/config.json | Message lu, connecteur RUNNING | conforme |
| Débits configurables | Paquets cadencés | ingestion/cdc.py | Consignes 10, 100 et 500 exécutées sur de courtes séries | conforme |
| Temps réel sous charge | Structured Streaming | spark/main.py | 65 à 113 s par micro-lot observé, pas de garantie de latence | partiel |
| Topics et DLQ | Quatre topics Kafka | ingestion/cdc.py | Offsets dans results.txt | conforme |
| Reprise | Checkpoint et MERGE | spark/main.py | Reprise du lot 1, sorties Kafka au moins une fois | conforme |
| Bronze | Lignes préparées, enveloppes JSON | spark/main.py | CSV original conservé à part | conforme |
| Silver et GX | Contrôles Spark puis validation des motifs | spark/main.py | 1 rejet, 20 doublons, 20 clés du flux | conforme |
| Gold sans double comptage | Anti-jointure et unicité du fait | spark/main.py, spark/serving.py | 1 200 clés et 538 903 unités après rejeu | conforme |
| Neuf tables Gold | Tables Delta et export SQL | spark/serving.py | Catalogue et test intégré sur le jeu test | conforme |
| Faits, dimensions et cube | SQL, ROLLUP et CUBE | spark/sql/analytics.sql | test_archive.py, concordance temporelle et totaux généraux du cube et du rollup | conforme |
| Variables et séparation temporelle | Assemblage, quantiles et pondération | ml/model.py | Étapes 84 et 102, poids 15,8 | conforme |
| Comparaison MLlib | LR, RF, GBT et seuil F1 | ml/model.py | results.txt et paysim-ml.txt. Entraînement PaySim avec 2 % des négatifs, évaluation intégrale | conforme |
| Inférence et alertes | Pipeline Spark rechargé | ml/model.py | 88 alertes globales et 2 messages au premier passage | conforme |
| Registre et rollback | MLflow, alias et artefacts | ml/model.py | Promotions 1, 2, restauration 1 | conforme |
| Dérive | Écart de moyenne | ml/model.py | Une variable, pas de validation statistique | partiel |
| Orchestration | Airflow et worker HTTP | airflow/dags/bankguard.py | airflow.txt, DAG principal et santé exécutés, déclenchement périodique non observé | partiel |
| Cinq vues métier et archive | Seed Superset | superset/seed.py | interfaces.txt, requêtes réelles sur les deux schémas, rendu et interaction avec les filtres à confirmer | partiel |
| Monitoring | Dashboard et six règles Grafana | grafana/provisioning | API et connexion OK, pas de mesures hôte continues | partiel |
| Catalogue | Métadonnées PostgreSQL | spark/serving.py | 22 objets recensés, lineage générique | partiel |
| Protection et RGPD | Lecteur SQL, pseudonymisation | docs/gouvernance.md | Droits analyst vérifiés, privilèges techniques à réduire | partiel |
| Tests | pytest et Actions | tests, .github/workflows/tests.yml | 4 rapides et 2 intégrés réussis, CI distante non lancée | partiel |
| Installation et démonstration | Scripts PowerShell | scripts/demo.ps1 | Étapes exécutées séparément, parcours automatisé complet à vérifier | partiel |
| Dossier académique | Rapport, fiche, soutenance, guide | docs, README.md | 18 pages et 15 diapositives, fiches individuelles à remplir | partiel |
| Rejeu CDC PaySim | Double envoi puis inférence et rapprochement | spark/replay_archive.py | paysim-flux.txt, 100 scores concordants et une alerte | conforme |
| Test complet toutes interfaces | Pipeline local et contrôles API | tests/interfaces.py | Batch PaySim jusqu’à Superset et CDC sur les deux sources, sans revue visuelle exhaustive | partiel |
