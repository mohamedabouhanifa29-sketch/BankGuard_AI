# BankGuard AI

Projet EMSI de cinquième année, IA et Data. Démonstrateur local de détection de fraude synthétique. Chaque score sert à prioriser une revue humaine. Aucun blocage bancaire.

[Architecture](docs/architecture.md) · [Journal](docs/PROGRESS.md) · [Résultats](docs/results.txt) · [Matrice](docs/conformite.md) · [Rapport](docs/Rapport.pdf) · [Soutenance](docs/Soutenance.pdf)

## Résultats de la session locale

[PaySim Gold](docs/paysim-gold.txt) contient 6 362 620 identifiants distincts. [Superset](docs/interfaces.txt) retrouve 8 054 alertes et 8 213 fraudes étiquetées sur toutes les périodes. [Le rejeu CDC PaySim](docs/paysim-flux.txt) a donné 100 scores concordants pour 200 événements. Le [contrôle de reprise](docs/final.txt) concerne la population de développement distincte. Les mesures de mémoire et de CPU sont un [instantané Docker](docs/ressources.txt).

Avec les services lancés, consulter [la synthèse](http://localhost:18088/superset/dashboard/bankguard-1/), [l’archive PaySim](http://localhost:18088/superset/dashboard/bankguard-6/), [les modèles](http://localhost:15000), [les DAG](http://localhost:18080) et [les métriques](http://localhost:13000/d/bankguard). Les chiffres de classification sur PaySim sont fortement liés au mécanisme du simulateur. Les micro-lots observés ont nécessité 65 à 113 secondes sur le jeu de développement.

## Démarrage Windows 11

Depuis la racine, utiliser Python 3.11, Git et Docker Desktop en mode Linux WSL2. Les ports 15000, 13000, 18088 et 18080 doivent être disponibles si les interfaces correspondantes sont lancées. Les services internes n’utilisent aucun port hôte. Les premières installations nécessitent Internet et plusieurs Gio libres.

```powershell
python -m pip install pytest==8.4.1 requests==2.32.5
./scripts/setup.ps1
./scripts/start.ps1
./scripts/train.ps1 -Promote
./scripts/status.ps1
```

Le premier script génère .env uniquement s’il manque et prépare le jeu test. Conserver .env avec les volumes correspondants. Les mots de passe sont fixés lors de l’initialisation des bases. start construit l’image, démarre la pile légère et configure le connecteur. train arrête le flux pour éviter des écritures concurrentes. Sans -Promote, le candidat attend une validation. Examiner MLflow avant toute promotion hors essai local.

## Démonstration guidée

Pour enchaîner directement installation, apprentissage, publication, simulation, redémarrage du connecteur et rejeu, utiliser à la place des étapes précédentes les commandes suivantes.

```powershell
./scripts/demo.ps1 -Rate 10 -Limit 100
./scripts/test.ps1 -Integration
docker compose up -d superset
python tests/interfaces.py grafana superset
```

L’option -Full ajoute les services permanents, dont Airflow et le consommateur. Sur ce PC, préférer une démonstration par étapes et surveiller la mémoire avec status. Les téléchargements initiaux peuvent durer plusieurs minutes. Attendre la fin de l’initialisation des interfaces avant le test HTTP. Seul le profil test est compatible avec les assertions numériques de test_live.py.

1. Comparer les empreintes et les lignes dans data/ready/test.json et docs/test.json.
2. Observer les étapes Delta, les groupes contrôlés par GX et les bornes temporelles dans les journaux de la commande.
3. Dans [MLflow](http://localhost:15000), ouvrir BankGuard-test et comparer les trois exécutions de validation. Dans Models, vérifier les alias du registre.
4. Contrôler les offsets des quatre topics avec status. Pour observer un message, exécuter la première commande ci-dessous.
5. Dans PostgreSQL, comparer les volumes avant et après rejeu. L’exemple sur le jeu test doit garder 1 200 clés, 538 903 unités et 71 labels. Les alertes dépendent du modèle actif.
6. Dans [Superset](http://localhost:18088), consulter les cinq tableaux BankGuard et vérifier les données contre les requêtes SQL. Dans [Grafana](http://localhost:13000/d/bankguard), surveiller retard et durée. Les interfaces utilisent admin et ADMIN_PASSWORD dans .env, sauf MLflow qui est local sans authentification.
7. Pour le mode permanent, lancer le profil live après promotion, puis rejouer un intervalle. Ne pas lancer simultanément once et stream sur le même checkpoint. Les topics scored et alerts ont une livraison au moins une fois.

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic transactions.scored --from-beginning --max-messages 1
docker compose exec -T db psql -U postgres -c "select count(*), count(distinct transaction_id),sum(amount),sum(prediction),sum(confirmed) from serving.fact_transactions"
docker compose exec -T db psql -U postgres -c "select * from serving.gold_data_quality_metrics"
docker compose exec -T db psql -U postgres -c "select name,description,columns_json from serving.catalog"
docker compose up -d stream
docker compose run --rm job ingestion/cdc.py 100 20 0
docker compose logs -f stream
```

Les trois arguments du simulateur sont le débit cible, le nombre de lignes et le décalage initial. Les essais à 10, 100 et 500 concernent la production. Le délai observé de traitement est bien supérieur à une seconde. Le niveau CRITICAL démarre à 0,95, HIGH à 0,70 et MEDIUM à 0,20. Ces bandes configurables dans .env facilitent le tri de revue. Le seuil binaire est optimisé séparément par F1. Les scores pondérés ne sont pas calibrés.

## PaySim

[PaySim sur Kaggle](https://www.kaggle.com/datasets/ealaxi/paysim1), ealaxi, simulateur de López-Rojas et collaborateurs. Licence annoncée par les métadonnées Kaggle [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/). L’import ajoute la clé, puis Delta normalise et pseudonymise les comptes. Conserver l’attribution et les conditions de partage des données adaptées. Le fichier de test est généré indépendamment.

```powershell
./scripts/download-data.ps1
# Alternative avec CSV local
./scripts/download-data.ps1 -Csv C:\chemin\PaySim.csv
docker compose run --rm -e SOURCE=paysim -e "PYSPARK_SUBMIT_ARGS=--driver-memory 2048m pyspark-shell" job spark/main.py batch
```

Le dernier appel isole le lakehouse par source. Pour une pile PaySim complète, préparer une copie du dépôt sans .env, modifier le nom du projet Compose via COMPOSE_PROJECT_NAME, mettre SOURCE=paysim dans son .env après setup et importer les données. Arrêter la première pile pour libérer les ports. Les topics, le catalogue et la projection SQL servent une seule source à la fois. Ne pas mélanger les essais dans le même broker. Une horloge conventionnelle commence le 1er janvier 2000 UTC, sans correspondance calendaire bancaire.

## Exploitation

Pour reproduire l’expérience locale sur PaySim après chargement, arrêter le flux et les tâches Airflow pour libérer la mémoire. Exécuter `./scripts/paysim.ps1 -SkipBatch -NegativeFraction 0.02` si les tables Gold ont déjà été vérifiées. Omettre -SkipBatch pour reconstruire le lot ou utiliser -Resume si Bronze est complet. Sans fraction explicite, toutes les observations d’apprentissage sont retenues. Avec 0,02, une sélection par hachage stable garde environ 2 % des négatifs et tous les positifs du premier segment. Les deux derniers segments conservent toutes les lignes. Le registre BankGuard-paysim est séparé de BankGuard-test. Le script ne promeut aucun candidat. La projection du fait reste celle du dernier service publié.

Les commandes suivantes contrôlent les interfaces et les scénarios. La campagne RUN_SCENARIO ajoute des événements de test et redémarre le connecteur. La lancer uniquement dans la pile de développement avec le consommateur permanent arrêté.

```powershell
python tests/interfaces.py grafana superset
$env:RUN_SCENARIO='1'
python -m pytest tests/test_scenarios.py -q
Remove-Item Env:RUN_SCENARIO
```

```powershell
docker compose stop stream
docker compose run --rm job spark/main.py counts
docker compose run --rm job spark/main.py promote
docker compose run --rm job spark/main.py serve
# Si une version précédente existe
docker compose run --rm job spark/main.py rollback
docker compose run --rm job spark/main.py serve
docker compose up -d worker airflow
./scripts/stop.ps1
```

L’interface [Airflow](http://localhost:18080) expose bankguard, bankguard_health et bankguard_release. Le DAG quotidien suppose un premier modèle actif. Les DAG sont initialement en pause. Le worker autorise uniquement une liste fixe de tâches. Consulter docker compose logs worker pour les logs Spark. Suspendre le flux pendant une reconstruction. Les données restent sur les volumes après arrêt. Une erreur de création de slot ou un décalage hors rétention nécessite d’examiner les journaux et de réconcilier avec la source avant toute réinitialisation.

## Structure et références

### Rejeu PaySim dans la pile de démonstration

Après la publication de l’archive et avec sa version de modèle active, lancer `./scripts/replay-paysim.ps1 -Rate 100 -Limit 100`. Un second connecteur, une publication dédiée, la table public.paysim_events et les topics paysim.* empêchent toute confusion avec le flux de test. Les deux envois utilisent les mêmes clés et des UUID différents. Spark Structured Streaming consomme les événements disponibles, applique les contrôles communs et recalcule les scores. Cette vérification compare les montants, versions, prédictions et scores aux faits déjà publiés. Le rapprochement échoue en cas de divergence. Les faits de l’archive restent en lecture seule. Ne pas lancer deux consommateurs sur le checkpoint de cette vérification.

Pour examiner le modèle PaySim, consulter [la comparaison](docs/paysim-ml.txt) et [le diagnostic du signal](docs/signal.txt). Ce dernier fichier donne par période et label le nombre de lignes, le nombre de montants égaux au solde initial à moins de 0,005 unité et le nombre de rapports proches de 1 à moins de 0,001. Reproduction par `python scripts/audit_signal.py`. DuckDB sert uniquement à cette contre-vérification indépendante du CSV.

Après examen du candidat PaySim et en présence de la pile test déjà initialisée, `./scripts/archive.ps1` active le candidat PaySim, calcule les scores et les agrégats, publie la copie analytique dans le schéma paysim et configure une sixième page Superset. Cette copie est distincte des faits de démonstration dans serving. L’archivage est un traitement lourd, à lancer sans flux permanent concurrent. Arrêter temporairement Airflow et worker après vérification des DAG actifs. Une fois la publication effectuée, comparer les deux populations avec `python tests/interfaces.py grafana superset paysim`.

Les transformations des deux chemins sont regroupées dans spark/main.py et les modèles dans ml/model.py pour éviter la divergence. Les tables, checkpoints et quarantaines se trouvent dans le volume lake sous /lake/test ou /lake/paysim. Les dépendances Java sont vérifiées au build. Les scripts de publication PDF utilisent ReportLab et PyMuPDF sous Windows.

Références de mise en œuvre : [compatibilité Delta](https://docs.delta.io/releases/), [Spark Kafka](https://spark.apache.org/docs/4.0.0/streaming/structured-streaming-kafka-integration.html), [PostgreSQL Debezium](https://debezium.io/documentation/reference/stable/connectors/postgresql.html), [MLflow Registry](https://mlflow.org/docs/latest/ml/model-registry/), [Airflow Compose](https://airflow.apache.org/docs/apache-airflow/2.10.5/howto/docker-compose/index.html), [Superset](https://superset.apache.org/docs/installation/docker-compose/), [Grafana](https://grafana.com/docs/grafana/latest/administration/provisioning/).

Voir aussi [dictionnaire et gouvernance](docs/gouvernance.md), [proposition](docs/Proposition.pdf) et [contributions](docs/contributions.md).

## Audit du 14 décembre 2026

[Bilan technique](docs/audit.md) · [Preuves](docs/audit-preuves.txt) · [Exigences EMSI](docs/conformite.md)

## Recette incrémentale

[Mesures, limites et commandes de démonstration](docs/recette.md) · [Preuves](docs/recette-preuves.txt) · [Matrice EMSI](docs/conformite.md)
