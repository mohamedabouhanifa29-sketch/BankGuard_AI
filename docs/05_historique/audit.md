# Audit technique BankGuard AI · 14 décembre 2026

Le flux fonctionne sur le jeu de développement. Sa durée dépasse encore la cadence configurée. Les tests PaySim portent sur les données et modèles déjà traités. Voir [matrice EMSI](../03_technique/conformite.md), [extraits d’exécution](../04_preuves/audit-preuves.txt) et [détail ML](../04_preuves/paysim-ml.txt).

## Mesures

Référence Git 2797cbe, Spark local à deux threads, Docker Desktop, PostgreSQL bgaudit initialisé depuis le schéma serving. Copies distinctes du lac test, nouveaux checkpoints, sorties audit.* et même alias MLflow. Les cinq premières paires SQL du fichier de preuves sont historiques. Durées de traitement de 65,28 à 146,87 s, âge du plus ancien événement de 129,51 à 506,52 s. Les lignes « processed » incluent aussi le retour de l’écriture des métriques.

| Essai | Avant | Après | Interprétation |
|---|---:|---:|---|
| Relecture de 383 offsets sur Bronze existant | 101,82 s | 96,13 s | Traitement −5,6 %. Les horodatages vieux de trois heures rendent la latence incomparable |
| Réémission des mêmes 383 corps sur topics neufs | 99,02 s | 76,34 s | Traitement −22,9 % |
| Maximum depuis la production Kafka de ce second essai | 104,25 s | 81,11 s | −22,2 %. Exclut la source CDC, le lancement de la JVM avant émission et le rendu BI |

Une mesure par version et par cas. Mode availableNow, premier micro-lot, Bronze flux initialement absent dans le second cas. Charge du poste variable, contrôles d’archive concurrents pendant une partie de la référence. Aucun percentile fiable. Un essai intermédiaire exclu a échoué à l’import de pandas à cause du nom six.py d’un utilitaire local. Après renommage, reprise du lot sans supprimer Bronze, 75,73 s de traitement. Les scripts locaux de mesure et les captures restent dans .local. Les copies et checkpoints d’audit sont distincts des volumes logiques test et paysim.

Le chronométrage optimisé du second cas donne 8,82 s jusqu’à Bronze, 37,26 s supplémentaires jusqu’aux variables Gold et 30,26 s pour le reste. Le code relit Bronze, classe toutes les clés, refait les projections, les scores et six agrégats, puis republie douze tables. Les 30 s du déclencheur ne constituent pas un plafond. Les mesures ne séparent pas les coûts CPU et disque.

Modifications appliquées dans spark/main.py, spark/serving.py et ml/model.py

- Mise en cache des événements et messages, une agrégation des bornes, une partition de sortie Delta sur test et cache partagé des faits.
- Chargement MLflow mémorisé par identifiant de run avec contrôle de l’alias et de l’empreinte. Gain à chaud non mesuré.
- Sur test de petite taille, insertion groupée si les colonnes correspondent et si chaque table tient dans la limite de 20 000 lignes. Sinon JDBC. Préparation avant les verrous exclusifs, publication SQL transactionnelle. Export PaySim conservé.
- Le remplacement complet reste coûteux. Priorité aux fenêtres modifiées et aux écritures différentielles avec comparaison au recalcul complet. Les sorties Kafka restent au moins une fois, y compris les rejets historiques.

## MLlib

| Population | Modèle | Seuil | Précision | Rappel | F1 | PR-AUC | ROC-AUC | VP / VN / FP / FN |
|---|---|---:|---:|---:|---:|---:|---:|---|
| Validation | Régression logistique | 0,99 | 0,02523 | 0,08865 | 0,03928 | 0,01212 | 0,94598 | 50 / 977920 / 1932 / 514 |
| Validation | Forêt aléatoire | 0,85 | 0,99640 | 0,98227 | 0,98929 | 0,99898 | 0,9999993 | 554 / 979850 / 2 / 10 |
| Validation | GBT | 0,85 | 0,91857 | 1 | 0,95756 | 0,98585 | 0,9999917 | 564 / 979802 / 50 / 0 |
| Test | Forêt aléatoire | 0,85 | 0,99975 | 0,98253 | 0,99106 | 0,99934 | 0,9999966 | 3936 / 914610 / 1 / 70 |

La forêt maximise la PR-AUC de validation puis le F1. Le seuil maximise le F1 sur cette même validation. GBT récupère dix fraudes supplémentaires au prix de 48 fausses alertes de plus. Le choix dépendrait des coûts de revue et de fraude en exploitation. Les deux perdants ne disposent pas de scores sur le test réservé.

Recomptage du CSV, contrôle des matrices SQL, des paramètres et métadonnées des quatre étapes de chaque pipeline MLflow. Jusqu’à 323, 3 643 positifs et 4 459 944 négatifs dont 89 166 retenus. De 324 à 378, 980 416 lignes. Après 378, 918 617 lignes dont 4 006 positives. Les effectifs correspondent aux deux périodes entières. Pas de comparaison identifiant par identifiant des jeux internes historiques. Aucun réentraînement ni changement d’alias.

Aucune fuite directe identifiée. Les variables utilisent montant, soldes antérieurs, ratio, heure et type encodé. L’ajustement se fait sur trainset. Les cibles et les soldes postérieurs sont exclus. La disponibilité préalable des soldes en production reste à prouver. La prévalence passe de 0,129 % au global à 0,436 % en test. Le rapport historique [signal](../04_preuves/signal.txt) documente la quasi-identité entre montant et solde des fraudes. Une validation externe et une ablation du ratio et des soldes sont nécessaires pour extrapoler.

## Exploitation et gouvernance

Après redémarrage de stream et connect, commits 0 à 4, offset 383, retard nul, 1 200 clés distinctes, 538 903 unités et 88 alertes. Deux tests live réussis en 2,42 s après reprise. Pas de panne en plein commit SQL. Le test tests/charge/load_kafka.py envoie sur un topic isolé 30 000 copies de 1 008 octets à 100/s en 300 s puis contrôle contenu et ordre. Ce test ne sollicite ni Spark ni la base.

Contrôle visuel des captures locales sup1.png à sup6.png. Synthèse à 1 200 opérations, fraudes à 71 étiquettes, transactions à 120 heures, tableau des modèles et versions, qualité à 2 rejets, archive à 6 362 620 faits et 8 054 alertes. La sixième vue encore en chargement à 8,5 s a été revue après 60 s. Tables larges avec défilement. Les API retrouvent 35 graphiques et 18 datasets. Les premières lignes des preuves donnent numéro, titre, nombre de points, dernière date Unix en ms et valeur pour les 14 requêtes Grafana sur 24 h. Quatre points d’erreur Spark historiques. La fenêtre par défaut de trois heures peut en masquer.

Le catalogue couvre 22 objets test et 12 PaySim avec deux filiations génériques. Le rôle analyst lit les faits, sans UPDATE ni SELECT sur les événements bruts. Les deux pseudonymes ont le format SHA-256 sur les 1 200 faits. Le secret BI sert aussi à pseudonymiser, les services techniques emploient postgres et plusieurs services partagent le secret administrateur. Séparer comptes et secrets avec migration contrôlée avant rotation. Limiter le montage du dépôt dans les conteneurs, documenter la purge des historiques et vérifier la filiation par objet. Aucune attestation RGPD.

## Reproduction des contrôles locaux

Depuis la racine, avec la stack existante et les archives accessibles

~~~powershell
python -m pytest tests/test_contract.py -q
docker exec -e INTEGRATION=1 -e ARCHIVE_TEST=1 bankguard-monitor-1 python -m pytest -p no:cacheprovider tests/test_live.py tests/test_archive.py -q
python tests/interfaces/interfaces.py grafana superset paysim
docker exec bankguard-monitor-1 python -u tests/charge/load_kafka.py
~~~

Sept tests rapides et quatre tests Docker réussis. Le scénario historique test_scenarios.py ajoute des messages et n’a pas été lancé sur les données conservées. Workflow local contrôlé avec actionlint 1.7.7 et Compose. Permissions GitHub réduites à la lecture du contenu. Gitleaks 8.24.2 n’a signalé aucun secret dans le commit historique. Aucun push ni exécution distante. Les sauvegardes, journaux et photos d’écran locaux restent exclus de Git.
