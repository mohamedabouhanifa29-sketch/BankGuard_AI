# État de la livraison du 26 décembre 2026

Consulter [le contrôle de livraison](../02_soutenance/LIVRAISON.md) pour les modifications récentes, les commandes et les limites de vérification. Les sections suivantes conservent les constats historiques.

# Matrice EMSI du 14 décembre 2026

## Contrôle du 20 décembre 2026

Les 80 opérations Live ont un score v1 conforme au seuil de 0,85 et aucune étiquette de confirmation. Les 1 280 niveaux de risque correspondent aux bornes 0,20, 0,70 et 0,95. Les six rôles SQL ont réussi les essais de droits. Les dix valeurs secrètes actuelles recherchées sont absentes des 185 objets Git accessibles vérifiés. Ce contrôle ne couvre pas les anciens secrets inconnus.

## Complément local du 19 décembre 2026

| Critère | Vérification | Limite |
|---|---|---|
| Direct et déduplication | Deux lanceurs, ID métier UUID pour Live, conservation des clés en rejeu, contrôle de la somme et des doublons SQL | Le schéma serving cumule historique test et direct |
| Traçabilité ML | Deux alias actifs v1, scores MLlib, variables communes, seuil de revue Live et PaySim 0,85 | Le seuil historique test de 0,25 est conservé. Les événements Live sans étiquette ne servent pas à évaluer les performances |
| Observabilité | Sessions, API, requêtes, alertes en isolation et contrôles depuis Windows | Aucun destinataire externe validé |
| Reprise | Sauvegardes contrôlées et redémarrages avec les volumes existants | Les tests locaux ne démontrent pas la haute disponibilité |

Voir la [recette](../05_historique/recette.md), le [rapport de maintenance](../05_historique/MAINTENANCE_FINALE.md) et le [guide](../02_soutenance/GUIDE_UTILISATION.md). La matrice initiale ci-dessous décrit les preuves du 14 décembre.

Référence [cahier des charges Processus décisionnel BigData](https://docs.google.com/document/d/1ysRJHZCamnFjL7bNGs5LGCVaPHg318FA/edit). Les contrôles de recette figurent dans [les preuves](../04_preuves/recette-preuves.txt) et [le bilan](../05_historique/recette.md). Les premières mesures restent dans [l’audit](../05_historique/audit.md). « Observé » porte uniquement sur le périmètre exécuté. Un fichier présent ne démontre pas le fonctionnement d’un service.

| Exigence | État et preuve | Réserve |
|---|---|---|
| §1 Ingestion en flux | Observé sur la chaîne existante, connecteur actif et 100 scores reliés aux clés CDC puis à SQL | Paliers de 10 à 500/s depuis PostgreSQL, saturation observée à la consigne de 500/s |
| Delta et Great Expectations | Observé sur le flux, 383 messages, 2 rejets, 100 clés valides et 281 répétitions | GX valide les motifs agrégés après les contrôles Spark, pas chaque champ indépendamment |
| Analytics Spark SQL | Observé, cube et rollup recalculés sur test, agrégats PaySim vérifiés par test_archive | Totaux généraux et dimensions, pas toutes les cellules |
| MLlib et variables | Observé sur trois pipelines MLflow, six entrées autorisées et matrices vérifiées | Entraînement distant sur test, contrôle des artefacts PaySim existants |
| DAG Airflow et MLflow | Partiel, [historique](../05_historique/PROGRESS.md) des cinq tâches et métadonnées MLflow relues | Pas de cycle planifié observé ici, démarrage des interfaces et du flux hors DAG |
| Dashboard métier | Six rendus examinés et deux requêtes de synthèse exécutées | Filtre natif appliqué sur les six vues, export non testé |
| Monitoring temps réel | 14 requêtes Grafana sur 24 h, six règles présentes | Six déclenchements et retours à la normale en instance isolée |
| Catalogue, sécurité, RGPD | Partiel, 34 objets et droits SQL contrôlés, [gouvernance](gouvernance.md) | 34 filiations, six rôles testés, administration et archive encore privilégiées |
| §2 Accord préalable et sujet distinct | Non prouvé | Visa pédagogique et comparaison avec les autres groupes absents |
| Trinôme et rôles | Non prouvé, [modèle](../01_livrables/contributions.md) | Identités et travail individuel à confirmer par les auteurs |
| Proposition d’une page | PDF rendu, question, source synthétique, volume, accès, Lambda, indicateurs et rôles proposés | Remise et accord non attestés |
| Réalisme et volumétrie | 6 362 620 lignes recomptées, 8 213 fraudes | Simulateur, aucun essai multi-nœud |
| Batch, flux, faisabilité Compose | Deux chemins observés sur test et archive PaySim interrogée | Charge sur rejeu, plafond sur nouvelles clés inconnu |
| Question prédictive | Classement des transactions, F1 et PR-AUC mesurés | Pas de coût métier validé |
| §3 Lambda et rapprochement | 1 200 clés et 538 903 unités après rejeu, contrôles communs dans clean | Deux insertions de la même nouvelle clé en copie donnent un fait. Priorité au batch |
| Kappa | Sans objet | Lambda retenue pour conjuguer historique CSV et CDC |
| Bronze brut horodaté avec source | Partiel, conservation du message et du topic, ligne CSV préparée horodatée | Kafka ne conserve pas ici tous les en-têtes et la clé en Bronze. CSV enrichi et source générique csv |
| Silver typé, nettoyé et unique | Observé, deux rejets et déduplication par clé | Nouveaux rejets en DLQ, réémission possible après incident |
| Gold métier et consommateurs | Agrégats SQL, scores et chiffres Superset rapprochés | Mesures sur données synthétiques |
| Schéma, justification et limites | Rapport p. 5 et [architecture](architecture.md) | Coûts et limites décrits p. 18 |
| §4 Git, README, Compose, génération | Contrat local, génération temporaire et configuration Compose vérifiés | [Dépôt privé et CI](https://github.com/mohamedabouhanifa29-sketch/BankGuard_AI/actions/runs/49314055881) |
| Rapport de 15 à 20 pages | 18 pages rendues, problème, architecture, choix, ML, gouvernance, limites | Validation académique externe |
| Soutenance de 10 à 15 diapositives | 15 pages rendues | Présentation orale non attestée |
| Démonstration en direct | Partiel, [scénario](../../scripts/demo.ps1) et contrôles par segments | Démonstration automatisée GitHub et recette BI locale. Présentation orale non attestée |
| Fiches individuelles | Non vérifiées | Modèles sans attribution nominative |
