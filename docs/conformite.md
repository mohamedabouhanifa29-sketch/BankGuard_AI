# Matrice EMSI du 14 décembre 2026

Référence [cahier des charges Processus décisionnel BigData](https://docs.google.com/document/d/1ysRJHZCamnFjL7bNGs5LGCVaPHg318FA/edit). Les contrôles de cette session figurent dans [les preuves](audit-preuves.txt) et [le bilan](audit.md). « Observé » porte uniquement sur le périmètre exécuté. Un fichier présent ne démontre pas le fonctionnement d’un service.

| Exigence | État et preuve | Réserve |
|---|---|---|
| §1 Ingestion en flux | Observé sur la chaîne existante, connecteur actif et 100 scores reliés aux clés CDC puis à SQL | Les essais chronométrés injectent directement dans Kafka |
| Delta et Great Expectations | Observé sur le flux, 383 messages, 2 rejets, 100 clés valides et 281 répétitions | GX valide les motifs agrégés après les contrôles Spark, pas chaque champ indépendamment |
| Analytics Spark SQL | Observé, cube et rollup recalculés sur test, agrégats PaySim vérifiés par test_archive | Totaux généraux et dimensions, pas toutes les cellules |
| MLlib et variables | Observé sur trois pipelines MLflow, six entrées autorisées et matrices vérifiées | Entraînement antérieur, seul le gagnant a utilisé le test |
| DAG Airflow et MLflow | Partiel, [historique](PROGRESS.md) des cinq tâches et métadonnées MLflow relues | Pas de cycle planifié observé ici, démarrage des interfaces et du flux hors DAG |
| Dashboard métier | Six rendus examinés et deux requêtes de synthèse exécutées | Filtres croisés et export non testés |
| Monitoring temps réel | 14 requêtes Grafana sur 24 h, six règles présentes | Dernier point parfois ancien, déclenchements non provoqués |
| Catalogue, sécurité, RGPD | Partiel, 34 objets et droits SQL contrôlés, [gouvernance](gouvernance.md) | Deux descriptions de filiation, superutilisateur technique, aucune certification |
| §2 Accord préalable et sujet distinct | Non prouvé | Visa pédagogique et comparaison avec les autres groupes absents |
| Trinôme et rôles | Non prouvé, [modèle](contributions.md) | Identités et travail individuel à confirmer par les auteurs |
| Proposition d’une page | PDF rendu, question, source synthétique, volume, accès, Lambda, indicateurs et rôles proposés | Remise et accord non attestés |
| Réalisme et volumétrie | 6 362 620 lignes recomptées, 8 213 fraudes | Simulateur, aucun essai multi-nœud |
| Batch, flux, faisabilité Compose | Deux chemins observés sur test et archive PaySim interrogée | Recalcul intégral sous charge non validé |
| Question prédictive | Classement des transactions, F1 et PR-AUC mesurés | Pas de coût métier validé |
| §3 Lambda et rapprochement | 1 200 clés et 538 903 unités après rejeu, contrôles communs dans clean | Les 100 clés sont déjà dans le lot. Un conflit de valeurs privilégie le lot |
| Kappa | Sans objet | Lambda retenue pour conjuguer historique CSV et CDC |
| Bronze brut horodaté avec source | Partiel, conservation du message et du topic, ligne CSV préparée horodatée | Kafka ne conserve pas ici tous les en-têtes et la clé en Bronze. CSV enrichi et source générique csv |
| Silver typé, nettoyé et unique | Observé, deux rejets et déduplication par clé | Rejets renvoyés en DLQ au recalcul |
| Gold métier et consommateurs | Agrégats SQL, scores et chiffres Superset rapprochés | Mesures sur données synthétiques |
| Schéma, justification et limites | Rapport p. 5 et [architecture](architecture.md) | Coût du recalcul décrit p. 18 |
| §4 Git, README, Compose, génération | Contrat local, génération temporaire et configuration Compose vérifiés | Aucun dépôt distant configuré |
| Rapport de 15 à 20 pages | 18 pages rendues, problème, architecture, choix, ML, gouvernance, limites | Validation académique externe |
| Soutenance de 10 à 15 diapositives | 15 pages rendues | Présentation orale non attestée |
| Démonstration en direct | Partiel, [scénario](../scripts/demo.ps1) et contrôles par segments | Pas de soutenance en direct ni de démarrage vierge complet |
| Fiches individuelles | Non vérifiées | Modèles sans attribution nominative |
