# Journal BankGuard AI
1. Audit Windows 11 Pro i5-11300H 8 threads, 16 461 148 Kio visibles, 3 084 148 libres, CPU 39 %, C libre 413,47 Gio. Python 3.11.8, Git 2.51, Java 21, Docker 29.6.1 Compose 5.2.0. WSL2 Ubuntu et docker-desktop initialement arrêtés. Desktop démarré, moteur Linux 8 166 531 072 octets partagé avec d'autres projets. 5432 occupé. Ports candidats 15000, 18088, 13000, 18080. Aucun arrêt des autres projets.

Ordre des validations
2. Import signé par empreinte, statistiques et échantillon.
3. Compose léger puis services optionnels.
4. Comparer lignes source, CDC et Kafka.
5. Vérifier intersection et union Delta.
6. Injecter des rejets et relire la quarantaine.
7. Rapprocher faits et agrégats.
8. Comparer les trois modèles par période.
9. Promouvoir et restaurer dans MLflow, vérifier les DAG.
10. Confronter les écrans aux requêtes.
11. Vérifier les droits et le catalogue.
12. Rejeu, reprise et mesures.
13. Rapprocher les preuves des exigences.

## Exécutions du 14 décembre 2026

| Phase | Exécution et observation | Suite |
|---|---|---|
| 1 | Audit ci-dessus. Schéma Lambda dans architecture.md. | Importer deux sources distinctes. |
| 2 | Archive publique, CRC, schéma, SHA-256, effectifs et statistiques dans paysim.json et test.json. Un verrou Windows a imposé une deuxième lecture. | Initialiser le réseau local. |
| 3 | Docker Desktop démarré. Permissions du volume Kafka corrigées, contrôles PostgreSQL, Kafka et Connect au vert. | Observer un événement CDC. |
| 4 | PostgreSQL, Debezium 3.0.8.Final, Kafka 3.9.0. Publication et lecture d’une enveloppe sans labels. | Construire les deux voies Delta. |
| 5 | Spark 4 et Delta 4. Répertoire temporaire ajouté et portée de la vue MERGE corrigée. Reprise des offsets. | Vérifier les rejets. |
| 6 | Contrôles sur les motifs Spark par GX. 41 messages dont 1 rejet et 20 répétitions. 6 362 620 lignes PaySim acceptées après correction de mémoire. | Contrôler les agrégats. |
| 7 | Tables décisionnelles, CUBE et ROLLUP construits pour test. Volumes horaires rapprochés dans pytest. | Entraîner sur les étapes 1 à 84. |
| 8 | Trois pipelines MLlib testés. Forêt retenue par PR-AUC. Résultats par période dans results.txt. | Vérifier la restauration. |
| 9 | Registre, promotion et retour 1 → 2 → 1. Airflow a chargé trois DAG. Le test du DAG de santé a obtenu HTTP 200 du worker. | Tester le DAG quotidien. |
| 10 | Grafana 14 panneaux et 6 règles. Pilote PostgreSQL ajouté à Superset. Cinq dashboards, requête API sur les faits vérifiée. | Comparer la lecture SQL. |
| 11 | Catalogue SQL, 22 entrées au premier passage et tests des droits en lecture. | Revoir les privilèges des services. |
| 12 | Quatre tests de contrat et un test intégré réussis. Voir execution.md. Le premier lot PaySim en mémoire a échoué. La reprise DISK_ONLY avec 2 Gio a écrit les variables Gold. | Vérifier les clés sur la population complète. |
| 13 | Fiche, rapport 18 pages, soutenance 15 diapositives, matrice et fiches sans attribution. | Actualiser la matrice à chaque preuve nouvelle. |

## Vérifications complémentaires

- Spark a relu la population PaySim depuis Delta. Le contrôle des clés, du volume, des labels et des variables a réussi. Voir paysim-gold.txt.
- Airflow a terminé les cinq tâches du DAG bankguard sur la source test, y compris le réentraînement et le contrôle du connecteur. Le mode dags test exécute les opérateurs. Il ne démontre pas une exécution planifiée sur plusieurs jours.
- Après redémarrage du connecteur, 100 événements supplémentaires ont été produits en 0,2002 s avec une consigne de 500/s. Le lot 2 a pris 65,29 s. Voir reprise.txt pour les 141 observations et les 1 200 faits inchangés.
- Les modèles PaySim ont été évalués sur l’intégralité des périodes de validation et de test, avec sous-échantillonnage déterministe des négatifs d’entraînement. La version 1 de BankGuard-paysim a été activée. Voir paysim-ml.txt et signal.txt.
- Les tests de lecture de Superset sur les faits test retrouvent 538 903 unités, 1 200 opérations, 88 suspicions et 71 labels. Les quatre cartes indicatrices sur chacune des trois premières pages portent le nombre de graphiques à 26 avant publication de l’archive.
- L’archive SQL a reçu les 6 362 620 scores et 8 054 alertes. Les noms de tables dupliqués dans le catalogue SQLite Superset ont nécessité des vues préfixées ps_. Après correction, l’API retrouve six tableaux, 35 graphiques, 18 datasets et les deux agrégats attendus. Tests test_live et test_archive réussis ensemble en 26,19 s.
- Le rejeu CDC de PaySim a produit 200 observations, 100 clés, 100 scores concordants avec l’archive et une alerte. Voir paysim-flux.txt. L’incident de rétention et la reprise sont consignés dans execution.md. Restent à éprouver les filtres dans l’interface, la charge soutenue et le parcours GitHub Actions.
- Après reprise du connecteur de test, les 141 observations ont été relues et une nouvelle écriture capturée. Total technique 283, dont 100 clés valides, 181 répétitions et deux observations du même rejet. Le fait reste à 1 200 opérations et 88 suspicions. Les deux slots utilisés sont actifs et le retard est revenu à zéro. Voir final.txt. Les quatre tests de contrat et les deux tests intégrés ont réussi ensemble en 30,73 secondes.
