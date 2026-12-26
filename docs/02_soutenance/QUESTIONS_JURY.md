# Questions du jury

## Architecture et ingestion

1. **Quel problème résolvez-vous ?** Prioriser les paiements à examiner parmi un grand nombre d’opérations.
2. **Pourquoi des données synthétiques ?** Elles permettent une expérience reproductible sans exposer les données réelles d’une banque.
3. **Pourquoi le Big Data ?** Les analyses balaient plusieurs millions de lignes et doivent coexister avec des écritures continues.
4. **Pourquoi Lambda ?** Le batch construit la référence. Le flux apporte les changements récents. Le rapprochement évite les doubles comptes.
5. **Quel est le rôle du simulateur ?** Générer des événements avec soldes cohérents et clés uniques, sans décider de la classe.
6. **Qu’est-ce que le CDC ?** La capture des changements validés dans une base source.
7. **Comment travaille Debezium ?** Il consomme les changements du journal PostgreSQL par réplication logique.
8. **À quoi sert un slot ?** Il conserve la position de lecture du consommateur de réplication. Un slot inactif peut retenir du journal.
9. **Pourquoi Kafka Connect ?** Il héberge le connecteur, gère ses tâches et expose leur état.
10. **Pourquoi conserver Kafka entre la base et Spark ?** Il découple la production de la vitesse du calcul et permet la reprise.
11. **Que mesure un offset ?** Une position dans une partition. Ici, la mesure du flux brut porte sur la partition zéro.
12. **Comment calculez-vous le retard ?** Fin de la partition moins position publiée après traitement. Le collecteur échantillonne ces valeurs.

## Traitement et qualité

13. **Quelle différence entre événement et transaction ?** Un événement est une arrivée technique. Plusieurs arrivées peuvent concerner la même opération métier.
14. **Quelle clé identifie Bronze ?** La combinaison du sujet Kafka, de la partition et de l’offset pour le flux.
15. **Quelle clé évite de compter deux fois une opération ?** transaction_id. Une clé Live est un UUID préfixé. Une clé initiale dépend du fichier et de la position.
16. **Pourquoi un checkpoint ?** Pour reprendre la lecture du flux avec son état de progression.
17. **Pourquoi un micro-lot peut-il dépasser cinq secondes ?** Cinq secondes définissent la cadence demandée. Le calcul, les écritures et les files d’attente déterminent la durée réelle.
18. **Que garantit Delta Lake ?** Un journal transactionnel pour chaque table. Il n’existe pas ici de transaction distribuée unique entre Delta, Kafka et PostgreSQL.
19. **Pourquoi MERGE ?** Appliquer les modifications par clé de façon rejouable, y compris après une interruption.
20. **Que fait Silver ?** Conversion de types, contrôles, pseudonymisation et sélection d’un gagnant par clé.
21. **Que vérifie Great Expectations ?** Une attente sur les motifs regroupés par Spark exige un motif vide. Les lignes invalides sont isolées.
22. **Comment traitez-vous les valeurs manquantes ?** Les règles vérifient les champs indispensables. Les étiquettes sont volontairement absentes en direct.
23. **Comment calculez-vous les doublons du flux ?** Total Bronze moins valides uniques et rejets.
24. **Pourquoi pseudonymiser les comptes ?** Permettre les regroupements sans afficher les identifiants bruts. Cette technique ne garantit pas l’anonymat.
25. **Que contient Gold ?** Faits, variables ML, prédictions, alertes et agrégats utilisables par les outils analytiques.
26. **Pourquoi recalculer les groupes touchés ?** Pour limiter le travail tout en publiant des valeurs absolues stables en cas de reprise.
27. **CUBE et ROLLUP, quelle différence ?** CUBE couvre les combinaisons des dimensions. ROLLUP suit leur hiérarchie. Il faut éviter de sommer les sous-totaux avec les détails.
28. **Comment contrôlez-vous la cohérence ?** tests/donnees/compare_gold.py compare six vues agrégées à des calculs SQL indépendants dans les deux sens.

## Apprentissage

29. **Pourquoi un découpage temporel ?** Évaluer le modèle sur des pas ultérieurs réduit les fuites liées à une répartition aléatoire du temps.
30. **Les parts valent-elles exactement 70/15/15 ?** Les quantiles définissent des limites de pas. Les égalités et l’échantillonnage des négatifs modifient les effectifs.
31. **Pourquoi pondérer les positifs ?** Les fraudes sont rares. Leur donner davantage de poids réduit la domination des négatifs.
32. **Quels modèles comparez-vous ?** Régression logistique, forêt aléatoire et arbres de gradient boosting.
33. **Comment fonctionne la forêt ?** Plusieurs arbres produisent des estimations combinées pour réduire la dépendance à un arbre isolé.
34. **Comment représentez-vous le type ?** StringIndexer attribue un indice et OneHotEncoder produit un vecteur indicateur.
35. **Pourquoi exclure les soldes après paiement ?** Ces informations pourraient introduire une fuite en révélant des conséquences de l’opération.
36. **Comment est calculé le ratio ?** Montant divisé par le solde initial de l’émetteur augmenté de un.
37. **Comment est choisi le meilleur candidat ?** Le code classe les résultats de validation selon PR-AUC puis F1. Le test final reste distinct.
38. **Pourquoi le seuil Live diffère-t-il du test initial ?** Le direct applique la règle opérationnelle de 0,85 après inférence. Les faits de test conservent le seuil enregistré pour leur modèle.
39. **Une opération à risque élevé est-elle toujours signalée ?** Non. Les bornes de gravité et le seuil de décision ont des fonctions différentes.
40. **Qu’est-ce qu’un faux positif ?** Une alerte sur une transaction réellement normale. Sa détermination nécessite une vérité terrain ou une revue explicite.
41. **Précision ou rappel ?** La précision vaut VP / (VP + FP). Le rappel vaut VP / (VP + FN).
42. **Pourquoi utiliser F1 ?** La moyenne harmonique pénalise une précision ou un rappel très faible.
43. **Pourquoi PR-AUC ?** Elle résume le compromis précision-rappel quand les positifs sont rares.
44. **Que signifie ROC-AUC ?** Elle mesure la capacité du score à classer un positif au-dessus d’un négatif.
45. **Un score de 0,9 garantit-il 90 % de fraude réelle ?** Non. La calibration sur une population bancaire réelle n’est pas démontrée.
46. **Peut-on expliquer une décision par la variable la plus importante ?** Une importance globale ne donne pas la contribution locale de cette variable.
47. **À quoi sert MLflow ?** Il lie les expériences, les paramètres, les artefacts et les versions enregistrées aux alias utilisés en production locale.

## Exploitation

48. **Pourquoi PostgreSQL analytique ?** Les dashboards peuvent interroger les faits publiés sans démarrer une session Spark à chaque clic.
49. **Pourquoi deux outils de visualisation ?** Superset explore les données métier. Grafana suit les mesures opérationnelles et les règles d’alerte.
50. **Quel est le rôle d’Airflow ?** Orchestrer les tâches planifiées et conserver leur historique. Le flux permanent a son propre service.
51. **Pourquoi SSE ?** Le serveur peut transmettre régulièrement les mesures au navigateur. Les actions restent des requêtes POST contrôlées.
52. **Comment protégez-vous les actions ?** Session locale validée par Grafana, cookie HTTP seul, contrôle d’origine, validation des entrées et verrou PostgreSQL.
53. **Comment évitez-vous de charger PaySim dans le navigateur ?** Agrégats groupés côté serveur, liste paginée et export borné.
54. **Pourquoi le temps à froid est-il différent ?** Initialisation JVM, métadonnées Delta, chargement du modèle et préparation des premières exécutions.
55. **Quel est le risque d’un service simplement marqué Up ?** Son processus peut fonctionner sans pouvoir lire sa base ou traiter des requêtes. Des contrôles applicatifs complètent Docker.
56. **Que manque-t-il pour une banque réelle ?** Validation sur données représentatives, surveillance de dérive, gouvernance des accès, audit des décisions, haute disponibilité et tests de charge distribués.