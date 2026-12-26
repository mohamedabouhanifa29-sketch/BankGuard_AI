# Comprendre BankGuard AI

L’objectif est de repérer des paiements qui méritent une vérification. Imaginez un client qui transfère presque tout son solde. La forêt évalue plusieurs caractéristiques à la fois. On peut décrire ces entrées et mesurer le score. On ne peut pas conclure que le transfert est frauduleux ou attribuer sa décision à un seul critère.

## Suivre une transaction de A à Z

1. Dans Simulation bancaire, lancez une activité mixte. Le générateur crée une clé live suivie d’un UUID compact. Il produit montants, soldes et heure UTC, sans étiquette de fraude.
2. PostgreSQL enregistre l’événement. Debezium lit le journal de réplication, puis Kafka Connect publie le changement sur transactions.raw.
3. Spark reprend depuis le checkpoint et lit un micro-lot. Une clé technique combine sujet, partition et offset. Bronze conserve ce qui est arrivé.
4. Spark vérifie identité, type, dates, montants, comptes et soldes. Great Expectations vérifie les motifs de rejet regroupés. Les anomalies vont en quarantaine. Les comptes sont pseudonymisés. Silver retient une ligne par clé métier.
5. La comparaison avec Silver batch écarte les clés déjà connues. Les transactions inédites alimentent Gold. Le calcul utilise les soldes avant opération et exclut les étiquettes et les identifiants du vecteur.
6. MLflow fournit la version active. Spark MLlib calcule la probabilité de la classe positive. Pour le direct, une valeur supérieure ou égale à 0,85 ouvre une alerte. La gravité utilise des bornes séparées.
7. Les agrégats impactés sont recalculés et publiés par clé. PostgreSQL alimente Superset et la console en parallèle. Le flux Kafka reçoit les scores et alertes. Les mesures d’offset, de durée et de latence sont publiées après le traitement.
8. Ouvrez la fiche du lot. Comparez émission, heure métier tronquée et prédiction. Les étapes sans mesure individuelle ne peuvent pas être chronométrées pour cette seule ligne.

## Deux parcours, une restitution

Le batch lit un CSV borné. Le streaming reçoit de nouveaux événements. Leur rapprochement par identifiant explique l’architecture Lambda. Le rejeu augmente le compteur Kafka mais doit préserver les faits, les montants et les alertes. L’archive PaySim reste dans un autre schéma. Les dates de 2000 représentent des pas simulés. Les montants n’ont pas de devise documentée.

## Questions à poser devant un chiffre

- De quelle population parle-t-on ? Sélectionnez la même source et la même période avant de comparer. Les totaux serving additionnent test et direct. Le tableau de bord principal les sépare.
- Quelle est la preuve ? Une insertion PostgreSQL ne prouve pas une prédiction. Le compteur Spark suit les offsets publiés, la console vérifie les scores par identifiant.
- Une alerte est-elle correcte ? Seules les données étiquetées permettent une évaluation supervisée. La revue locale ne modifie ni le modèle ni les faits.
- Quel délai annonce-t-on ? Le délai utilisateur inclut génération, attente du micro-lot, traitement et observation. Une mesure unique à chaud ne prédit pas le premier démarrage.

## Où lire le code

Le générateur est dans scripts/simulation.py, le CDC dans ingestion/cdc.py, les contrôles et le flux dans spark/main.py, les groupes impactés dans spark/incremental.py. Les variables sont définies dans spark/sql/features.sql. Le pipeline du modèle est dans ml/model.py. La console utilise console/api.py et console/main.tsx. Le diagnostic Windows et les pages Surveillance système et Pipeline Big Data permettent de relier chaque observation au service concerné.