# Utiliser BankGuard AI sous Windows 11

## Démarrer sur le poste préparé

Double-cliquez sur **Demarrer_BankGuard.bat** à la racine du projet. Laissez la fenêtre ouverte. Le programme attend Docker Desktop en mode Linux, prépare la console avec Node.js si nécessaire, démarre les onze services et contrôle les connexions. La [console principale](http://127.0.0.1:3001) s’ouvre dans le navigateur par défaut. Utilisez le mot de passe administrateur Grafana. Les autres outils restent accessibles dans Surveillance système.

Dans Simulation bancaire, choisissez de 1 à 1 200 transactions et de 1 à 500 opérations par seconde. Démarrer crée des clés inédites. Arrêter interrompt les nouvelles émissions et laisse les écritures validées terminer leur parcours. Rejouer reprend les premières clés du jeu initial. Les simulations lancées hors navigateur n’ont pas de session web. Elles restent visibles parmi les transactions.

Les heures sont en UTC. La page Transactions montre l’émission exacte lorsqu’elle a été conservée par la console et sinon l’heure métier. Le fichier CSV contient les 500 premières lignes selon les filtres et le tri. La revue humaine est distincte du score et du jeu d’entraînement. La session de connexion expire au bout de huit heures ou au redémarrage de la console.

Ce poste utilise Python 3.11 avec requests, les images Docker déjà construites, les volumes du projet et le fichier caché `.env`. Conservez-les ensemble. Les scripts de formation initiale et de promotion ne sont pas nécessaires.

| Interface | Accès local | À consulter |
|---|---|---|
| [Superset](http://127.0.0.1:18088/superset/dashboard/bankguard-1/) | admin | Synthèse, Fraudes, Transactions, Apprentissage, Qualité, PaySim historique |
| [Grafana](http://127.0.0.1:13000/d/bankguard) | admin | Débit Kafka, retard, durée Spark, services et erreurs |
| [Airflow](http://127.0.0.1:18080/) | admin | Historique des DAG. Évitez de déclencher un entraînement pendant la démonstration |
| [MLflow](http://127.0.0.1:15000/) | accès local direct | Models → BankGuard-test → alias active → version 1. Le registre PaySim est séparé |

Ouvrez `.env` localement avec le Bloc-notes, hors partage d’écran. Copiez uniquement la valeur de `ADMIN_PASSWORD` après le signe égal. Ne partagez ni ce fichier ni les sauvegardes. `BG_GRAFANA_PASSWORD` sert à lire PostgreSQL. `METRICS_ROLE` désigne le rôle SQL. Changer le fichier seul ne change pas un compte déjà enregistré.

## Démonstration devant le professeur

Suivez en priorité la [démonstration par navigateur](DEMONSTRATION_PROFESSEUR.md). Les étapes suivantes décrivent la solution de secours avec les lanceurs Windows.

1. Connectez-vous avant le partage d’écran. Notez le nombre d’opérations et le montant dans Synthèse, sans filtre. Montrez les 6 362 620 faits de l’archive dans le sixième tableau.
2. Ouvrez Grafana sur les 15 dernières minutes. Lancez **Simulation_Live.bat**. Validez deux fois Entrée pour 20 opérations à 10 par seconde. Plages admises de 1 à 10 000 opérations et de 1 à 500 par seconde. Le débit choisi concerne les insertions.
3. Suivez les événements et le retard. Le collecteur échantillonne environ toutes les 15 secondes. Un petit envoi peut n’occuper qu’un point. Les calculs Spark et Delta peuvent prendre plusieurs minutes. Attendez le bilan, puis actualisez les tableaux. Si besoin, forcez le rafraîchissement dans le menu Superset.
4. Comparez les compteurs, les volumes et le taux suspect. Dans Fraudes, consultez les scores individuels et les alertes. Cherchez les identifiants `live-`. Pour le direct et PaySim, une probabilité d’au moins 0,85 déclenche une revue. Une alerte reste une prédiction, sans vérité terrain pour le direct. Les 1 200 lignes test conservent le seuil historique de 0,25. Aucun nombre d’alertes n’est garanti.
5. Montrez le modèle dans MLflow et l’absence de changement du total PaySim. Lancez **Replay_Test.bat** avec 20 et 10. Jusqu’à 1 200 clés historiques sont disponibles. Les événements Kafka augmentent, les faits, le volume et les alertes restent stables.
6. Attendez la fin des traitements et le retour du retard à zéro avant de double-cliquer sur **Arreter_BankGuard.bat**. Les volumes et Docker Desktop restent en place.

## Dépannage

Le message « collecte en cours » indique que la dernière mesure Kafka ne couvre pas encore tout l’envoi. Le bilan indique la durée du dernier micro-lot et la latence de son événement le plus ancien. Un envoi peut être réparti sur plusieurs micro-lots. La durée totale comprend aussi l’émission et l’attente des mesures.

Si « Arrêt forcé détecté » apparaît, notez le service indiqué. Redémarrez avec le lanceur, puis vérifiez dans le diagnostic le retour des deux slots actifs et du retard à zéro avant de renvoyer des transactions. Le slot historique nommé simplement bankguard est inutilisé.

- Lancez **Diagnostic_BankGuard.bat**. Consultez `.local/diagnostic.txt` pour les ports, les ressources, les erreurs récentes et les indicateurs horodatés. Les erreurs anciennes peuvent concerner un démarrage déjà terminé.
- Après plusieurs échecs Grafana, arrêtez les essais, attendez la fin du blocage et vérifiez le remplissage automatique. Utilisez toujours 127.0.0.1. Essayez une fenêtre privée si une ancienne session persiste.
- Si Superset démarre encore, attendez la fin du contrôle avant d’ouvrir les six pages. Les filtres s’appliquent aux graphiques dont les colonnes sont compatibles. Les dates de 2000 représentent les pas historiques du simulateur. Le direct utilise l’heure UTC actuelle.
- Laissez finir un lot avant d’en lancer un autre. Ctrl+C demande la fin de l’émission. Une interruption ne retire pas les événements déjà validés. En cas de délai dépassé, contrôlez les offsets avant toute nouvelle simulation.
- Si Docker est indisponible, ouvrez Docker Desktop et vérifiez le mode Linux et la mémoire disponible. Ne supprimez aucun volume et ne relancez pas demo.ps1 sur ce poste.

## Si le poste a été mis en veille

Vérifiez le diagnostic et laissez le flux rattraper les événements. Si le retard reste stable plusieurs minutes avec un connecteur arrêté ou des erreurs Spark, ne renvoyez pas le lot. Dans Docker Desktop, redémarrez uniquement les services connect puis stream du projet bankguard. Relancez le diagnostic. L’arrêt normal attend le rattrapage. Si ce contrôle échoue, il laisse les services disponibles pour investigation.

Le premier traitement peut prendre plus de trois minutes. Pendant la présentation, branchez le PC, gardez-le éveillé et évitez les sessions de navigateur supplémentaires. Les totaux changent après validation du micro-lot, même si Kafka a déjà reçu toutes les lignes.
