# BankGuard AI · Livraison du 26 décembre 2026

## Démonstration sur le PC préparé

1. Ouvrir Docker Desktop. Dans le projet du Bureau mis à jour, lancer Demarrer_BankGuard.bat. Attendre les vérifications. Ouvrir http://127.0.0.1:3001 et se connecter sans montrer les identifiants.
2. Sans autre simulation, lancer Verifier_BankGuard.bat. Le script utilise les onze services existants et contrôle les six rôles SQL. Il rejoue huit clés du jeu initial via PostgreSQL, Debezium et Kafka. Les messages supplémentaires restent dans Bronze. Le nombre de faits, le volume et les alertes doivent rester identiques. Conserver le bilan dans .local. Si un contrôle échoue, consulter Diagnostic_BankGuard.bat puis les journaux du worker.
3. Dans Simulation, envoyer huit opérations nouvelles. Suivre les scores dans Transactions. Ouvrir une transaction et montrer la version du modèle. Une absence d'alerte sur huit opérations est possible. Vérifier que le nombre de faits progresse de huit. Rafraîchir la vue métier Superset sur http://localhost:18088 et contrôler le retard sur http://localhost:13000.
4. Montrer le registre MLflow sur http://localhost:15000 et les tâches Airflow sur http://localhost:18080. Pour une vérification orchestrée, lancer bankguard_qualification à la place du script de vérification. Ne pas exécuter les deux en même temps.

## Installation vierge et orchestration

Sur un poste sans volumes, suivre la section Installation initiale du README. Le script ingestion/data.py test produit 1 200 opérations reproductibles. Le profil complet suppose les images, le modèle actif, les droits SQL initialisés avec scripts/secure.ps1, les vues Superset et la préparation de la console. Les contrôles Windows du poste complet supposent également le registre PaySim. La distribution exclut les secrets, volumes, fichiers PaySim et dépendances installées.

Le DAG manuel bankguard nécessite le profil test initialisé avec modèle actif, CDC, stream et outils BI disponibles. Attendre un retard nul et interrompre les producteurs externes avant de le lancer. Il importe le CSV, calcule Bronze, Silver et Gold, entraîne un candidat, republie avec le modèle actif, contrôle le CDC, rejoue huit clés, vérifie la réconciliation puis interroge les agrégats et les interfaces. Les services permanents sont maintenus par Compose. Le DAG bankguard_release isole la promotion. Ne pas lancer de réentraînement ou de promotion pendant la soutenance. Le contrôle du connecteur reste périodique si bankguard_health est activé.

## Résultats et limites

Les dix tests locaux couvrent le jeu de test, les contrats de données, le routage, les variables ML, Grafana, les exclusions Git, les blocs CSV et la construction simulée des DAG. La compilation de la console et la configuration Compose ont été contrôlées. Les essais du 20 décembre sont historiques. Les nouvelles opérations Docker, les droits après provisionnement et le rendu des tableaux de bord sont à vérifier sur le poste préparé. Le test automatisé des interfaces contrôle leur disponibilité et les chiffres SQL. Observer les graphiques devant le jury.

Les enveloppes Kafka complètes sont conservées dès le prochain démarrage du consommateur mis à jour. La copie binaire du CSV commence au prochain batch. Les anciens enregistrements ne sont pas réécrits. Les résultats ML PaySim ne mesurent pas le flux Live sans étiquette. La validation pédagogique du sujet est du ressort de l'enseignant.
