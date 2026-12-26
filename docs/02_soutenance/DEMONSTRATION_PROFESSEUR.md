# Démonstration devant le professeur

## Avant le partage d’écran

Branchez le PC, évitez la veille et fermez vos applications inutiles. Prévoyez quinze minutes de marge. Double-cliquez sur Demarrer_BankGuard.bat. Ouvrez http://127.0.0.1:3001 si le navigateur ne s’ouvre pas. Connectez-vous avec le mot de passe Grafana de ce poste, valeur ADMIN_PASSWORD du fichier .env. Fermez le fichier avant de partager votre écran.

Vérifiez les huit indicateurs dans Surveillance système. Attendez que le retard soit nul. Lancez un petit lot de préparation si le temps le permet. Il restera dans la population Direct. Ne relancez pas demo.ps1.

## Déroulement

1. Expliquez le but métier en une phrase. Une alerte demande une revue humaine.
2. Dans Analyse historique, distinguez fraudes étiquetées et alertes. Montrez le filtre Virement, puis réinitialisez-le.
3. Dans Vue d’ensemble, sélectionnez Direct et relevez le nombre d’opérations, les alertes et le volume.
4. Lancez 20 opérations mixtes à 10 par seconde. Le débit demandé concerne l’insertion. Attendez le bilan. Pendant ce temps, expliquez le parcours dans Pipeline Big Data. Le traitement continue quand vous changez de page.
5. Revenez à Simulation bancaire. Montrez les offsets, le nombre de scores et le volume ajouté. Ouvrez Transactions depuis le bilan. Le filtre de session isole les nouvelles clés.
6. Dans le centre des alertes, examinez une fiche. Montrez le seuil, la probabilité et les soldes disponibles. Sans alerte dans le lot, consultez une alerte antérieure en retirant le filtre de session. Ne promettez aucun nombre de détections.
7. Lancez Rejouer avec la même quantité. Le rejeu utilise des clés du jeu initial. Les offsets progressent tandis que les totaux restent identiques.
8. Dans Intelligence artificielle, expliquez précision, rappel et seuil. Séparez validation et test. Ouvrez MLflow puis Grafana et Superset depuis Surveillance système. Les applications externes peuvent demander une connexion distincte.
9. Concluez sur les limites du simulateur et du poste local. Attendez la fin des envois. Déconnectez-vous puis utilisez Arreter_BankGuard.bat.

## Si le flux ralentit

Ne renvoyez pas le lot. Vérifiez si les offsets avancent, consultez l’heure de la dernière mesure et lancez Diagnostic_BankGuard.bat. La mise en veille, les lectures massives de PaySim et la mémoire disponible peuvent changer les temps. Présentez l’historique et les explications pendant le rattrapage.