# Console BankGuard AI

1. Audit sur feature/console-bankguard. État local conservé dans project.tar. Contrôle à froid des sept volumes par double lecture SHA-256. Ports 3001 et 8100 libres. Choix d’une seule origine locale sur 3001.
2. API FastAPI ajoutée. Sessions locales après validation Grafana, lectures Gold et suivi SSE, revues et sessions SQLite séparées. Vérifications en attente de la reprise.
3. Interface React, TypeScript, Vite et Tailwind en cours.
Sauvegardes vérifiées dans C:\Users\ASUS\BankGuard-console-backup. Les dix services ont repris et les contrôles des comptes sont passés.
4. Simulation intégrée au générateur, verrou partagé avec le lanceur, suivi des offsets et des scores par clé.
5. Tableau paginé, revue SQLite et export limité à 500 opérations développés.
6. Comparaison validation et test séparés, paramètres du registre et détail des entrées.
7. Parcours interactif et quinze explications en français ajoutés. Validation navigateur à venir.

8. Superset enrichi sur les six pages, dates préfixées et filtres de source sur les trois premières. Grafana conserve les quatorze panneaux, dont sept indicateurs instantanés. Tests à rejouer.
9. Référence à 20 opérations et 10/s mesurée. Chronométrage par phase, diffusion des clés, réutilisation de la définition GX, réduction des partitions locales et cache PaySim. Mesures en cours.
10. Rédaction du parcours, de la démonstration et des questions techniques.

11. Première recette Chrome réussie sur les dix pages, affichage mobile à 390 px, thème clair, repli du menu, changement de source, filtres, tri, pagination, export et déconnexion. Les six pages Superset, 35 graphiques et sept sélections préexistantes ont été rejoués après modification.

### Mesures intermédiaires du 20 décembre

Le délai observé est celui du lanceur, de la préparation de l’envoi au constat des offsets. Quatre lots Live distincts de vingt opérations chacun à dix par seconde. Le premier est à froid, les trois suivants à chaud. Les montants sont aléatoires. La latence Kafka mesurée en SQL commence à l’événement le plus ancien du micro-lot et n’inclut pas l’attente du collecteur par le lanceur.

| Série | Froid (s) | Chaud (s) | Médiane à chaud (s) | P95 empirique (s) |
|---|---:|---|---:|---:|
| Référence locale | 106,5 | 54,4 / 62,5 / 98,5 | 62,5 | 98,5 |
| Instrumentation et ajustement Spark sous charge | 290,5 | 110,6 / 75,9 / 147,0 | 110,6 | 147,0 |

Le P95 est la valeur de rang supérieur sur trois observations. Ce petit échantillon ne permet pas de prédire un engagement de service. La deuxième série incluait une compilation Vite, des lectures PaySim et des essais Chrome sur le même PC. La première estimation s’est dégradée, sans isoler l’effet causal de chaque changement. Le premier envoi de cette série a été fractionné en 14 et 6 événements. La première partie a demandé 208,87 s, dont 46,04 s pour atteindre Bronze, 67,09 s pour Silver avec GX, 15,50 s pour les compteurs qualité et Delta, 1,96 s pour les jointures de sélection, 7,80 s pour charger le modèle (inclus dans le temps d’inférence), environ 21,6 s pour les six groupes et 5,84 s pour publier en SQL. Le démarrage de la requête Spark avait pris 73,52 s. Le modèle est ensuite servi par son cache. Les shuffles sont inclus dans les actions Spark, sans mesure séparée des octets échangés.

Le lanceur et l’API décalent désormais les petits envois proches d’une limite de cinq secondes. L’attente est comptabilisée dans le délai global. Cette synchronisation réduit la probabilité de fractionnement sans modifier le débit configuré. Les mesures d’offset restent nécessaires.


### Série finale sans compilation concurrente

Après arrêt par le lanceur, compilation et démarrage des onze services, un essai de saisie automatisée invalide s’est arrêté avant toute insertion. Validation numérique renforcée puis nouvel essai avec deux lignes distinctes. Les quatre lots ont chacun produit vingt événements et vingt scores dans un seul micro-lot, aux offsets finaux 136325, 136345, 136365 et 136385.

| Mesure | À froid | Chaud 1 | Chaud 2 | Chaud 3 |
|---|---:|---:|---:|---:|
| Attente du lanceur en secondes | 161,9 | 62,4 | 50,2 | 43,2 |
| Durée Spark en secondes | 143,694 | 55,817 | 43,136 | 30,711 |
| Âge maximal à la publication en secondes | 151,333 | 59,727 | 46,271 | 35,092 |
| Alertes ajoutées | 5 | 4 | 4 | 5 |

Le délai médian à chaud passe de 62,5 à 50,2 s et le P95 empirique de 98,5 à 62,4 s. Débit effectif cumulé hors pauses entre lancements de 0,28 à 0,39 opération/s (60 opérations divisées par les durées à chaud). L’injection demandée reste à 10/s. À froid le délai passe de 106,5 à 161,9 s, ce qui reste une régression observée. Le démarrage Spark avant la première émission prenait 23,61 s dans la dernière série. Le seuil visé de 15 s à chaud reste hors d’atteinte sur les essais réalisés. Aucune extrapolation à un cluster.

Sur le dernier lot, Bronze a pris environ 2,01 s, Silver et GX 2,16 s, la qualité Delta 3,73 s, la sélection par jointure 0,43 s, les variables 2,02 s, l’inférence avec Delta 0,90 s, les alertes 2,40 s et les agrégats 13,78 s. Publication SQL en 2,41 s et sortie Kafka en 0,82 s. La lecture du modèle en cache a pris moins d’une milliseconde. Les calculs sont paresseux et les temps englobent les actions déclenchées par l’étape. La cohérence des six tables a priorité sur la réduction du délai.


### Recette finale

- Les onze services sont disponibles. Arrêt par Arreter_BankGuard.bat, reconstruction TypeScript et Vite par Demarrer_BankGuard.bat, contrôles HTTP, comptes et connexions validés. Un second lancement avec l’ouverture automatique activée a réussi. Le geste physique et le lancement de Docker Desktop depuis un moteur éteint restent à vérifier.
- Playwright a parcouru les dix pages en français, affichages clair et sombre, largeur de 390 px, recherche, tri, pagination, filtres, aide, composants, export CSV, enregistrement de revue et ouverture des quatre outils. tests/interfaces/console_ui.py --live a envoyé huit paiements en 36,5 s avec deux alertes et rejoué huit clés en 15,7 s sans modifier les 1 548 faits.
- Arrêt anticipé de la simulation à deux paiements sur vingt-cinq, deux scores et aucune alerte en 28,7 s. Un deuxième lancement simultané a reçu HTTP 409. Le test avait deux boutons Transactions possibles. Le sélecteur a été limité au bilan et la suite --resume a validé la session et les soldes après redémarrage sans émettre un nouveau lot.
- Revue temporaire En analyse conservée après redémarrage du service console, puis statut initial restauré. Score identique. Aucune modification des labels ou des artefacts MLflow. Cache PaySim relu après redémarrage. Les résumés sont conservés jusqu’à 24 h et comparés au fichier physique et aux agrégats par type au chargement.
- 15 tests de contrat et d’intégration réussis, un avertissement pytest sur le cache du montage en lecture seule. Les six agrégats SQL concordent. Les tests HTTP couvrent les refus sans connexion et origine incorrecte, les paramètres invalides, les cinq tris dans les deux sens, les cinq types, les quatre risques, les trois sources et la limite d’export. Les dix valeurs sensibles actuelles recherchées sont absentes des fichiers Git examinés et du site compilé.
- Superset a chargé les 35 graphiques et les sept sélections précédentes. Le nouveau filtre live a également été exercé sur les trois premières pages et le compte de la synthèse a été rapproché de PostgreSQL. Le filtre agit sur les jeux compatibles, les agrégats sans colonne source restent globaux.
- PostgreSQL et Superset totalisent 1 550 faits, 633 008,02 unités et 171 alertes. La console distingue 1 200 faits initiaux et 350 directs dont 83 alertes. Grafana rapporte 1 550 scores, 171 alertes et zéro retard. Les quatorze requêtes répondent et les six règles sont présentes. Grafana journalise des échecs de courriel faute de configuration SMTP. Aucun compte de messagerie configuré pendant cette intervention.
- Archive PaySim conservée à 6 362 620 faits, 8 213 étiquettes positives, 8 054 alertes. Les essais ont ajouté 250 opérations synthétiques au direct, sans modifier cette archive. Pas de publication GitHub.
- Limites supplémentaires. Les métriques CPU et RAM restent dans Diagnostic_BankGuard.bat. Les étapes Debezium et Delta ne sont pas horodatées individuellement pour chaque transaction. Pas d’importance globale des variables publiée ni d’explication causale locale. Pas de test exhaustif des combinaisons de filtres, des débits maximaux, d’une installation vierge ni d’une restauration intégrale des sauvegardes.

