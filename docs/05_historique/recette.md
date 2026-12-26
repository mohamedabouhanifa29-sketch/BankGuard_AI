# Recette BankGuard AI du 14 décembre 2026

## Essais du 20 décembre 2026

Départ à 1 268 faits et 105 alertes. Le lot de 12 opérations à 10/s a ajouté 3 358,84 unités et trois alertes. Après le rejeu de 12 clés à 10/s, les totaux restent à 1 280 faits, 560 943,67 unités et 108 alertes. Offsets successifs de 136 101, 136 113 et 136 125. Les six agrégats recalculés par tests/donnees/compare_gold.py ont zéro différence. Les montants du prochain lot seront aléatoires.

Le test Chrome tests/interfaces/dashboard_filters.py a parcouru les six tableaux et sept sélections. Le contrôle de la première heure TRANSFER retrouve 655,00 et celui de l’archive filtrée retrouve 532 909 opérations.

## Mise à jour du 19 décembre 2026

La [maintenance locale](MAINTENANCE_FINALE.md) complète les essais historiques. Sur le poste installé, suivre le [guide Windows](../02_soutenance/GUIDE_UTILISATION.md). Les anciennes assertions de 1 200 faits et 538 903 unités portent sur la seule source test. Les totaux globaux incluent désormais les opérations Live.

Pour reproduire la recette, démarrer les dix services, relever le total de Synthèse, injecter un lot Live et attendre le rattrapage. Le nombre de faits doit augmenter de la taille du lot. Rejouer ensuite 20 lignes et vérifier la stabilité du nombre de faits, des montants et des alertes. Les événements reçus doivent augmenter pour les deux modes. Les vues de l’archive restent séparées.

Le test tests/interfaces/dashboard_filters.py utilise une seule session Chrome, exerce une requête HTTP incomplète, vérifie les six pages et sélectionne les deux filtres de Fraudes. Lancer les tests lourds successivement sur un poste chargé. Les fichiers sous .local restent privés.

[Extraits des journaux et des requêtes SQL](../04_preuves/recette-preuves.txt) · [Exigences EMSI](../03_technique/conformite.md) · [Audit de départ](audit.md)

## Calcul et cohérence

Le flux existant reconstruit historiquement Silver à partir de Bronze, puis Gold, le modèle, les dimensions et les agrégats. Le nouveau chemin traite les événements entrants dans clean, fusionne les clés dans Silver, conserve la priorité du batch et sélectionne les clés du flux par leur événement gagnant. Les comptes qualité proviennent de Delta. Les rejets historiques ne sont plus systématiquement republiés. La clé de Bronze est le triplet topic, partition et offset.

Les nouvelles clés alimentent les variables, le modèle actif et les prédictions. Pour chaque groupe affecté, le calcul utilise toutes ses lignes puis remplace sa valeur dans Delta et PostgreSQL. Les sous-totaux utilisent une égalité qui rapproche les clés nulles. Les totaux généraux de CUBE et ROLLUP lisent encore l’ensemble des faits. Le chemin rapide évite un recalcul analytique lorsque toutes les clés sont déjà représentées. La publication SQL utilise une transaction, des contraintes uniques NULLS NOT DISTINCT et ON CONFLICT.

| Essai isolé | Durée du lot | Observation |
|---|---:|---|
| Référence audit après optimisation initiale | 76,34 s | 383 messages |
| Incrémental sur 383 messages | 42,71 s | 100 clés, 281 répétitions et 2 rejets attendus. Latence Kafka de 48,36 s |
| Clé absente du batch envoyée deux fois | 77,39 s | 1 201 clés, 539 558 unités, 89 alertes dans bgaudit |

Écart de 44 % sur le rejeu. Un seul passage par configuration, états initiaux des tables de flux différents et cache non contrôlé. Pour la nouvelle clé, les six projections concordent avec la requête complète sur les faits SQL. Les moyennes et ratios sont comparés à quatre décimales dans tests/donnees/compare_gold.py. Le test porte sur des insertions immuables avec un seul écrivain. Les mises à jour et suppressions CDC ne sont pas prises en charge. Il n’y a pas de transaction distribuée entre les différentes tables Delta, PostgreSQL et Kafka. Des republications de messages restent possibles. Le registre actif doit être publié dans les faits avant reprise du flux restreint.

## Charge mesurée

Paliers de 60 s, puis 180 s après redémarrage du moteur. L’émetteur relit les lignes synthétiques par cycles de 1 200 avec de nouveaux UUID. PostgreSQL, Debezium et Kafka reçoivent des événements réels. Les clés métier sont déjà dans le batch. Le chronomètre va de l’horodatage du corps source avant insertion à la mesure SQL de fin du micro-lot portant son offset. Les requêtes Superset et Grafana sont exécutées ensuite. Les centiles ne mesurent pas le rendu navigateur. Débit effectif calculé du début des insertions au dernier offset traité, rattrapage inclus.

| Consigne / s | N | Débit / s | P50 s | P95 s | P99 s | Lag max observé | CPU max % | RAM max Mio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 | 600 | 7,63 | 34,54 | 58,24 | 60,64 | 544 | 478,7 | 5 083 |
| 50 | 3 000 | 34,95 | 27,24 | 37,01 | 39,41 | 1 380 | 329,8 | 5 429 |
| 100 | 6 000 | 86,01 | 14,28 | 18,97 | 19,75 | 1 650 | 295,7 | 5 825 |
| 100 prolongé | 18 000 | 90,44 | 19,03 | 57,96 | 65,16 | 5 360 | 315,8 | 5 334 |

Lag calculé par le collecteur sur l’unique partition toutes les 15 s. Le champ backlog_peak des journaux estime séparément le retard source avant chaque validation. Docker stats somme huit services BankGuard, 100 % pour un cœur. Le producteur a tourné dans le conteneur de collecte aux premiers paliers et dans un job distinct exclu du cumul au dernier palier. L’échauffement, les filtres et d’autres contrôles simultanés limitent la comparabilité.

Sur 135 600 événements de charge, aucune différence entre les UUID des insertions et ceux de Kafka, aucune erreur de traitement enregistrée et aucun fait dupliqué. Le test vérifie les offsets, la qualité cumulée et les faits. Il ne garantit pas un message de score distinct par occurrence de rejeu. La plus forte consigne éprouvée est 500/s. Le retard s’est résorbé après la fin des envois. La cadence maximale soutenable sans accumulation et celle d’un flux de clés inédites restent indéterminées. La progression des débits ne constitue pas une courbe de saturation.

### Recherche de la limite

Trois paliers supplémentaires sur les clés existantes, pendant deux minutes chacun. Le débit en cours d’émission est la variation des offsets divisée par l’intervalle entre la première et la dernière fin de lot dans la fenêtre de 30 à 120 s. La mesure peut dépasser la consigne lors d’un rattrapage. Les ressources additionnent les mêmes huit services, hors conteneur producteur.

| Consigne / s | N | Débit en cours / s | Avec rattrapage / s | P50 / P95 / P99 en s | Lag max observé | CPU max % | RAM max Mio |
|---|---:|---:|---:|---|---:|---:|---:|
| 150 | 18 000 | 157,8 | 138,72 | 15,40 / 34,53 / 39,33 | 5 100 | 378,1 | 3 460 |
| 250 | 30 000 | 261,0 | 219,71 | 13,83 / 20,39 / 21,99 | 4 075 | 340,0 | 3 681 |
| 500 | 60 000 | 384,8 | 352,99 | 16,29 / 49,11 / 56,92 | 16 300 | 808,4 | 3 800 |

250/s est le dernier palier ayant suivi la consigne dans cette fenêtre. À 500/s, les 50 paquets de 1 200 ont nécessité 126,48 s d’émission cumulée, soit environ 474/s hors intervalles entre paquets. Les validations ont atteint 384,8/s pendant la fenêtre et le retard a augmenté. L’ensemble a pris 169,98 s. Ces tests courts mesurent des rejeux, avec un historique croissant et un poste partagé. Ils ne constituent pas un engagement de capacité. Le relevé final donne le checkpoint 74, l’offset 136 003 et un retard nul.

## Reprise et sécurité

Arrêt contrôlé des six services applicatifs, redémarrage de PostgreSQL et Kafka, démarrage des six services et vingt nouveaux événements. À partir de l’arrêt initial, infrastructures prêtes en 29,22 s, première activation du slot en 65,98 s, offset 28 003 en 264,98 s et contrôles BI terminés en 267,84 s. Le slot live a temporairement reperdu sa connexion pendant la reprise. Le dernier lot a duré 190,29 s. Checkpoint 33 puis 34. Retard final nul. 1 200 identifiants distincts, 538 903 unités, 88 alertes, 2 rejets et 26 801 répétitions volontaires cumulées. Les 1 200 scores ont été rapprochés avec les faits. Une coupure en pleine transaction n’a pas été simulée.

Cinq nouveaux rôles techniques et analyst ont réussi un contrôle positif et un refus SQL par rôle. Le compte de réplication dédié reste sensible. Les accès administratifs, le connecteur historique PaySim, les comptes web et le stockage local des secrets nécessitent encore un durcissement. La clé de pseudonymisation a conservé sa valeur, le mot de passe SQL analyst a changé. Le catalogue contient 34 objets avec 34 filiations documentées au niveau table. Le réglage reste local et ne vaut pas certification RGPD.

## Modèles et interfaces

Les deux alias actifs restent sur RandomForestClassifier version 1, graine 42. Sur BankGuard-test, trois itérations enregistrées par algorithme ont les mêmes matrices, F1 et PR-AUC. Un alias temporaire a parcouru les versions 1, 2 puis 1 et a été supprimé. PaySim ne dispose que d’une série. La reproductibilité bit à bit et un réentraînement indépendant PaySim ne sont pas démontrés. Le recomptage retrouve 3 905 fraudes sur 4 006 où le montant vide le compte et aucun cas équivalent parmi 914 611 négatifs. Ce signal du simulateur et la dérive temporelle limitent la généralisation.

Sélections natives dans Chrome sur six pages. TRANSFER produit 249 opérations en synthèse, 18 063 de montant suspect sur Fraudes, 447,09 de montant moyen sur Transactions et 532 909 opérations PaySim. Apprentissage a été filtré sur RandomForestClassifier, Qualité sur stream. La première heure de Fraudes donne 655 de montant suspect. Les projections sans colonne compatible restent hors portée du filtre.

Les quatorze panneaux ont renvoyé des mesures. Une instance Grafana temporaire, alimentée par bg_rules, a évalué les mêmes fichiers de règles avec un retard de 1 500, une latence de 180 s, deux indicateurs de disponibilité à zéro et deux indicateurs d’erreur à un. Les six états ont atteint firing puis inactive. L’instance a été arrêtée. Aucun envoi externe d’alerte n’a été vérifié.

## Démonstration sur le poste déjà préparé

Dans PowerShell à la racine du projet, laisser les huit services BankGuard actifs. Les commandes suivantes conservent le modèle actif. Le rejeu ajoute vingt événements et les contrôles s’effectuent lorsque le retard est revenu à zéro.

~~~powershell
docker compose --profile full ps
docker compose run --rm --no-deps -T job ingestion/cdc.py 10 20
docker compose logs --tail 20 stream
docker compose exec -T db psql -U postgres -c "select distinct on(metric) metric,value,ts from serving.metrics where metric in ('lag','offset','events') order by metric,ts desc"
docker compose run --rm --no-deps -T -e INTEGRATION=1 job -m pytest -q -p no:cacheprovider tests/test_live.py
docker compose run --rm --no-deps -T job tests/donnees/compare_gold.py
docker compose run --rm --no-deps -T job tests/permissions.py
python tests/interfaces/interfaces.py grafana superset paysim
~~~

Ouvrir [Superset](http://127.0.0.1:18088/superset/dashboard/bankguard-1/), [Grafana](http://127.0.0.1:13000/d/bankguard) et [MLflow](http://127.0.0.1:15000). Pour rejouer les paliers, lancer python scripts/load_run.py 10 50 100. LOAD_SECONDS règle la durée par palier. tests/charge/restart_services.py interrompt les huit services. tests/interfaces/dashboard_filters.py nécessite Playwright et Chrome. tests/interfaces/grafana_rules.py nécessite le port local 13001 et une base de test distincte.

Sur une installation vierge uniquement, scripts/demo.ps1 entraîne et promeut un modèle. Après initialisation des tables, scripts/secure.ps1 crée les rôles, sépare les secrets et actualise les services. Ne pas relancer la démonstration avec promotion pour une simple inspection du poste existant.

[Actions de démonstration](https://github.com/mohamedabouhanifa29-sketch/BankGuard_AI/actions/runs/49314055881) sur 7a72626, durée 9 min 08 s, sept tests rapides et deux tests intégrés réussis. La [seconde intégration sur 7b1fa92](https://github.com/mohamedabouhanifa29-sketch/BankGuard_AI/actions/runs/49318458789) a également réussi. Les essais de charge et les tests des rôles restreints ont été exécutés localement. Les actions checkout et setup-python signalent un avertissement de migration Node.js sans échec du workflow. Le workflow déclenché par push vérifie les contrats. Le scénario d’intégration est déclenché manuellement.
