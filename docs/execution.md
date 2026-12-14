# Notes d’exécution du 14 décembre 2026

Ces observations locales complètent les exports SQL et Kafka de results.txt. Les heures des conteneurs sont en UTC.

| Étape | Observation |
|---|---|
| Docker | Démarrage de Desktop, WSL2 fonctionnel. Volume broker initialement refusé à UID 1000, corrigé par le service permissions. |
| Données | Archive publique Kaggle reçue, 186 385 561 octets. Première publication du CSV bloquée par un lecteur Windows. Nouvelle lecture et écriture réussies. |
| CDC | Connecteur RUNNING. Événement Debezium op=c lu par le consommateur console depuis transactions.raw. Les deux labels sont absents du JSON métier. |
| Simulation | 20 lignes en 2,0002 s puis rejeu de 20 lignes en 0,2003 s. Durées du producteur uniquement. |
| Batch test | GX True sur 1 200 lignes. Les fichiers temporaires Spark ont nécessité un point de montage accessible en écriture. |
| Entraînement | Version 1 enregistrée puis activée. Deuxième entraînement sur le même échantillon, version 2 activée puis restauration de la version 1. |
| Reprise | Le premier appel once traite le lot 0 en 90,68 s. Le lot 1 échoue sur la portée de la vue incoming. Après correction de la session et reprise du checkpoint, il se termine en 112,99 s. |
| Rejet | Événement de test ajouté par insertion dans public.events, identifiant invalid et body vide au format objet JSON. Un rejet sur 41 et un message dans transactions.dlq. |
| Grafana | API locale, 14 panneaux, 6 règles et datasource OK. Les alertes locales ont été déclenchées pendant les arrêts. Aucune livraison de notification externe validée. |
| SQL | 22 objets de données décrits dans serving.catalog. has_table_privilege pour analyst donne faux sur lecture brute, vrai sur lecture des faits et faux sur insertion de faits. |
| pytest | 4 tests rapides réussis en 0,71 s et 1 test d’intégration en 2,32 s sur le service alimenté. |
| PaySim | Premier passage Bronze enregistré. Exception Java heap space lors du cache en mémoire de la couche suivante. Passage à DISK_ONLY et à 2 Gio. |

## Reproduction de la panne de données

Uniquement dans la pile de test, après démarrage du connecteur, injecter un événement sans données métier. Lancer le flux puis vérifier le nombre de rejets. Chaque appel crée volontairement un nouvel événement technique.

```powershell
docker compose exec -T db psql -U postgres -c "insert into events values(gen_random_uuid(),'invalid','{}')"
docker compose up -d stream
docker compose logs -f stream
```

Le rapprochement de service se juge avec les agrégats de facts. Un nouveau message de sortie est possible pour une clé déjà vue. Les compteurs de Kafka mesurent donc des événements techniques.

## Incident de réplication

Le chargement SQL de PaySim a entraîné une invalidation wal_removed du slot bankguard, malgré un état RUNNING remonté par Kafka Connect. La source public.events contenait toujours les 141 observations. La limite du WAL a été relevée à 16 Gio. Le changement de préfixe logique et de slot a permis de relire la table intégrale dans transactions.raw. Le code de surveillance contrôle désormais aussi pg_replication_slots. Une seconde publication sépare les événements de rejeu PaySim de cette simulation. Aucune base ni aucun volume n’a été supprimé.
