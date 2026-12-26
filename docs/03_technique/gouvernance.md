# Contrôles de la livraison du 26 décembre 2026

Le démonstrateur traite uniquement les comptes fictifs PaySim et les paiements générés localement. Interdire tout import de coordonnées bancaires réelles. Les écrans de revue servent à prioriser une vérification humaine. Aucun ordre bancaire n’est exécuté.

Les fichiers CSV binaires et les enveloppes Kafka conservent les valeurs originales dans le volume Delta. L’accès au moteur Docker donne accès à ces données. Limiter ce droit aux exploitants, exclure les volumes, exports, journaux, fichiers .env et sauvegardes de la remise. Les comptes de Silver sont pseudonymisés, sans garantie d’anonymat. Les noms des auteurs servent à l’évaluation pédagogique et restent dans les supports remis au professeur.

Le provisionnement retire les droits publics sur les tables de service et la table événementielle. Le test de permissions vérifie une opération permise et une opération interdite pour chacun des six comptes. L’administration, le worker et les publications historiques restent privilégiés. Le jeton du worker est indépendant du mot de passe de connexion. Après toute exposition, remplacer le secret concerné puis contrôler les accès.

À la fin de l’évaluation, le trinôme revoit les sauvegardes et exports, documente la durée de conservation retenue et fait valider toute purge. En cas de demande de correction des noms, mettre à jour les documents sources et les copies remises. Toute extension à des clients réels exige une analyse distincte des risques et des obligations applicables.

# Contrat de données et responsabilités

| Champ | Sens | Usage |
|---|---|---|
| step | Heure synthétique à partir de 1 | Partition chronologique et heure de la journée |
| type | PAYMENT, TRANSFER, CASH_OUT, CASH_IN ou DEBIT | Encodage catégoriel |
| amount | Montant non négatif en unité simulée | Mesure décimale et variable numérique |
| nameOrig, nameDest | Identifiants synthétiques des parties | Pseudonymes dans Silver, absents du modèle |
| oldbalanceOrg, oldbalanceDest | Soldes avant opération | Variables numériques sous hypothèse de disponibilité |
| newbalanceOrig, newbalanceDest | Soldes après opération | Audit uniquement, exclus du modèle |
| isFraud | Étiquette de référence synthétique | Cible historique, devient confirmed |
| isFlaggedFraud | Signal natif du simulateur PaySim | Audit historique |
| transaction_id | Source, SHA-256 et rang | Grain du fait |
| event_id | UUID à l’émission, coordonnées Kafka dans Bronze flux | Diagnostic et reprise |
| business_time, ingested, received | Temps simulé, ingestion, réception technique | UTC, mesures de délai sur les deux derniers |
| fraud_probability | Sortie positive MLlib | Score non calibré entre zéro et un |
| prediction | Comparaison au seuil retenu | Suspicion binaire |
| risk_level | Bande de score | Priorité de revue |
| model_version, prediction_timestamp | Version de registre et date UTC | Reproductibilité du score |

## Catalogue consultable

Après publication, ouvrir une session avec `docker compose exec db psql -U postgres`. La requête suivante donne le détail des colonnes. La structure provient des DataFrames Spark au moment de la publication. La description et le parcours sont renseignés par le code. Les horodatages correspondent à la synchronisation du catalogue.

```sql
SELECT name,description,source,owner_name,updated,classification,rules,lineage,
       col->>0 AS attribut,col->>1 AS type
FROM serving.catalog CROSS JOIN LATERAL jsonb_array_elements(columns_json) col
ORDER BY name,attribut;
SELECT has_table_privilege('analyst','public.events','select') AS lecture_brut,
       has_table_privilege('analyst','serving.fact_transactions','select') AS lecture_faits,
       has_table_privilege('analyst','serving.fact_transactions','insert') AS ecriture_faits;
```

## Traçabilité et limites

CSV et manifeste → bronze_batch → règles partagées → silver_batch. events → WAL → transactions.raw → bronze_stream → mêmes règles → silver_stream. Les rejets vont vers quarantine_batch ou quarantine_stream. Les deux Silver produisent gold_transactions. Les variables alimentent le pipeline choisi dans MLflow. Les prédictions et transactions sont jointes sur transaction_id. Le fait et les agrégations servent la BI. Les mesures techniques alimentent Grafana.

Le propriétaire générique est l’équipe projet. Le catalogue ne fournit pas encore de graphe au niveau colonne. Le DBA conserve la responsabilité des accès aux volumes, aux copies de sauvegarde et au compte administrateur. Le rôle analyst est réservé à la consultation. Le flux courant utilise bg_stream et le connecteur de test bg_cdc. Le chargement administratif et le connecteur de l’archive utilisent encore postgres. Le rôle bg_monitor lit et écrit les mesures, bg_ingest ajoute les événements et bg_grafana lit les mesures. Une exploitation partagée demanderait des rôles dédiés, TLS, authentification du registre, séparation des secrets et journal d’accès durable.

Les données sont synthétiques. Les noms bruts restent dans les fichiers, PostgreSQL source, Kafka, Bronze et la quarantaine. Les pseudonymes sont déterministes et corrélables. Ne jamais réutiliser les mots de passe du prototype. Une rotation du secret de pseudonymisation impose une reconstruction cohérente. Le projet ne certifie aucune conformité RGPD.

## Rétention

Les tables du schéma paysim constituent un instantané historique distinct. Leur accès est également limité en lecture pour analyst. Le schéma serving contient la simulation courante. Le nom de l’expérience MLflow est préfixé par BankGuard et suffixé par la source. Le numéro de modèle doit toujours être interprété avec cette source.

Kafka conserve 48 h selon la configuration du broker. Le plafond de rétention du WAL par emplacement a été porté de 2 à 16 Gio après perte du premier emplacement pendant la publication massive. Ce réglage ne garantit pas la continuité sous toute charge. Le contrôle vérifie désormais que le slot est actif et en état reserved ou extended. Surveiller son retard avant et après chaque chargement important. Le vieux slot bankguard invalidé est conservé pour diagnostic. Les slots utilisés sont bankguard_live et bankguard_paysim.

```sql
SELECT slot_name,active,wal_status,invalidation_reason,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)) AS retard
FROM pg_replication_slots;
```

Examiner chaque semaine la taille des volumes. Objectif de revue manuelle à 30 jours pour les fichiers bruts, événements et rejets, à 90 jours pour les mesures et versions non actives. Garder le modèle actif, le précédent, les manifestes et les preuves du projet jusqu’à évaluation. Aucune suppression automatique des volumes ni des données historiques. Documenter et autoriser toute purge séparément.
