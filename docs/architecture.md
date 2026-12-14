# Architecture Lambda
```mermaid
flowchart LR
 CSV[PaySim CSV] --> B[Spark Batch] --> BB[Delta Bronze batch] --> SB[Silver batch]
 CSV --> S[Simulateur] --> P[PostgreSQL] --> D[Debezium Connect] --> K[Kafka] --> T[Structured Streaming] --> BS[Delta Bronze flux] --> SS[Silver flux]
 GE[Great Expectations] --> SB & SS
 SB & SS --> G[Delta Gold par transaction_id] --> SQL[Spark SQL] --> ML[MLlib] --> A[PostgreSQL analytique]
 ML <--> R[MLflow]
 ML --> H[Schéma paysim séparé]
 H --> U
 A --> U[Superset]
 A --> V[Grafana]
 A --> C[Catalogue]
 F[Airflow] --> B & ML
```
Le lot permet de reconstruire une référence contrôlable. Le flux actualise les décisions entre deux lots. Deux historiques coûtent du stockage et imposent un contrat commun. Une transaction identifiée par fichier et rang conserve son identité même si Kafka lui attribue un nouvel offset. Deux lignes identiques de rangs différents restent distinctes. La cohérence entre tables est éventuelle. Les alertes restent soumises à revue humaine.

## Publication des deux populations

Le schéma serving présente la simulation active. Sur le poste de démonstration, cette simulation utilise les 1 200 transactions déterministes. Les faits combinent les deux entrées Silver. L’archive PaySim utilise ses propres chemins Delta et son propre registre. Le mode archive évite de remplacer le fait de démonstration en chargeant le schéma paysim dans une transaction PostgreSQL distincte.

Les tables intermédiaires JDBC définissent les types cibles. Le chargement à grande échelle utilise des fragments CSV éphémères et COPY FROM STDIN. Une contrainte d’unicité, des contrôles du nombre de scores, des labels et du montant conditionnent le commit. Les transformations et les agrégations restent exécutées par Spark. Les deux profils partagent le catalogue et les métriques des modèles avec une indication de source.
