export const paths = [
  ["PaySim", "Spark Batch", "Bronze", "Silver", "Gold"],
  [
    "Simulateur",
    "PostgreSQL",
    "Debezium",
    "Kafka",
    "Spark Streaming",
    "Bronze",
    "Silver",
    "Gold",
  ],
  ["Gold", "MLlib", "PostgreSQL analytique", "Superset", "BankGuard AI"],
  ["Airflow", "MLflow", "Great Expectations", "Grafana"],
];
export const nodes: Record<string, string> = {
  PaySim:
    "Le fichier synthétique fournit les paiements étiquetés pour évaluer les modèles sans utiliser de clients réels.",

  Simulateur:
    "Un scénario produit des montants, des soldes et des identifiants. Il écrit les opérations dans la table source, sans prédiction.",
  PostgreSQL:
    "La table events conserve les événements validés. Le journal des écritures permet à Debezium de les retrouver après une coupure.",
  Debezium:
    "Le connecteur lit les changements validés dans PostgreSQL et envoie leurs enveloppes à Kafka via Kafka Connect. Cela évite de relire toute la table.",
  Kafka:
    "Les messages sont ordonnés dans la partition de transactions.raw. Chaque position, appelée offset, permet à Spark de reprendre sa lecture et de mesurer le retard.",
  "Spark Batch":
    "Spark lit le CSV complet et prépare les couches Delta. Ce parcours sert de référence pour l’entraînement et la réconciliation.",
  "Spark Streaming":
    "Spark lit Kafka par micro-lots. Les checkpoints mémorisent les offsets. Quand le lot précédent dure plus de cinq secondes, le suivant attend sa fin.",
  Bronze:
    "Delta Lake conserve les lignes brutes et leur provenance. On peut retrouver le message d’origine sans écraser les traces de rejeu.",
  Silver:
    "Spark vérifie les champs, isole les rejets, pseudonymise les comptes et conserve une seule opération par clé métier.",
  Gold: "Spark SQL prépare les variables avant décision, les prédictions et les agrégats métier dans Delta. Une modification ne recalcule que les groupes concernés.",
  MLlib:
    "Le pipeline encodant les types et la forêt active produisent une probabilité. Les scores sont également diffusés dans Kafka.",
  "PostgreSQL analytique":
    "Les faits et agrégats Gold alimentent les schémas serving et paysim. Une écriture par clé met à jour une ligne déjà publiée.",
  Superset:
    "Les tableaux de bord interrogent PostgreSQL pour comparer volumes, risques et qualité.",
  "BankGuard AI":
    "La console interroge directement les mêmes tables que Superset via FastAPI. Elle conserve les revues humaines à part.",
  Airflow:
    "L’ordonnanceur coordonne des tâches du worker et conserve leur historique. Le flux permanent est un service distinct.",
  MLflow:
    "Le registre associe un alias actif à une version de pipeline et conserve paramètres, métriques et artefacts pour reproduire l’expérience.",
  "Great Expectations":
    "Spark produit des motifs de rejet. Une attente vérifie que chaque groupe a un motif vide. Les erreurs alimentent la quarantaine et le flux de rejets.",
  Grafana:
    "Les mesures de débit, retard, durée et disponibilité alimentent les panneaux et les règles d’alerte technique.",
};
export const guide = [
  [
    "Quel problème résout BankGuard AI ?",
    "Trier les paiements pour que les analystes examinent en priorité les opérations jugées suspectes. Une alerte est une invitation à vérifier.",
  ],
  [
    "Pourquoi utiliser le Big Data ?",
    "Le même dispositif doit agréger des millions de lignes historiques et absorber des événements continus. Sur ce poste, Spark fonctionne en mode local.",
  ],
  ["Pourquoi Kafka ?", nodes.Kafka],
  ["À quoi sert Debezium ?", nodes.Debezium],
  ["Pourquoi Spark ?", nodes["Spark Streaming"]],
  [
    "Batch et streaming, quelle différence ?",
    "Le batch traite une collection bornée, le fichier historique. Le streaming poursuit sa lecture à mesure que de nouveaux messages arrivent.",
  ],
  [
    "Pourquoi une architecture Lambda ?",
    "Deux chemins partagent des transformations et une couche de restitution. Les clés communes permettent de réconcilier les résultats du fichier et du flux.",
  ],
  [
    "Pourquoi trois couches ?",
    nodes.Bronze + " " + nodes.Silver + " " + nodes.Gold,
  ],
  [
    "Comment fonctionne une forêt aléatoire ?",
    "Chaque arbre apprend des séparations sur des sous-ensembles de variables et d’exemples. La forêt combine leurs estimations pour produire un score.",
  ],
  [
    "Comment décide le modèle ?",
    "Le score de la classe positive est comparé au seuil de la source. Les soldes après opération et les étiquettes ne font pas partie du vecteur.",
  ],
  ["Pourquoi MLflow ?", nodes.MLflow],
  ["Quel est le rôle d’Airflow ?", nodes.Airflow],
  ["Grafana ou Superset ?", nodes.Grafana + " " + nodes.Superset],
  [
    "Que devient un doublon ?",
    "Deux événements Kafka peuvent porter la même clé métier. Le premier reste traçable, la fusion Delta et les écritures SQL par clé évitent de doubler les montants.",
  ],
  [
    "Quelles limites présenter au jury ?",
    "PaySim simule des comportements. Les nouvelles opérations n’ont pas de vérité terrain. Une bonne performance sur le simulateur ne garantit ni la calibration ni la robustesse en production.",
  ],
];
