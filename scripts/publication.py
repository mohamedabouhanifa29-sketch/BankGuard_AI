from pathlib import Path

import pymupdf
from reportlab.lib.pagesizes import A4
from reportlab.lib.utils import simpleSplit
from reportlab.pdfbase import pdfmetrics as fonts
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen.canvas import Canvas

for f, path in [("A", "arial"), ("B", "arialbd")]:
    fonts.registerFont(TTFont(f, "C:/Windows/Fonts/" + path + ".ttf"))
d = Path("docs")
chapters = [
    p.strip().splitlines()
    for p in (d / "chapitres.txt").read_text(encoding="utf8").split("\n#\n")
]
navy = "#102941"
teal = "#007369"


def line(x, y, t, size, font="A", color=navy, w=None):
    c.setFont(font, size)
    c.setFillColor(color)
    for row in simpleSplit(t, font, size, w or W - x - 46):
        c.drawString(x, y, row)
        y -= size * 1.34
    return y


def base(i, kind):
    line(
        46,
        H - 48,
        "BANKGUARD AI     /     EMSI     /     IA & DATA     /     5e ANNÉE",
        10,
        "B",
        teal,
    )
    c.setStrokeColor(teal)
    c.line(46, H - 62, W - 46, H - 62)
    line(46, 31, kind + "     /     14 DÉCEMBRE 2026", 9, "B", teal)
    line(W - 68, 31, str(i).zfill(2), 10, "B")


for title, parts in [("Rapport", chapters), ("Proposition", [chapters[0]])]:
    W, H = A4
    c = Canvas(str(d / (title + ".pdf")), pagesize=A4)
    c.setTitle("BankGuard AI | " + title)
    for i, (name, lead, *body, src) in enumerate(parts, 1):
        base(i, "RAPPORT TECHNIQUE" if title == "Rapport" else "FICHE DE PROPOSITION")
        y = line(46, H - 114, name, 27, "B") - 10
        y = line(46, y, lead, 15, "B", teal) - 26
        if title == "Proposition":
            body = [
                "Problème et source|Classer les opérations à examiner selon leur probabilité de fraude. PaySim fournit 6 362 620 transactions simulées en CSV. Un simulateur alimente PostgreSQL, puis Debezium et Kafka diffusent les changements.",
                "Architecture et décision|Lambda rapproche historique et événements par identifiant dans Delta. Spark SQL calcule les volumes et les alertes. MLlib compare les modèles par PR-AUC et fixe le seuil par F1. Superset et Grafana suivent les résultats.",
                "Protection et rôles proposés|Données simulées, comptes pseudonymisés et accès analytique en lecture seule. Trois responsabilités restent à attribuer au sein du groupe. La première couvre ingestion, Delta et qualité, la deuxième SQL et ML, la troisième Airflow, MLflow, tableaux de bord et gouvernance.",
            ]
        if name == "Architecture Lambda":
            for row, labels in enumerate([
                ["CSV PaySim", "Spark batch", "Bronze du lot", "Silver + GX"],
                ["PostgreSQL", "CDC et Kafka", "Bronze du flux", "Silver + GX"],
                ["Fusion Gold", "SQL et MLlib", "PostgreSQL", "Superset"],
            ]):
                for col, label in enumerate(labels):
                    x = 46 + 130 * col
                    c.setFillColor(teal if row == 2 else navy)
                    c.roundRect(x, y - 24, 112, 25, 4, fill=1, stroke=0)
                    c.setFillColorRGB(1,1,1)
                    c.setFont("B", 10)
                    c.drawCentredString(x + 56, y - 15, label)
                    if col < 3:
                        line(x + 114, y - 15, "→", 11, "B", teal)
                y -= 31
                if row == 1:
                    y = line(46, y - 9, "Les deux tables Silver alimentent Gold par identifiant de transaction.", 11, "B", teal) - 8
            y -= 16
        for block in body:
            heading, text = block.split("|")
            y = line(46, y, heading, 13, "B") - 6
            y = line(46, y, text, 12.5) - 27
        assert y > 42, (name, y)
        line(46, 62, src, 9, "A", teal)
        c.showPage()
    c.save()
slides = [
    (
        "BankGuard AI",
        "Détection de fraude sur des transactions simulées",
        "Deux chemins de traitement alimentent une même table de faits. Chaque alerte reste soumise à l’examen humain.",
    ),
    (
        "Deux jeux de données",
        "6 362 620 clés distinctes dans Gold",
        "PaySim conserve ses 8 213 fraudes étiquetées après traitement. La démonstration de bout en bout utilise 1 200 opérations générées séparément.",
    ),
    (
        "Architecture Lambda",
        "Une seule clé pour deux chemins",
        "Le lot lit le CSV avec Spark. Le flux relie PostgreSQL, Debezium, Kafka et Structured Streaming. Delta réconcilie les observations.",
    ),
    (
        "Qualité et reprise",
        "41 messages reçus, 20 clés distinctes",
        "Silver identifie 20 répétitions et un rejet. Great Expectations contrôle les motifs produits par Spark. Le message invalide reste en quarantaine.",
    ),
    (
        "Réconciliation",
        "1 200 faits avant et après rejeu",
        "Les 20 clés du flux figurent déjà dans le lot. La somme reste de 538 903 unités. PostgreSQL impose un index unique sur la clé métier.",
    ),
    (
        "Apprentissage chronologique",
        "840 lignes pour apprendre, 180 pour valider, 180 pour tester",
        "Les soldes après transaction et les labels restent exclus du vecteur. Les exemples positifs reçoivent un poids de 15,8 pendant l’apprentissage.",
    ),
    (
        "PR-AUC de validation",
        "La forêt aléatoire obtient le meilleur classement",
        "Régression logistique     0,215\nGradient boosting          0,900\nForêt aléatoire                0,939",
    ),
    (
        "Évaluation finale",
        "11 fraudes détectées et 5 fausses alertes",
        "Au seuil de 0,25, le modèle atteint 68,75 % de précision et 100 % de rappel. Les onze cas positifs du test limitent la portée de ce résultat.",
    ),
    (
        "Registre MLflow",
        "Une promotion réversible",
        "Le registre associe le seuil et l’empreinte aux artefacts Spark. Après activation de la version 2, le retour à la version 1 a été vérifié.",
    ),
    (
        "Lecture métier",
        "8 054 suspicions dans l’archive PaySim",
        "Superset retrouve les 6 362 620 faits et 8 213 fraudes étiquetées. Les 8 054 alertes portent sur l’ensemble des périodes, y compris l’apprentissage.",
    ),
    (
        "Latence du traitement",
        "De 76,34 à 42,71 s par lot",
        "Sur 383 messages déjà connus, Silver traite les arrivées et Gold conserve les faits. Sur deux occurrences d’une nouvelle clé, un seul fait est ajouté. Les six agrégats concordent avec SQL.",
    ),
    (
        "Contrôles et limites",
        "18 000 rejeux, aucun fait en double",
        "À 100 événements par seconde, le P95 atteint 57,96 s et le retard se résorbe après la fin des envois. Les six vues Superset ont été filtrées et les six règles Grafana déclenchées en environnement isolé.",
    ),
]
slides[8:8] = [
    (
        "Expérience PaySim",
        "Les périodes de validation et de test restent intégrales",
        "Jusqu’à l’heure 323, l’apprentissage conserve 3 643 fraudes et 89 166 négatifs. En validation, la PR-AUC atteint 0,999 pour la forêt, 0,986 pour le boosting et 0,012 pour la régression.",
    ),
    (
        "Test chronologique PaySim",
        "3 936 fraudes détectées sur 4 006",
        "Après l’heure 378, le seuil de 0,85 donne une fausse alerte et 70 fraudes manquées. Le F1 atteint 0,991 sur 918 617 transactions.",
    ),
    (
        "Limite du simulateur",
        "Le montant révèle souvent le solde initial",
        "Sur le test PaySim, 3 905 fraudes vident exactement le solde initial. Aucune des 914 611 opérations négatives ne présente cette égalité. La performance dépend de cette particularité synthétique.",
    ),
]
W, H = 960, 540
c = Canvas(str(d / "Soutenance.pdf"), pagesize=(W, H))
c.setTitle("BankGuard AI | Soutenance")
for i, (section, title, body) in enumerate(slides, 1):
    base(i, "SOUTENANCE     /     DONNÉES SYNTHÉTIQUES")
    line(46, 410, section, 20, "B", teal)
    y = line(46, 343, title, 39, "B", w=855) - 30
    y = line(46, y, body, 23, w=807)
    assert y > 43, (i, y)
    c.showPage()
c.save()
Path(".local").mkdir(exist_ok=True)
for name, n in [("Rapport", 18), ("Proposition", 1), ("Soutenance", 15)]:
    doc = pymupdf.open(d / (name + ".pdf"))
    assert len(doc) == n
    for i, p in enumerate(doc):
        assert p.get_text().strip()
        p.get_pixmap(matrix=pymupdf.Matrix(0.65, 0.65)).save(f".local/{name}{i}.png")
    print(name, len(doc))
