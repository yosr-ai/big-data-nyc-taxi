#!/usr/bin/env python3
"""
Génère la présentation PowerPoint (P04_Presentation_ISIMa.pptx) — version claire,
visuelle et sans code, dédiée à la présentation orale du projet P04.
"""
from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Inches, Pt

NAVY = RGBColor(15, 23, 42)
BLUE = RGBColor(37, 99, 235)
TAXI_GOLD = RGBColor(245, 158, 11)
TEAL = RGBColor(13, 148, 136)
RED = RGBColor(220, 38, 38)
SLATE_BG = RGBColor(248, 250, 252)
CARD_BG = RGBColor(255, 255, 255)
BORDER = RGBColor(203, 213, 225)
TEXT_DARK = RGBColor(30, 41, 59)
TEXT_MUTED = RGBColor(71, 85, 105)
WHITE = RGBColor(255, 255, 255)


def set_slide_bg(slide, color: RGBColor) -> None:
    fill = slide.background.fill
    fill.solid()
    fill.fore_color.rgb = color


def add_header(slide, title: str, subtitle: str, page_num: int) -> None:
    bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(1.1))
    bar.fill.solid()
    bar.fill.fore_color.rgb = NAVY
    bar.line.fill.background()

    accent = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(1.05), Inches(13.333), Inches(0.06))
    accent.fill.solid()
    accent.fill.fore_color.rgb = TAXI_GOLD
    accent.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(0.6), Inches(0.14), Inches(11.2), Inches(0.55))
    tf = tb.text_frame
    tf.word_wrap = True
    p = tf.paragraphs[0]
    p.text = title
    p.font.size = Pt(24)
    p.font.bold = True
    p.font.color.rgb = WHITE

    tb_sub = slide.shapes.add_textbox(Inches(0.6), Inches(0.65), Inches(11.2), Inches(0.35))
    p_sub = tb_sub.text_frame.paragraphs[0]
    p_sub.text = subtitle
    p_sub.font.size = Pt(13.5)
    p_sub.font.color.rgb = RGBColor(203, 213, 225)

    tb_num = slide.shapes.add_textbox(Inches(12.0), Inches(0.32), Inches(0.9), Inches(0.4))
    p_num = tb_num.text_frame.paragraphs[0]
    p_num.text = f"{page_num} / 10"
    p_num.alignment = PP_ALIGN.RIGHT
    p_num.font.size = Pt(14)
    p_num.font.bold = True
    p_num.font.color.rgb = TAXI_GOLD


def add_card(
    slide,
    left: float,
    top: float,
    width: float,
    height: float,
    title: str,
    bullets: list[str],
    accent_color: RGBColor = BLUE,
    title_size: int = 17,
    body_size: int = 14,
) -> None:
    card = slide.shapes.add_shape(
        MSO_SHAPE.ROUNDED_RECTANGLE, Inches(left), Inches(top), Inches(width), Inches(height)
    )
    card.adjustments[0] = 0.04
    card.fill.solid()
    card.fill.fore_color.rgb = CARD_BG
    card.line.color.rgb = BORDER
    card.line.width = Pt(1)

    stripe = slide.shapes.add_shape(
        MSO_SHAPE.RECTANGLE, Inches(left), Inches(top + 0.08), Inches(0.09), Inches(height - 0.16)
    )
    stripe.fill.solid()
    stripe.fill.fore_color.rgb = accent_color
    stripe.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(left + 0.24), Inches(top + 0.16), Inches(width - 0.38), Inches(height - 0.26))
    tf = tb.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = MSO_ANCHOR.TOP

    p0 = tf.paragraphs[0]
    p0.text = title
    p0.font.size = Pt(title_size)
    p0.font.bold = True
    p0.font.color.rgb = accent_color
    p0.space_after = Pt(10)

    for b in bullets:
        p = tf.add_paragraph()
        p.text = f"•  {b}"
        p.font.size = Pt(body_size)
        p.font.color.rgb = TEXT_DARK
        p.space_after = Pt(8)


def add_notes(slide, text: str) -> None:
    slide.notes_slide.notes_text_frame.text = text


def build_presentation(output_path: Path) -> None:
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    blank = prs.slide_layouts[6]

    # SLIDE 1
    s1 = prs.slides.add_slide(blank)
    set_slide_bg(s1, NAVY)
    band = s1.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(0.28), Inches(7.5))
    band.fill.solid()
    band.fill.fore_color.rgb = TAXI_GOLD
    band.line.fill.background()

    p_tag = s1.shapes.add_textbox(Inches(1.0), Inches(1.1), Inches(11.0), Inches(0.45)).text_frame.paragraphs[0]
    p_tag.text = "PROJET P04 — MODULE BIG DATA | MASTÈRE 1 IA & DATA SCIENCE (ISIMa, MONASTIR)"
    p_tag.font.size = Pt(14)
    p_tag.font.bold = True
    p_tag.font.color.rgb = TAXI_GOLD

    tf_t = s1.shapes.add_textbox(Inches(1.0), Inches(1.85), Inches(11.3), Inches(1.9)).text_frame
    tf_t.word_wrap = True
    pt = tf_t.paragraphs[0]
    pt.text = "Analyse et Surveillance des Flux\nde Mobilité Urbaine (NYC Taxi)"
    pt.font.size = Pt(42)
    pt.font.bold = True
    pt.font.color.rgb = WHITE

    tf_s = s1.shapes.add_textbox(Inches(1.0), Inches(4.0), Inches(11.0), Inches(1.0)).text_frame
    tf_s.word_wrap = True
    ps = tf_s.paragraphs[0]
    ps.text = "Une Architecture Lambda complète pour détecter les hausses anormales de demande urbaine en croisant mémoire historique et flux temps réel simulé."
    ps.font.size = Pt(19)
    ps.font.color.rgb = RGBColor(203, 213, 225)

    badges = ["Données NYC Taxi TLC 2025", "Hadoop HDFS & MapReduce", "Apache Kafka (Streaming)", "Alertes Explicables", "Tableau de Bord Interactif"]
    x = 1.0
    for badge in badges:
        box = s1.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(5.4), Inches(2.18), Inches(0.52))
        box.adjustments[0] = 0.25
        box.fill.solid()
        box.fill.fore_color.rgb = RGBColor(30, 41, 59)
        box.line.color.rgb = BLUE
        p = box.text_frame.paragraphs[0]
        p.text = badge
        p.alignment = PP_ALIGN.CENTER
        p.font.size = Pt(11.5)
        p.font.bold = True
        p.font.color.rgb = WHITE
        x += 2.28

    add_notes(s1, "Bonjour Madame. Aujourd'hui je vous présente notre projet P04 : une plateforme Big Data de surveillance des flux de mobilité urbaine à New York, basée sur une Architecture Lambda.")

    # SLIDE 2
    s2 = prs.slides.add_slide(blank)
    set_slide_bg(s2, SLATE_BG)
    add_header(s2, "1. Contexte & Problématique", "De quoi s'agit-il et quel problème cherche-t-on à résoudre ?", 2)
    add_card(s2, 0.6, 1.45, 5.9, 2.75, "L'Objectif du Projet", [
        "Surveiller la demande de taxis à New York heure par heure et dans chacun des 263 quartiers (zones).",
        "Détecter automatiquement les situations de hausse inhabituelle de demande.",
        "Justifier chaque alerte par des chiffres clairs et compréhensibles pour un décideur.",
    ], accent_color=BLUE)
    add_card(s2, 6.8, 1.45, 5.9, 2.75, "Pourquoi c'est un défi Big Data ?", [
        "Volume massif : plusieurs millions de trajets mensuels officiels (NYC TLC).",
        "Variation selon l'heure et le jour : un lundi à 8h ne ressemble pas à un dimanche à 3h du matin.",
        "Rigueur scientifique : éviter les fausses alertes, les biais temporels et les doublons.",
    ], accent_color=TAXI_GOLD)
    add_card(s2, 0.6, 4.45, 12.1, 2.4, "L'Idée Directrice", [
        "Utiliser Janvier et Février 2025 comme mémoire historique (ce qui est normal pour chaque zone, jour et heure), puis observer Mars 2025 en flux continu pour repérer immédiatement tout comportement anormal.",
    ], accent_color=TEAL)
    add_notes(s2, "Le problème est concret : comment savoir si un pic de demande de taxis est normal pour l'heure et le jour, ou s'il s'agit d'une hausse inhabituelle ? On compare le présent à une référence historique propre.")

    # SLIDE 3
    s3 = prs.slides.add_slide(blank)
    set_slide_bg(s3, SLATE_BG)
    add_header(s3, "2. Qu'est-ce que l'Architecture Lambda ?", "Une architecture hybride combinant traitement massif (Batch) et flux continu (Streaming)", 3)
    cols = [
        ("1. Préparation", BLUE, [
            "Collecte des données officielles de taxis NYC (Jan–Mars 2025).",
            "Nettoyage des anomalies et séparation stricte des périodes.",
            "Création d'un calendrier de référence fiable.",
        ]),
        ("2. Couche Batch", NAVY, [
            "Stockage distribué sur Hadoop HDFS.",
            "Calcul massif sur Janvier–Février via MapReduce.",
            "Production d'un profil historique figé par zone, jour et heure.",
        ]),
        ("3. Couche Rapide", TAXI_GOLD, [
            "Rejeu chronologique de Mars 2025 via Apache Kafka.",
            "Regroupement des trajets par fenêtres d'une heure.",
            "Comparaison instantanée avec le profil historique.",
        ]),
        ("4. Service & Décision", TEAL, [
            "Stockage consolidé des résultats et alertes.",
            "Visualisation interactive en direct sur tableau de bord.",
            "Transparence complète sur chaque alerte générée.",
        ]),
    ]
    x = 0.55
    for idx, (ctitle, ccolor, items) in enumerate(cols):
        add_card(s3, x, 1.5, 2.85, 4.2, ctitle, items, accent_color=ccolor, title_size=15, body_size=12.5)
        if idx < len(cols) - 1:
            arr = s3.shapes.add_shape(MSO_SHAPE.RIGHT_ARROW, Inches(x + 2.92), Inches(3.4), Inches(0.28), Inches(0.32))
            arr.fill.solid()
            arr.fill.fore_color.rgb = TEXT_MUTED
            arr.line.fill.background()
        x += 3.25
    add_card(s3, 0.55, 5.95, 12.2, 1.1, "Déploiement Conteneurisé & Sécurisé (Docker)", [
        "L'ensemble de la plateforme (Hadoop, Kafka, traitement et tableau de bord) fonctionne dans des conteneurs Docker isolés, garantissant une exécution reproductible.",
    ], accent_color=RED, title_size=14, body_size=13)
    add_notes(s3, "Voici l'Architecture Lambda : la couche Batch construit la référence historique sur Hadoop, la couche Rapide traite les trajets de Mars au fil de l'eau avec Kafka, et les deux se rejoignent dans le tableau de bord.")

    # SLIDE 4
    s4 = prs.slides.add_slide(blank)
    set_slide_bg(s4, SLATE_BG)
    add_header(s4, "3. Données & Garanties Scientifiques", "Des données réelles nettoyées avec rigueur pour éviter tout biais", 4)
    add_card(s4, 0.6, 1.5, 5.9, 5.3, "Jeu de Données NYC Taxi (TLC 2025)", [
        "Trajets réels des taxis jaunes de New York sur 3 mois : Janvier, Février et Mars 2025.",
        "Informations clés exploitées : heure de prise en charge, heure de dépose, zone de départ, zone d'arrivée et distance parcourue.",
        "Enrichissement géographique par arrondissement (Manhattan, Queens, Brooklyn, Bronx, Staten Island).",
    ], accent_color=BLUE)
    add_card(s4, 6.8, 1.5, 5.9, 5.3, "Règles de Qualité Appliquées", [
        "Zéro fuite temporelle : les trajets de Mars ne peuvent jamais influencer le modèle historique de Janvier–Février.",
        "Suppression du bruit : rejet des dates invalides, des doublons exacts et des zones inconnues.",
        "Heure d'été (New York) : prise en compte du passage à l'heure d'été le 9 mars 2025 (créneau 02h–03h inexistant).",
    ], accent_color=TEAL)
    add_notes(s4, "Nous accordons une grande attention à la qualité des données : séparation stricte Janvier-Février / Mars, élimination des doublons et prise en compte du changement d'heure de New York.")

    # SLIDE 5
    s5 = prs.slides.add_slide(blank)
    set_slide_bg(s5, SLATE_BG)
    add_header(s5, "4. Couche Batch : Apprendre la Normale (Hadoop)", "Deux étapes de calcul distribué sur Janvier–Février 2025", 5)
    add_card(s5, 0.6, 1.5, 5.9, 5.3, "Étape 1 — Agrégation Horaire", [
        "Regroupe tous les trajets valides par zone, date et heure.",
        "Calcule le volume de demandes ainsi que la durée et la distance moyennes.",
        "Vérifie qu'aucune donnée future (Mars) n'a été injectée par erreur.",
        "Protège les résultats précédents grâce à un identifiant de version unique par exécution.",
    ], accent_color=NAVY)
    add_card(s5, 6.8, 1.5, 5.9, 5.3, "Étape 2 — Profil Historique de Référence", [
        "Calcule pour chaque triplet (zone, jour de la semaine, heure) la moyenne et l'écart-type habituels.",
        "Distinction essentielle : grâce à un calendrier de couverture, une heure à 0 taxi compte dans la moyenne, alors qu'un jour non collecté est exclu.",
        "Signale explicitement les zones ayant moins de 3 jours d'historique comme référence insuffisante.",
    ], accent_color=BLUE)
    add_notes(s5, "Dans la couche Batch, Hadoop compte d'abord les trajets heure par heure, puis calcule la moyenne et l'écart-type de chaque quartier en distinguant vrai zéro et journée sans données.")

    # SLIDE 6
    s6 = prs.slides.add_slide(blank)
    set_slide_bg(s6, SLATE_BG)
    add_header(s6, "5. Couche Rapide : Surveillance en Flux Continu (Kafka)", "Rejeu chronologique de Mars 2025 et gestion fiable des événements", 6)
    add_card(s6, 0.6, 1.5, 5.9, 5.3, "Simulation Temps Réel Contrôlée", [
        "Les trajets de Mars 2025 sont rejoués dans leur ordre chronologique exact via un bus d'événements Kafka.",
        "La vitesse de rejeu est accélérée (ex. 1 heure écoulée en 1 seconde) pour observer un mois entier en démonstration.",
        "Chaque trajet reçoit une signature unique permettant de le tracer de bout en bout.",
    ], accent_color=TAXI_GOLD)
    add_card(s6, 6.8, 1.5, 5.9, 5.3, "Fiabilité en Environnement Streaming", [
        "Temps événementiel : les fenêtres d'1 heure sont basées sur l'heure du trajet, pas sur l'horloge du serveur.",
        "Gestion des retards (Watermark) : tolérance de 15 minutes ; tout événement arrivant après fermeture de sa fenêtre est écarté et journalisé.",
        "Tolérance aux pannes : en cas d'arrêt et de redémarrage, aucun trajet n'est compté deux fois.",
    ], accent_color=TEAL)
    add_notes(s6, "Dans la couche Rapide, Kafka simule l'arrivée temps réel des taxis de Mars. Les fenêtres sont calculées sur l'heure réelle du trajet avec une tolérance de retard de 15 minutes et zéro double comptage après redémarrage.")

    # SLIDE 7
    s7 = prs.slides.add_slide(blank)
    set_slide_bg(s7, SLATE_BG)
    add_header(s7, "6. Détection d'Anomalies Explicable", "Une règle statistique transparente plutôt qu'une boîte noire", 7)
    fbox = s7.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(0.6), Inches(1.45), Inches(12.1), Inches(1.15))
    fbox.adjustments[0] = 0.12
    fbox.fill.solid()
    fbox.fill.fore_color.rgb = NAVY
    fbox.line.color.rgb = TAXI_GOLD
    fbox.line.width = Pt(2)
    pf = fbox.text_frame.paragraphs[0]
    pf.alignment = PP_ALIGN.CENTER
    pf.text = "Seuil d'alerte  =  Moyenne historique  +  2 × max(Écart-type historique, 5)"
    pf.font.size = Pt(20)
    pf.font.bold = True
    pf.font.color.rgb = TAXI_GOLD

    add_card(s7, 0.6, 2.9, 3.85, 3.9, "Statut : Normal", [
        "La demande observée reste inférieure ou égale au seuil attendu.",
        "L'activité du quartier correspond à ses habitudes historiques.",
    ], accent_color=TEAL)
    add_card(s7, 4.72, 2.9, 3.85, 3.9, "Statut : Hausse Observée", [
        "La demande dépasse nettement le seuil statistique.",
        "L'alerte affiche la valeur observée, la moyenne attendue, l'écart et le score de gravité.",
        "Nuance clé : mesure une hausse de demande client, pas la congestion routière.",
    ], accent_color=RED)
    add_card(s7, 8.85, 2.9, 3.85, 3.9, "Statut : Référence Insuffisante", [
        "La zone n'a pas assez de recul historique (moins de 3 jours comparables).",
        "Le système s'abstient de calculer un faux score afin de ne pas induire l'utilisateur en erreur.",
    ], accent_color=TAXI_GOLD)
    add_notes(s7, "Nous utilisons une règle statistique simple et compréhensible pour déclencher les alertes, tout en distinguant clairement demande de taxis et embouteillages.")

    # SLIDE 8
    s8 = prs.slides.add_slide(blank)
    set_slide_bg(s8, SLATE_BG)
    add_header(s8, "7. Présentation du Tableau de Bord Interactif", "Un outil de pilotage clair pour explorer les flux et justifier chaque alerte", 8)
    add_card(s8, 0.6, 1.5, 5.9, 5.3, "Structure du Tableau de Bord", [
        "Rappel méthodologique : indique clairement le mode « Temps réel simulé » et la version de référence utilisée.",
        "Indicateurs clés (KPIs) : volume d'événements dédupliqués, fenêtres analysées, nombre d'alertes et latence moyenne.",
        "Filtres dynamiques : exploration par arrondissement (Borough), par zone précise et par statut d'alerte.",
    ], accent_color=BLUE)
    add_card(s8, 6.8, 1.5, 5.9, 5.3, "Scénario de Démonstration Live", [
        "Graphique comparatif : barres de demande observée (bleu = normal, rouge = alerte, orange = insuffisant) face à la moyenne et au seuil en pointillés.",
        "Comparaison globale : vue synthétique des volumes observés contre attendus par arrondissement.",
        "Traçabilité complète : tableau explicatif des alertes et journal dédié aux événements tardifs rejetés.",
    ], accent_color=TEAL)
    add_notes(s8, "Pendant la démonstration, nous montrerons les indicateurs globaux, un pic de demande à Midtown, une zone sans historique gérée proprement, et la trace des événements arrivés trop tard.")

    # SLIDE 9
    s9 = prs.slides.add_slide(blank)
    set_slide_bg(s9, SLATE_BG)
    add_header(s9, "8. Validation Rigoureuse du Système", "10 scénarios de contrôle vérifiés de bout en bout", 9)
    rows_data = [
        ("Contrôle", "Ce qui est vérifié", "Résultat attendu"),
        ("T01 – T02", "Calcul des agrégations horaires & filtrage des anomalies", "Totaux exacts ; trajets corrompus rejetés ou neutralisés"),
        ("T03 – T04", "Heures creuses à zéro vs journées non collectées", "Les vrais zéros comptent ; les jours manquants sont exclus"),
        ("T05", "Protection contre la fuite temporelle", "Blocage immédiat si Mars apparaît dans les données Batch"),
        ("T06 & DST", "Événements en retard & créneau inexistant du 9 mars", "Rejet propre hors délai de 15 min et filtrage heure d'été NY"),
        ("T07 – T08", "Détection de pic & absence d'historique", "Alerte justifiée sur pic ; « Référence insuffisante » sans faux score"),
        ("T09", "Passage à l'échelle (petit, moyen, grand volume)", "Mesure des temps d'exécution et du volume traité par palier"),
        ("T10", "Arrêt brutal puis redémarrage du flux", "Reprise exacte sans aucun double comptage des trajets"),
    ]
    table_shape = s9.shapes.add_table(len(rows_data), 3, Inches(0.6), Inches(1.45), Inches(12.1), Inches(5.4))
    table = table_shape.table
    table.columns[0].width = Inches(1.6)
    table.columns[1].width = Inches(5.1)
    table.columns[2].width = Inches(5.4)
    for r_idx, row_vals in enumerate(rows_data):
        for c_idx, val in enumerate(row_vals):
            cell = table.cell(r_idx, c_idx)
            cell.vertical_anchor = MSO_ANCHOR.MIDDLE
            p = cell.text_frame.paragraphs[0]
            p.text = val
            if r_idx == 0:
                cell.fill.solid()
                cell.fill.fore_color.rgb = NAVY
                p.font.bold = True
                p.font.size = Pt(13)
                p.font.color.rgb = TAXI_GOLD
            else:
                cell.fill.solid()
                cell.fill.fore_color.rgb = CARD_BG if r_idx % 2 == 1 else RGBColor(241, 245, 249)
                p.font.bold = (c_idx == 0)
                p.font.size = Pt(12.5)
                p.font.color.rgb = BLUE if c_idx == 0 else TEXT_DARK
    add_notes(s9, "Nous avons validé le sérieux du système avec 10 scénarios de contrôle couvrant toute la chaîne, de l'exactitude des calculs jusqu'au passage à l'échelle et la reprise sur panne.")

    # SLIDE 10
    s10 = prs.slides.add_slide(blank)
    set_slide_bg(s10, NAVY)
    band10 = s10.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(0.28), Inches(7.5))
    band10.fill.solid()
    band10.fill.fore_color.rgb = TAXI_GOLD
    band10.line.fill.background()

    p10 = s10.shapes.add_textbox(Inches(1.0), Inches(1.15), Inches(11.3), Inches(1.0)).text_frame.paragraphs[0]
    p10.text = "Conclusion & Perspectives"
    p10.font.size = Pt(38)
    p10.font.bold = True
    p10.font.color.rgb = WHITE

    pts = [
        "Architecture Lambda complète : synergie maîtrisée entre calcul historique (Hadoop) et flux continu (Kafka).",
        "Rigueur scientifique : aucune fuite de données, gestion fine du calendrier, du retard et des pannes.",
        "Ouverture Machine Learning : comparaison complémentaire avec un modèle non supervisé (Isolation Forest).",
        "Perspectives : intégration de données météo, calendrier des événements publics et déploiement multi-nœuds.",
    ]
    tf_b = s10.shapes.add_textbox(Inches(1.0), Inches(2.5), Inches(11.3), Inches(3.2)).text_frame
    tf_b.word_wrap = True
    for i, txt in enumerate(pts):
        p = tf_b.paragraphs[0] if i == 0 else tf_b.add_paragraph()
        p.text = f"✔   {txt}"
        p.font.size = Pt(18)
        p.font.color.rgb = RGBColor(226, 232, 240)
        p.space_after = Pt(14)

    p_thx = s10.shapes.add_textbox(Inches(1.0), Inches(6.05), Inches(11.3), Inches(0.7)).text_frame.paragraphs[0]
    p_thx.text = "Merci pour votre attention — Place à la démonstration & aux questions !"
    p_thx.font.size = Pt(22)
    p_thx.font.bold = True
    p_thx.font.color.rgb = TAXI_GOLD
    add_notes(s10, "Pour conclure, ce projet démontre une architecture Big Data complète, fiable et transparente. Je suis prêt pour la démonstration en direct et pour répondre à vos questions.")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    prs.save(str(output_path))
    print(f"[OK] Présentation générée : {output_path}")


if __name__ == "__main__":
    build_presentation(Path(__file__).resolve().parents[1] / "P04_Presentation_ISIMa.pptx")
