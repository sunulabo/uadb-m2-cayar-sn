"""
dashboard/dashboard_cayar_sn.py — Dashboard Pêcheurs Cayar-SN
UADB Master 2 Big Data & IA | 2025-2026

Dashboard complet pour les pêcheurs artisanaux sénégalais :
  1. Carte des zones de pêche recommandées (avec scores)
  2. Alertes de sécurité maritime (VERT/ORANGE/ROUGE)
  3. Recommandations de quotas par espèce
  4. Prévisions de rendement par zone et saison
  5. Indicateurs de pression sur les stocks (CRODT)

Usage:
    python dashboard/dashboard_cayar_sn.py
    python dashboard/dashboard_cayar_sn.py --output ./rapports/
    python dashboard/dashboard_cayar_sn.py --demo  # Mode démo sans HBase
"""
import argparse
import logging
import os
from datetime import datetime, timedelta

import matplotlib
matplotlib.use('Agg')  # Backend non-interactif pour production
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import matplotlib.gridspec as gridspec
from matplotlib.patches import FancyArrowPatch
import numpy as np
import pandas as pd
import seaborn as sns

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger('CayarDashboard')

# ── Palette Cayar-SN ─────────────────────────────────────────────────────────
COULEURS = {
    'ROUGE':    '#E74C3C',
    'ORANGE':   '#F39C12',
    'VERT':     '#27AE60',
    'BLEU_MER': '#2980B9',
    'BLEU_FONCE':'#1A3A5C',
    'SABLE':    '#F5E6C8',
    'FOND':     '#F0F4F8',
    'TEXTE':    '#2C3E50',
}

# ── Coordonnées zones de pêche Sénégal ────────────────────────────────────────
GPS_ZONES = {
    'CAYAR':       (14.92, -17.16),
    'SAINT_LOUIS': (16.01, -16.50),
    'JOAL':        (14.16, -16.85),
    'MBOUR':       (14.40, -16.96),
    'DAKAR_PORT':  (14.67, -17.43),
    'KAFOUNTINE':  (12.86, -16.73),
    'ZIGUINCHOR':  (12.55, -16.27),
}

ESPECES = ['SARDINELLE', 'THIOF', 'YABOIS', 'CAPITAINE', 'SOLE', 'CREVETTE']
ZONES   = list(GPS_ZONES.keys())
MOIS    = ['Jan', 'Fév', 'Mar', 'Avr', 'Mai', 'Jun',
           'Jul', 'Aoû', 'Sep', 'Oct', 'Nov', 'Déc']


# ── Génération de données démo réalistes ─────────────────────────────────────

def generer_donnees_demo() -> dict:
    """
    Génère des données de démonstration réalistes basées sur le CRODT.
    Utilisé quand HBase/Hive ne sont pas disponibles.
    """
    np.random.seed(42)

    ABONDANCE = {
        'SARDINELLE': [1.5,1.5,1.3,0.9,0.7,0.6,0.6,0.7,0.8,1.0,1.3,1.5],
        'THIOF':      [1.2,1.2,1.0,0.8,0.7,0.7,0.8,0.8,0.9,1.1,1.2,1.2],
        'YABOIS':     [1.0]*12,
        'CAPITAINE':  [0.6,0.6,0.7,0.8,0.9,1.1,1.3,1.3,1.2,1.0,0.8,0.6],
        'SOLE':       [1.1]*12,
        'CREVETTE':   [0.7,0.8,1.3,1.4,1.3,0.8,0.6,0.5,0.6,0.7,0.7,0.7],
    }

    # Conditions météo actuelles simulées
    alertes_meteo = {
        'CAYAR':       {'alerte': 'ORANGE', 'vent': 18.0, 'houle': 2.3},
        'SAINT_LOUIS': {'alerte': 'ROUGE',  'vent': 28.0, 'houle': 3.5},
        'JOAL':        {'alerte': 'VERT',   'vent': 9.0,  'houle': 1.1},
        'MBOUR':       {'alerte': 'VERT',   'vent': 11.0, 'houle': 1.4},
        'DAKAR_PORT':  {'alerte': 'ORANGE', 'vent': 16.0, 'houle': 2.1},
        'KAFOUNTINE':  {'alerte': 'VERT',   'vent': 7.0,  'houle': 0.8},
        'ZIGUINCHOR':  {'alerte': 'VERT',   'vent': 6.0,  'houle': 0.7},
    }

    # Rendements par zone/espèce (kg/h)
    rendements = {}
    for zone in ZONES:
        rendements[zone] = {}
        for espece in ESPECES:
            mois_actuel = datetime.now().month
            factor = ABONDANCE[espece][mois_actuel - 1]
            base = np.random.uniform(8, 35) * factor
            # Pénalité si alerte active
            if alertes_meteo[zone]['alerte'] == 'ROUGE':
                base *= 0.0   # Ne pas sortir
            elif alertes_meteo[zone]['alerte'] == 'ORANGE':
                base *= 0.7
            rendements[zone][espece] = round(base, 1)

    # Quotas recommandés par espèce (kg par pirogue par sortie)
    quotas = {
        'SARDINELLE': 350,
        'THIOF':      150,   # Espèce menacée
        'YABOIS':     200,
        'CAPITAINE':  250,
        'SOLE':       100,   # Stock limité
        'CREVETTE':   180,
    }

    # Statuts des stocks CRODT
    statuts_stocks = {
        'SARDINELLE': ('STABLE',   0.75),
        'THIOF':      ('MENACÉ',   0.35),
        'YABOIS':     ('STABLE',   0.80),
        'CAPITAINE':  ('STABLE',   0.65),
        'SOLE':       ('MENACÉ',   0.40),
        'CREVETTE':   ('CRITIQUE', 0.25),
    }

    return {
        'alertes_meteo':  alertes_meteo,
        'rendements':     rendements,
        'quotas':         quotas,
        'statuts_stocks': statuts_stocks,
        'abondance':      ABONDANCE,
    }


# ── Graphiques ────────────────────────────────────────────────────────────────

def plot_carte_zones(ax, alertes_meteo: dict, rendements: dict):
    """
    Carte schématique des zones de pêche avec alertes et scores.
    """
    ax.set_facecolor('#D6EAF8')
    ax.set_title('🗺️ Carte des Zones de Pêche — Alertes Sécurité',
                 fontsize=13, fontweight='bold', color=COULEURS['BLEU_FONCE'], pad=12)

    # Fond "mer"
    ax.fill_between([-18.5, -15.5], [11, 11], [17, 17],
                    color='#AED6F1', alpha=0.3)

    # Côte sénégalaise simplifiée
    cote_lat = [16.5, 16.0, 15.5, 15.0, 14.7, 14.2, 13.5, 12.5]
    cote_lon = [-16.5, -16.5, -17.0, -17.2, -17.5, -16.9, -16.8, -16.3]
    ax.plot(cote_lon, cote_lat, color='#795548', linewidth=2, label='Côte')
    ax.fill_betweenx(cote_lat, cote_lon, [-15.5]*len(cote_lon),
                     color='#F5DEB3', alpha=0.6)

    # Zones de pêche
    for zone, (lat, lon) in GPS_ZONES.items():
        meteo = alertes_meteo.get(zone, {'alerte': 'VERT'})
        couleur = COULEURS[meteo['alerte']]

        # Score de rendement moyen toutes espèces
        rend_moy = np.mean([rendements[zone].get(e, 0) for e in ESPECES])
        taille = max(80, min(400, rend_moy * 12))

        ax.scatter(lon, lat, c=couleur, s=taille, zorder=5,
                   edgecolors='white', linewidths=1.5, alpha=0.9)

        # Label
        nom_court = zone.replace('_PORT', '').replace('_LOUIS', '-L.')
        ax.annotate(
            f'{nom_court}\n{meteo["alerte"]}',
            (lon, lat), xytext=(8, 5), textcoords='offset points',
            fontsize=7, fontweight='bold', color=COULEURS['TEXTE'],
            bbox=dict(boxstyle='round,pad=0.3', facecolor='white',
                      alpha=0.8, edgecolor=couleur, linewidth=1),
        )

    # Légende alertes
    handles = [
        mpatches.Patch(color=COULEURS['VERT'],   label='VERT  — Sortie recommandée'),
        mpatches.Patch(color=COULEURS['ORANGE'], label='ORANGE — Prudence'),
        mpatches.Patch(color=COULEURS['ROUGE'],  label='ROUGE  — Ne pas sortir'),
    ]
    ax.legend(handles=handles, loc='lower left', fontsize=8,
              framealpha=0.9, title='Niveau d\'alerte')

    ax.set_xlim(-18.5, -15.5)
    ax.set_ylim(11.5, 17.0)
    ax.set_xlabel('Longitude', fontsize=9)
    ax.set_ylabel('Latitude', fontsize=9)
    ax.grid(True, alpha=0.3, linestyle='--')


def plot_rendements_heatmap(ax, rendements: dict):
    """Heatmap des rendements kg/h par zone et espèce."""
    data = pd.DataFrame(rendements).T[ESPECES]

    sns.heatmap(
        data, ax=ax,
        cmap='RdYlGn', annot=True, fmt='.0f',
        linewidths=0.5, linecolor='white',
        cbar_kws={'label': 'Rendement (kg/h)'},
        annot_kws={'size': 8},
    )
    ax.set_title('📊 Rendements par Zone & Espèce (kg/h)',
                 fontsize=12, fontweight='bold', color=COULEURS['BLEU_FONCE'], pad=10)
    ax.set_xlabel('Espèce', fontsize=9)
    ax.set_ylabel('Zone', fontsize=9)
    ax.tick_params(axis='x', rotation=30, labelsize=8)
    ax.tick_params(axis='y', rotation=0, labelsize=8)


def plot_alertes_barre(ax, alertes_meteo: dict):
    """Barres groupées vent + houle par zone avec code couleur alerte."""
    zones    = list(alertes_meteo.keys())
    vents    = [alertes_meteo[z]['vent']  for z in zones]
    houles   = [alertes_meteo[z]['houle'] for z in zones]
    couleurs = [COULEURS[alertes_meteo[z]['alerte']] for z in zones]

    x = np.arange(len(zones))
    w = 0.35

    bars_v = ax.bar(x - w/2, vents,  w, label='Vent (nœuds)',  color=couleurs, alpha=0.85)
    bars_h = ax.bar(x + w/2, houles, w, label='Houle (mètres)', color=couleurs, alpha=0.55)

    # Seuils de danger
    ax.axhline(y=15, color=COULEURS['ORANGE'], linestyle='--', linewidth=1.5,
               label='Seuil ORANGE vent (15 nœuds)')
    ax.axhline(y=25, color=COULEURS['ROUGE'],  linestyle='--', linewidth=1.5,
               label='Seuil ROUGE vent (25 nœuds)')

    ax.set_title('⚠️ Conditions Météo Marines par Zone',
                 fontsize=12, fontweight='bold', color=COULEURS['BLEU_FONCE'], pad=10)
    ax.set_xticks(x)
    ax.set_xticklabels([z.replace('_', '\n') for z in zones], fontsize=8)
    ax.set_ylabel('Valeur', fontsize=9)
    ax.legend(fontsize=7, loc='upper right')
    ax.set_facecolor(COULEURS['FOND'])
    ax.grid(axis='y', alpha=0.3)


def plot_saisonnalite(ax, abondance: dict):
    """Courbes d'abondance saisonnière par espèce."""
    couleurs_especes = sns.color_palette('husl', len(ESPECES))
    mois_num = list(range(1, 13))

    for i, espece in enumerate(ESPECES):
        vals = abondance[espece]
        ax.plot(mois_num, vals, marker='o', markersize=4,
                linewidth=2, label=espece, color=couleurs_especes[i])

    # Zone saison froide (meilleure pêche côtière)
    ax.axvspan(11, 12, alpha=0.1, color='blue', label='Saison froide')
    ax.axvspan(1, 3, alpha=0.1, color='blue')

    ax.set_title('📅 Abondance Saisonnière par Espèce (CRODT)',
                 fontsize=12, fontweight='bold', color=COULEURS['BLEU_FONCE'], pad=10)
    ax.set_xticks(mois_num)
    ax.set_xticklabels(MOIS, fontsize=8)
    ax.set_ylabel('Coefficient d\'abondance', fontsize=9)
    ax.legend(fontsize=7, loc='upper right', ncol=2)
    ax.set_facecolor(COULEURS['FOND'])
    ax.grid(alpha=0.3)
    ax.set_ylim(0, 2.0)


def plot_quotas_recommandes(ax, quotas: dict, statuts_stocks: dict):
    """Barres horizontales des quotas avec indicateur de statut des stocks."""
    especes = list(quotas.keys())
    vals    = [quotas[e] for e in especes]
    statuts = [statuts_stocks[e][0] for e in especes]
    sante   = [statuts_stocks[e][1] for e in especes]

    couleurs_statut = {
        'STABLE':   COULEURS['VERT'],
        'MENACÉ':   COULEURS['ORANGE'],
        'CRITIQUE': COULEURS['ROUGE'],
    }
    bar_colors = [couleurs_statut[s] for s in statuts]

    bars = ax.barh(especes, vals, color=bar_colors, alpha=0.85, height=0.6)

    # Indicateur de santé du stock
    for i, (espece, quota, sante_val) in enumerate(zip(especes, vals, sante)):
        ax.text(quota + 8, i, f'{int(sante_val*100)}% stock',
                va='center', fontsize=8, color=COULEURS['TEXTE'])

    ax.set_title('🎣 Quotas Recommandés / Pirogue (kg/sortie)',
                 fontsize=12, fontweight='bold', color=COULEURS['BLEU_FONCE'], pad=10)
    ax.set_xlabel('Quota (kg)', fontsize=9)
    ax.set_facecolor(COULEURS['FOND'])
    ax.grid(axis='x', alpha=0.3)

    # Légende statut
    handles = [
        mpatches.Patch(color=COULEURS['VERT'],   label='Stock STABLE'),
        mpatches.Patch(color=COULEURS['ORANGE'], label='Stock MENACÉ'),
        mpatches.Patch(color=COULEURS['ROUGE'],  label='Stock CRITIQUE'),
    ]
    ax.legend(handles=handles, fontsize=7, loc='lower right')


def plot_top_zones(ax, rendements: dict, alertes_meteo: dict):
    """Top 5 zones recommandées pour aujourd'hui."""
    # Calculer score composite (rendement moyen × sécurité)
    scores = {}
    for zone in ZONES:
        alerte = alertes_meteo[zone]['alerte']
        if alerte == 'ROUGE':
            continue  # Zones rouges exclues
        factor = 1.0 if alerte == 'VERT' else 0.6
        rend_moy = np.mean([rendements[zone].get(e, 0) for e in ESPECES])
        scores[zone] = round(rend_moy * factor, 1)

    top5 = sorted(scores.items(), key=lambda x: x[1], reverse=True)[:5]
    zones_top, scores_top = zip(*top5) if top5 else ([], [])

    couleurs_bar = [
        COULEURS['VERT'] if alertes_meteo[z]['alerte'] == 'VERT' else COULEURS['ORANGE']
        for z in zones_top
    ]
    bars = ax.bar(zones_top, scores_top, color=couleurs_bar, alpha=0.85)

    # Annotations sur les barres
    for bar, score in zip(bars, scores_top):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.3,
                f'{score:.1f}', ha='center', va='bottom', fontsize=9, fontweight='bold')

    ax.set_title('🏆 Top Zones Recommandées Aujourd\'hui',
                 fontsize=12, fontweight='bold', color=COULEURS['BLEU_FONCE'], pad=10)
    ax.set_ylabel('Score composite (rendement × sécurité)', fontsize=9)
    ax.tick_params(axis='x', rotation=15, labelsize=9)
    ax.set_facecolor(COULEURS['FOND'])
    ax.grid(axis='y', alpha=0.3)


# ── Dashboard principal ───────────────────────────────────────────────────────

def generer_dashboard(donnees: dict, output_dir: str = '.') -> str:
    """
    Génère le dashboard complet (6 graphiques sur 2 lignes × 3 colonnes).

    Args:
        donnees: Dictionnaire de données (depuis HBase/Hive ou démo)
        output_dir: Répertoire de sortie

    Returns:
        Chemin du fichier généré
    """
    alertes     = donnees['alertes_meteo']
    rendements  = donnees['rendements']
    quotas      = donnees['quotas']
    statuts     = donnees['statuts_stocks']
    abondance   = donnees['abondance']

    # ── Configuration figure ──────────────────────────────────────────────────
    fig = plt.figure(figsize=(20, 14), facecolor='white')
    fig.patch.set_facecolor('white')

    # Titre principal
    titre = (f"🐟  CAYAR-SN — Intelligence Halieutique  |  "
             f"Pêche Artisanale Sénégal  |  "
             f"{datetime.now().strftime('%d %B %Y — %H:%M')}")
    fig.suptitle(titre, fontsize=14, fontweight='bold',
                 color=COULEURS['BLEU_FONCE'], y=0.98,
                 fontfamily='DejaVu Sans')

    # Sous-titre institutionnel
    fig.text(0.5, 0.955, 'UADB Master 2 Big Data & IA | Sources: CRODT · ANACIM · GPS Pirogues',
             ha='center', fontsize=9, color='gray', style='italic')

    # ── Grille ────────────────────────────────────────────────────────────────
    gs = gridspec.GridSpec(2, 3, figure=fig,
                           hspace=0.45, wspace=0.35,
                           top=0.93, bottom=0.07,
                           left=0.05, right=0.97)

    ax1 = fig.add_subplot(gs[0, 0])   # Carte zones
    ax2 = fig.add_subplot(gs[0, 1])   # Alertes météo
    ax3 = fig.add_subplot(gs[0, 2])   # Top zones
    ax4 = fig.add_subplot(gs[1, 0])   # Heatmap rendements
    ax5 = fig.add_subplot(gs[1, 1])   # Saisonnalité
    ax6 = fig.add_subplot(gs[1, 2])   # Quotas

    plot_carte_zones(ax1, alertes, rendements)
    plot_alertes_barre(ax2, alertes)
    plot_top_zones(ax3, rendements, alertes)
    plot_rendements_heatmap(ax4, rendements)
    plot_saisonnalite(ax5, abondance)
    plot_quotas_recommandes(ax6, quotas, statuts)

    # ── Résumé textuel en bas ─────────────────────────────────────────────────
    nb_vert   = sum(1 for z in alertes.values() if z['alerte'] == 'VERT')
    nb_orange = sum(1 for z in alertes.values() if z['alerte'] == 'ORANGE')
    nb_rouge  = sum(1 for z in alertes.values() if z['alerte'] == 'ROUGE')
    top_zone  = max((z for z in alertes if alertes[z]['alerte'] != 'ROUGE'),
                    key=lambda z: np.mean(list(rendements[z].values())),
                    default='N/A')
    top_espece = max(ESPECES,
                     key=lambda e: np.mean([rendements[z].get(e, 0) for z in ZONES]))

    resume = (
        f"📍 Zones praticables: {nb_vert} VERT | {nb_orange} ORANGE | {nb_rouge} ROUGE  ·  "
        f"🏅 Meilleure zone: {top_zone}  ·  🐠 Espèce du jour: {top_espece}  ·  "
        f"⚠️  Sources: CRODT/ISRA (stocks) · ANACIM (météo) · Privacy by Design (pirogues anonymisées)"
    )
    fig.text(0.5, 0.01, resume, ha='center', fontsize=8.5,
             color=COULEURS['TEXTE'],
             bbox=dict(boxstyle='round,pad=0.5', facecolor='#EBF5FB',
                       edgecolor=COULEURS['BLEU_MER'], alpha=0.8))

    # ── Sauvegarde ────────────────────────────────────────────────────────────
    os.makedirs(output_dir, exist_ok=True)
    nom_fichier = f"cayar_sn_dashboard_{datetime.now().strftime('%Y%m%d_%H%M%S')}.png"
    chemin = os.path.join(output_dir, nom_fichier)
    fig.savefig(chemin, dpi=150, bbox_inches='tight', facecolor='white')
    plt.close(fig)

    logger.info(f'Dashboard sauvegardé: {chemin} ✓')
    return chemin


def charger_donnees_hbase() -> dict:
    """
    Charge les données réelles depuis HBase et Hive.
    Retourne des données de démo si la connexion échoue.
    """
    try:
        import happybase
        conn = happybase.Connection('hbase', port=9090, timeout=5000)
        conn.open()

        donnees = generer_donnees_demo()  # Structure de base

        # Surcharge avec données réelles HBase
        table_zones = conn.table(b'cayar:zones_recommandees')
        for key, data in table_zones.scan():
            zone   = data.get(b'meta:zone',   b'').decode()
            espece = data.get(b'meta:espece',  b'').decode()
            rend   = float(data.get(b'predict:rendement', b'0'))
            if zone and espece and zone in donnees['rendements']:
                donnees['rendements'][zone][espece] = rend

        table_alertes = conn.table(b'cayar:alertes_securite')
        for key, data in table_alertes.scan(limit=50):
            zone   = data.get(b'meta:zone',   b'').decode()
            alerte = data.get(b'meta:alerte',  b'VERT').decode()
            vent   = float(data.get(b'data:vent_noeuds', b'0'))
            houle  = float(data.get(b'data:houle_metres', b'0'))
            if zone in donnees['alertes_meteo']:
                donnees['alertes_meteo'][zone] = {
                    'alerte': alerte, 'vent': vent, 'houle': houle
                }

        conn.close()
        logger.info('Données chargées depuis HBase ✓')
        return donnees

    except Exception as e:
        logger.warning(f'HBase non disponible ({e}) — utilisation données démo')
        return generer_donnees_demo()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Dashboard Cayar-SN')
    parser.add_argument('--output', default='./rapports/', help='Répertoire de sortie')
    parser.add_argument('--demo', action='store_true', help='Mode démo (sans HBase)')
    args = parser.parse_args()

    if args.demo:
        logger.info('Mode démo activé')
        donnees = generer_donnees_demo()
    else:
        donnees = charger_donnees_hbase()

    chemin = generer_dashboard(donnees, output_dir=args.output)
    print(f'\n✅ Dashboard généré: {chemin}')
    print(f'   Ouvrir avec: xdg-open {chemin}')
