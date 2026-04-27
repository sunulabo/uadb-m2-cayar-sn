"""
tests/test_schemas.py — Tests Pytest Cayar-SN
UADB Master 2 Big Data & IA | 2025-2026

Tests unitaires sur :
  - Schémas Pandera (validation des données)
  - UDFs Spark (logique métier)
  - Privacy Layer (absence de PII)
  - Logique d'alerte météo

Usage:
    pytest tests/test_schemas.py -v
    pytest tests/test_schemas.py -v --tb=short
"""
import pytest
import pandas as pd
import numpy as np
import pandera as pa
from datetime import datetime


# ── Imports locaux ────────────────────────────────────────────────────────────
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from validation_schemas import (
    SCHEMA_METEO, SCHEMA_CAPTURE_ANONYME,
    valider_meteo, valider_captures,
    ZONES_VALIDES, ESPECES_VALIDES
)


# ── Fixtures ─────────────────────────────────────────────────────────────────

@pytest.fixture
def df_meteo_valide():
    """DataFrame météo marine valide."""
    return pd.DataFrame({
        'zone':             ['CAYAR', 'SAINT_LOUIS', 'JOAL'],
        'vent_noeuds':      [8.5, 22.0, 5.0],
        'houle_metres':     [1.2, 2.8, 0.5],
        'temp_eau_celsius': [23.5, 20.0, 25.0],
        'visibilite_km':    [15.0, 8.0, 25.0],
        'latitude':         [14.92, 16.01, 14.16],
        'longitude':        [-17.16, -16.50, -16.85],
        'timestamp':        [datetime.utcnow().isoformat()] * 3,
    })


@pytest.fixture
def df_captures_anonymes_valides():
    """DataFrame captures anonymisées valide (sans PII)."""
    return pd.DataFrame({
        'pirogue_secure': [
            'a' * 64,   # Simule un hash SHA-256
            'b' * 64,
            'c' * 64,
        ],
        'zone':          ['CAYAR', 'JOAL', 'MBOUR'],
        'espece':        ['SARDINELLE', 'THIOF', 'YABOIS'],
        'capture_kg':    [320.5, 150.0, 85.0],
        'duree_mer_h':   [8.0, 6.0, 4.5],
        'rendement_kg_h':[40.06, 25.0, 18.89],
        'latitude':      [14.92, 14.16, 14.40],
        'longitude':     [-17.16, -16.85, -16.96],
        'timestamp':     [datetime.utcnow().isoformat()] * 3,
    })


@pytest.fixture
def df_captures_avec_pii():
    """DataFrame captures contenant encore les PII — DOIT échouer."""
    return pd.DataFrame({
        'pirogue_id':    ['PIR_ABC12345'],   # PII non anonymisé
        'nom_patron':    ['Modou Fall'],     # PII non supprimé
        'zone':          ['CAYAR'],
        'espece':        ['SARDINELLE'],
        'capture_kg':    [300.0],
        'duree_mer_h':   [8.0],
        'timestamp':     [datetime.utcnow().isoformat()],
    })


# ════════════════════════════════════════════════════════════════════════════
#   TESTS SCHÉMA MÉTÉO
# ════════════════════════════════════════════════════════════════════════════

class TestSchemaMétéo:
    """Tests du schéma de validation météo marine."""

    def test_donnees_valides_acceptees(self, df_meteo_valide):
        """Un DataFrame météo valide doit passer sans erreur."""
        result = valider_meteo(df_meteo_valide)
        assert len(result) == len(df_meteo_valide)

    def test_zone_invalide_rejetee(self, df_meteo_valide):
        """Une zone non officielle doit être rejetée."""
        df = df_meteo_valide.copy()
        df.loc[0, 'zone'] = 'ZONE_INCONNUE'
        result = valider_meteo(df)
        # La ligne invalide doit être filtrée
        assert 'ZONE_INCONNUE' not in result['zone'].values

    def test_vent_negatif_rejete(self, df_meteo_valide):
        """Un vent négatif est physiquement impossible."""
        df = df_meteo_valide.copy()
        df.loc[0, 'vent_noeuds'] = -5.0
        result = valider_meteo(df)
        assert len(result) < len(df)

    def test_vent_excessif_rejete(self, df_meteo_valide):
        """Un vent > 80 nœuds est hors limites physiques côte sénégalaise."""
        df = df_meteo_valide.copy()
        df.loc[1, 'vent_noeuds'] = 100.0
        result = valider_meteo(df)
        assert len(result) < len(df)

    def test_toutes_zones_valides(self):
        """Vérifier que toutes les zones officielles sont acceptées."""
        for zone in ZONES_VALIDES:
            df = pd.DataFrame({
                'zone': [zone], 'vent_noeuds': [10.0],
                'houle_metres': [1.0], 'temp_eau_celsius': [24.0],
                'visibilite_km': [15.0], 'latitude': [14.5],
                'longitude': [-17.0], 'timestamp': ['2025-01-01T00:00:00Z'],
            })
            result = valider_meteo(df)
            assert len(result) == 1, f'Zone valide {zone} incorrectement rejetée'

    def test_latitude_hors_eez_rejetee(self, df_meteo_valide):
        """Une latitude hors de la ZEE sénégalaise doit être rejetée."""
        df = df_meteo_valide.copy()
        df.loc[0, 'latitude'] = 5.0   # Hors ZEE Sénégal
        result = valider_meteo(df)
        assert len(result) < len(df)


# ════════════════════════════════════════════════════════════════════════════
#   TESTS PRIVACY LAYER
# ════════════════════════════════════════════════════════════════════════════

class TestPrivacyLayer:
    """Tests critiques sur l'anonymisation et l'absence de PII."""

    def test_pii_detectes_leve_erreur(self, df_captures_avec_pii):
        """Un DataFrame contenant pirogue_id ou nom_patron doit lever une erreur."""
        with pytest.raises((pa.errors.SchemaError, pa.errors.SchemaErrors)):
            valider_captures(df_captures_avec_pii)

    def test_hash_sha256_format_valide(self, df_captures_anonymes_valides):
        """Le hash SHA-256 doit faire exactement 64 caractères hexadécimaux."""
        result = valider_captures(df_captures_anonymes_valides)
        assert all(result['pirogue_secure'].str.len() == 64)

    def test_pas_de_pirogue_id_dans_resultat(self, df_captures_anonymes_valides):
        """La colonne pirogue_id ne doit jamais apparaître dans le résultat."""
        result = valider_captures(df_captures_anonymes_valides)
        assert 'pirogue_id' not in result.columns

    def test_pas_de_nom_patron_dans_resultat(self, df_captures_anonymes_valides):
        """La colonne nom_patron ne doit jamais apparaître dans le résultat."""
        result = valider_captures(df_captures_anonymes_valides)
        assert 'nom_patron' not in result.columns

    def test_captures_valides_acceptees(self, df_captures_anonymes_valides):
        """Un DataFrame valide sans PII doit être accepté entièrement."""
        result = valider_captures(df_captures_anonymes_valides)
        assert len(result) == len(df_captures_anonymes_valides)

    def test_capture_negative_rejetee(self, df_captures_anonymes_valides):
        """Une capture négative est physiquement impossible."""
        df = df_captures_anonymes_valides.copy()
        df.loc[0, 'capture_kg'] = -100.0
        result = valider_captures(df)
        assert len(result) < len(df)

    def test_duree_nulle_rejetee(self, df_captures_anonymes_valides):
        """Une durée de sortie < 30 minutes est invalide."""
        df = df_captures_anonymes_valides.copy()
        df.loc[0, 'duree_mer_h'] = 0.1   # < 0.5h minimum
        result = valider_captures(df)
        assert len(result) < len(df)


# ════════════════════════════════════════════════════════════════════════════
#   TESTS LOGIQUE ALERTES MÉTÉO
# ════════════════════════════════════════════════════════════════════════════

class TestLogiquesAlertesMeteo:
    """Tests de la classification d'alertes météo marine (VERT/ORANGE/ROUGE)."""

    @pytest.mark.parametrize('vent,houle,alerte_attendue', [
        (10.0, 1.0, 'VERT'),    # Conditions calmes
        (16.0, 1.5, 'ORANGE'),  # Vent fort
        (20.0, 2.5, 'ORANGE'),  # Houle forte
        (26.0, 1.0, 'ROUGE'),   # Vent très fort
        (10.0, 3.5, 'ROUGE'),   # Houle très forte
        (30.0, 4.0, 'ROUGE'),   # Conditions extrêmes
    ])
    def test_classification_alerte(self, vent, houle, alerte_attendue):
        """
        La classification d'alerte doit respecter les seuils ANACIM :
          ROUGE  : vent > 25 nœuds OU houle > 3m
          ORANGE : vent > 15 nœuds OU houle > 2m
          VERT   : sinon
        """
        def classifier(vent_noeuds, houle_metres):
            if vent_noeuds > 25 or houle_metres > 3:
                return 'ROUGE'
            elif vent_noeuds > 15 or houle_metres > 2:
                return 'ORANGE'
            return 'VERT'

        result = classifier(vent, houle)
        assert result == alerte_attendue, (
            f'Vent={vent} nœuds, Houle={houle}m → '
            f'attendu {alerte_attendue}, obtenu {result}'
        )

    def test_zones_valides_liste_complete(self):
        """La liste des zones officielles doit contenir les 7 zones sénégalaises."""
        zones_attendues = {
            'CAYAR', 'SAINT_LOUIS', 'JOAL', 'MBOUR',
            'DAKAR_PORT', 'KAFOUNTINE', 'ZIGUINCHOR'
        }
        assert ZONES_VALIDES == zones_attendues

    def test_especes_valides_liste_complete(self):
        """La liste des espèces du CRODT doit être complète."""
        especes_attendues = {
            'SARDINELLE', 'THIOF', 'YABOIS',
            'CAPITAINE', 'SOLE', 'CREVETTE'
        }
        assert ESPECES_VALIDES == especes_attendues


# ════════════════════════════════════════════════════════════════════════════
#   TESTS SAISONS
# ════════════════════════════════════════════════════════════════════════════

class TestSaisonnalité:
    """Tests de la logique saisonnière (abondance des espèces)."""

    def test_sardinelle_saison_froide(self):
        """La sardinelle est plus abondante en saison froide (nov-mars)."""
        from kafka_producer_cayar_sn import ABONDANCE_SAISON
        abondance_hiver = ABONDANCE_SAISON['SARDINELLE'](1)  # janvier
        abondance_ete   = ABONDANCE_SAISON['SARDINELLE'](7)  # juillet
        assert abondance_hiver > abondance_ete

    def test_capitaine_saison_chaude(self):
        """Le capitaine est plus abondant en saison chaude (juin-sept)."""
        from kafka_producer_cayar_sn import ABONDANCE_SAISON
        abondance_ete    = ABONDANCE_SAISON['CAPITAINE'](7)   # juillet
        abondance_hiver  = ABONDANCE_SAISON['CAPITAINE'](1)   # janvier
        assert abondance_ete > abondance_hiver

    def test_crevette_saison_mars_mai(self):
        """La crevette est plus abondante en mars-mai."""
        from kafka_producer_cayar_sn import ABONDANCE_SAISON
        abondance_mars   = ABONDANCE_SAISON['CREVETTE'](4)    # avril
        abondance_octobre = ABONDANCE_SAISON['CREVETTE'](10)  # octobre
        assert abondance_mars > abondance_octobre


# ════════════════════════════════════════════════════════════════════════════
#   TESTS GÉNÉRATEUR DE DONNÉES
# ════════════════════════════════════════════════════════════════════════════

class TestGenerateurDonnees:
    """Tests sur le simulateur de données."""

    def test_gen_meteo_structure(self):
        """Le générateur météo doit retourner les champs attendus."""
        from kafka_producer_cayar_sn import gen_meteo_marine
        msg = gen_meteo_marine()
        champs_requis = {'zone', 'vent_noeuds', 'houle_metres', 'timestamp'}
        assert champs_requis.issubset(set(msg.keys()))

    def test_gen_meteo_zone_valide(self):
        """La zone générée doit toujours être valide."""
        from kafka_producer_cayar_sn import gen_meteo_marine, ZONES_MER
        for _ in range(20):
            msg = gen_meteo_marine()
            assert msg['zone'] in ZONES_MER

    def test_gen_capture_contient_pii(self):
        """Le simulateur DOIT générer des PII (ils seront anonymisés par Spark)."""
        from kafka_producer_cayar_sn import gen_capture
        msg = gen_capture()
        assert 'pirogue_id' in msg, 'Le simulateur doit générer pirogue_id (PII)'
        assert 'nom_patron' in msg, 'Le simulateur doit générer nom_patron (PII)'
        assert msg['pirogue_id'].startswith('PIR_')

    def test_gen_capture_valeurs_physiques(self):
        """Les captures générées doivent être physiquement réalistes."""
        from kafka_producer_cayar_sn import gen_capture
        for _ in range(50):
            msg = gen_capture()
            assert msg['capture_kg'] >= 0,    'Capture ne peut pas être négative'
            assert msg['duree_mer_h'] >= 4,   'Sortie minimum 4 heures'
            assert msg['duree_mer_h'] <= 16,  'Sortie maximum 16 heures'
            assert msg['nb_pecheurs'] >= 3,   'Minimum 3 pêcheurs'
