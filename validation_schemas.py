"""
validation_schemas.py — Schémas de Validation Pandera Cayar-SN
UADB Master 2 Big Data & IA | 2025-2026

Définit les schémas de validation pour :
  - Données météo marines (ANACIM)
  - Données de captures (CRODT)

Les schémas Pandera sont utilisés :
  1. Dans les tests pytest (tests/test_schemas.py)
  2. Dans le batch processing pour valider les données Gold Layer

Usage:
    from validation_schemas import valider_meteo, valider_captures
    df_valide = valider_meteo(df_brut)
"""
import pandas as pd
import pandera as pa
from pandera import Column, DataFrameSchema, Check, Index
from pandera.typing import DataFrame, Series
import logging

logger = logging.getLogger('CayarValidation')

# ── Constantes domaine ───────────────────────────────────────────────────────
ZONES_VALIDES   = {'CAYAR', 'SAINT_LOUIS', 'JOAL', 'MBOUR',
                   'DAKAR_PORT', 'KAFOUNTINE', 'ZIGUINCHOR'}
ESPECES_VALIDES = {'SARDINELLE', 'THIOF', 'YABOIS', 'CAPITAINE', 'SOLE', 'CREVETTE'}
ALERTES_VALIDES = {'VERT', 'ORANGE', 'ROUGE'}
ENGINS_VALIDES  = {'FILET_TOURNANT', 'LIGNE', 'CASIER', 'SENNE_DE_PLAGE'}

# Limites géographiques Sénégal (mer EEZ)
LAT_MIN, LAT_MAX = 11.5, 17.0
LON_MIN, LON_MAX = -18.0, -15.0

# ── Schéma Météo Marine ──────────────────────────────────────────────────────
SCHEMA_METEO = DataFrameSchema(
    columns={
        'zone': Column(
            str,
            checks=Check.isin(ZONES_VALIDES),
            nullable=False,
            description='Zone de pêche officielle'
        ),
        'vent_noeuds': Column(
            float,
            checks=[
                Check.greater_than_or_equal_to(0.0),
                Check.less_than_or_equal_to(80.0),   # jamais > 80 nœuds sur côte SN
            ],
            nullable=False,
            description='Vitesse du vent en nœuds'
        ),
        'houle_metres': Column(
            float,
            checks=[
                Check.greater_than_or_equal_to(0.0),
                Check.less_than_or_equal_to(15.0),
            ],
            nullable=False,
            description='Hauteur de houle en mètres'
        ),
        'temp_eau_celsius': Column(
            float,
            checks=[
                Check.greater_than_or_equal_to(15.0),  # upwelling froid min
                Check.less_than_or_equal_to(35.0),
            ],
            nullable=True,
            description='Température de l\'eau en Celsius'
        ),
        'visibilite_km': Column(
            float,
            checks=[
                Check.greater_than_or_equal_to(0.0),
                Check.less_than_or_equal_to(50.0),
            ],
            nullable=True,
        ),
        'latitude': Column(
            float,
            checks=[
                Check.greater_than_or_equal_to(LAT_MIN),
                Check.less_than_or_equal_to(LAT_MAX),
            ],
            nullable=True,
        ),
        'longitude': Column(
            float,
            checks=[
                Check.greater_than_or_equal_to(LON_MIN),
                Check.less_than_or_equal_to(LON_MAX),
            ],
            nullable=True,
        ),
        'timestamp': Column(str, nullable=False),
    },
    checks=[
        # Cohérence : alerte ROUGE implique vent fort OU houle forte
        Check(
            lambda df: ~(
                (df['alerte_securite'] == 'ROUGE') &
                (df['vent_noeuds'] < 15) &
                (df['houle_metres'] < 2)
            ) if 'alerte_securite' in df.columns else True,
            error='Incohérence alerte ROUGE avec conditions clémentes'
        ),
    ],
    coerce=True,
    strict=False,  # Tolérer les colonnes supplémentaires (event_ts, alerte_securite...)
    name='MeteoMarineSchema',
)


# ── Schéma Captures (version anonymisée — sans PII) ─────────────────────────
SCHEMA_CAPTURE_ANONYME = DataFrameSchema(
    columns={
        'pirogue_secure': Column(
            str,
            checks=Check(
                lambda s: s.str.len() == 64,
                element_wise=True,
                error='Hash SHA-256 invalide (doit faire 64 caractères)'
            ),
            nullable=False,
            description='Hash SHA-256 anonymisé du pirogue_id'
        ),
        'zone': Column(
            str,
            checks=Check.isin(ZONES_VALIDES),
            nullable=False,
        ),
        'espece': Column(
            str,
            checks=Check.isin(ESPECES_VALIDES),
            nullable=False,
        ),
        'capture_kg': Column(
            float,
            checks=[
                Check.greater_than_or_equal_to(0.0),
                Check.less_than_or_equal_to(5000.0),  # capacité max pirogue artisanale
            ],
            nullable=False,
        ),
        'duree_mer_h': Column(
            float,
            checks=[
                Check.greater_than_or_equal_to(0.5),  # minimum 30 minutes
                Check.less_than_or_equal_to(24.0),    # maximum 24h
            ],
            nullable=False,
        ),
        'rendement_kg_h': Column(
            float,
            checks=Check.greater_than_or_equal_to(0.0),
            nullable=True,
        ),
        'latitude': Column(
            float,
            checks=[
                Check.greater_than_or_equal_to(LAT_MIN),
                Check.less_than_or_equal_to(LAT_MAX),
            ],
            nullable=True,
        ),
        'longitude': Column(
            float,
            checks=[
                Check.greater_than_or_equal_to(LON_MIN),
                Check.less_than_or_equal_to(LON_MAX),
            ],
            nullable=True,
        ),
        'timestamp': Column(str, nullable=False),
    },
    checks=[
        # Vérification qu'aucun PII ne subsiste
        Check(
            lambda df: 'pirogue_id' not in df.columns,
            error='VIOLATION PRIVACY: colonne pirogue_id (PII) détectée dans le DataFrame'
        ),
        Check(
            lambda df: 'nom_patron' not in df.columns,
            error='VIOLATION PRIVACY: colonne nom_patron (PII) détectée dans le DataFrame'
        ),
    ],
    coerce=True,
    strict=False,
    name='CaptureAnonymiseeSchema',
)


def valider_meteo(df: pd.DataFrame) -> pd.DataFrame:
    """
    Valide et nettoie un DataFrame de données météo marines.

    Args:
        df: DataFrame brut depuis Kafka

    Returns:
        DataFrame validé et coercé

    Raises:
        pandera.errors.SchemaError: si les données ne respectent pas le schéma
    """
    try:
        df_valide = SCHEMA_METEO.validate(df, lazy=True)
        logger.info(f'Validation météo OK: {len(df_valide)} lignes valides')
        return df_valide
    except pa.errors.SchemaErrors as e:
        logger.error(f'Erreurs de validation météo:\n{e.failure_cases}')
        # Retourner les lignes valides uniquement (stratégie gracieuse)
        lignes_invalides = e.failure_cases['index'].dropna().unique()
        df_filtre = df.drop(index=lignes_invalides, errors='ignore')
        logger.warning(f'{len(lignes_invalides)} lignes rejetées, {len(df_filtre)} conservées')
        return df_filtre


def valider_captures(df: pd.DataFrame) -> pd.DataFrame:
    """
    Valide un DataFrame de captures anonymisées.
    Vérifie l'absence de PII et la cohérence des données.

    Args:
        df: DataFrame anonymisé depuis le pipeline Spark

    Returns:
        DataFrame validé

    Raises:
        pandera.errors.SchemaError: si des PII sont détectés
    """
    # Vérification de sécurité PII AVANT validation complète
    if 'pirogue_id' in df.columns or 'nom_patron' in df.columns:
        raise pa.errors.SchemaError(
            SCHEMA_CAPTURE_ANONYME,
            df,
            'VIOLATION CRITIQUE: PII non anonymisés détectés dans le DataFrame!'
        )

    try:
        df_valide = SCHEMA_CAPTURE_ANONYME.validate(df, lazy=True)
        logger.info(f'Validation captures OK: {len(df_valide)} lignes valides')
        return df_valide
    except pa.errors.SchemaErrors as e:
        logger.error(f'Erreurs de validation captures:\n{e.failure_cases}')
        lignes_invalides = e.failure_cases['index'].dropna().unique()
        df_filtre = df.drop(index=lignes_invalides, errors='ignore')
        logger.warning(f'{len(lignes_invalides)} lignes rejetées, {len(df_filtre)} conservées')
        return df_filtre
