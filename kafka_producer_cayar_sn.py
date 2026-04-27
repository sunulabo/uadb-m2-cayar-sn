"""
kafka_producer_cayar_sn.py — Simulateur de Données Cayar-SN
UADB Master 2 Big Data & IA | 2025-2026

Simule en temps réel :
  - Conditions météo marines (vent, houle, température)
  - Captures de pirogues artisanales (zone, espèce, poids)

Les données sont calées sur les réalités de la pêche artisanale sénégalaise
(CRODT, ANACIM). Les champs PII (nom_patron, pirogue_id) seront
anonymisés par la Privacy Layer Spark (streaming_cayar_sn.py).

Topics Kafka produits:
  - cayar_meteo_raw    : données météo marine brutes
  - cayar_captures_raw : données captures brutes (avec PII)

Usage:
    python kafka_producer_cayar_sn.py
    python kafka_producer_cayar_sn.py --bootstrap localhost:29092 --interval 3
"""
import argparse
import json
import logging
import random
import time
import uuid
from datetime import datetime

import numpy as np
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s — %(name)s — %(levelname)s — %(message)s'
)
logger = logging.getLogger('CayarProducer')

# ── Seed pour reproductibilité ───────────────────────────────────────────────
random.seed(42)
np.random.seed(42)

# ── Zones de pêche artisanale sénégalaise ───────────────────────────────────
ZONES_MER = [
    'CAYAR', 'SAINT_LOUIS', 'JOAL', 'MBOUR',
    'DAKAR_PORT', 'KAFOUNTINE', 'ZIGUINCHOR'
]

# Coordonnées GPS approximatives des zones (lat, lon)
GPS_ZONES = {
    'CAYAR':       (14.92, -17.16),
    'SAINT_LOUIS': (16.01, -16.50),
    'JOAL':        (14.16, -16.85),
    'MBOUR':       (14.40, -16.96),
    'DAKAR_PORT':  (14.67, -17.43),
    'KAFOUNTINE':  (12.86, -16.73),
    'ZIGUINCHOR':  (12.55, -16.27),
}

# Espèces ciblées par la pêche artisanale sénégalaise (CRODT)
ESPECES = ['SARDINELLE', 'THIOF', 'YABOIS', 'CAPITAINE', 'SOLE', 'CREVETTE']

# ── Abondance saisonnière (source : CRODT/ISRA) ──────────────────────────────
# Saison froide (nov-mars) = upwelling = meilleure pêche côtière
# Saison chaude (juin-oct) = eaux tropicales = espèces profondes
ABONDANCE_SAISON = {
    'SARDINELLE': lambda m: 1.5 if m in [11, 12, 1, 2, 3] else 0.7,
    'THIOF':      lambda m: 1.2 if m in [10, 11, 12, 1, 2] else 0.8,
    'YABOIS':     lambda m: 1.0,  # stable toute l'année
    'CAPITAINE':  lambda m: 1.3 if m in [6, 7, 8, 9] else 0.6,
    'SOLE':       lambda m: 1.1,
    'CREVETTE':   lambda m: 1.4 if m in [3, 4, 5] else 0.5,
}

# Profils météo par zone (vitesse de vent de base en nœuds)
PROFILS_VENT_ZONE = {
    'SAINT_LOUIS': 14,   # Exposition maximale aux alizés
    'CAYAR':       12,
    'DAKAR_PORT':  10,
    'MBOUR':       9,
    'JOAL':        8,
    'KAFOUNTINE':  7,
    'ZIGUINCHOR':  6,    # Abrité par la Casamance
}


def get_vent_base(zone: str, mois: int) -> float:
    """
    Calcule le vent de base selon la zone et la saison.
    Harmattan (nov-mars): vents forts du nord-est.
    """
    base = PROFILS_VENT_ZONE.get(zone, 10)
    # Harmattan amplifie les vents côtiers de 30%
    if mois in [11, 12, 1, 2, 3]:
        base = base * 1.3
    return base


def gen_meteo_marine(zone: str = None) -> dict:
    """
    Génère un message de conditions météo marine simulées.

    Champs produits:
        zone, vent_noeuds, houle_metres, temp_eau_celsius,
        visibilite_km, direction_vent, pression_hpa, timestamp
    """
    if zone is None:
        zone = random.choice(ZONES_MER)

    maintenant = datetime.utcnow()
    mois = maintenant.month

    vent_base = get_vent_base(zone, mois)
    lat_base, lon_base = GPS_ZONES[zone]

    return {
        'zone':             zone,
        'vent_noeuds':      round(max(0.0, float(np.random.normal(vent_base, 4))), 1),
        'houle_metres':     round(max(0.0, float(np.random.normal(1.2, 0.6))), 2),
        'temp_eau_celsius': round(float(np.random.normal(24.0 - (mois in [1, 2, 3]) * 4, 2)), 1),
        'visibilite_km':    round(random.uniform(2.0, 30.0), 1),
        'direction_vent':   random.choice(['N', 'NE', 'NO', 'NNE', 'NNO', 'ENE']),
        'pression_hpa':     round(float(np.random.normal(1013.0, 5.0)), 1),
        'latitude':         round(lat_base + float(np.random.normal(0, 0.05)), 4),
        'longitude':        round(lon_base + float(np.random.normal(0, 0.05)), 4),
        'timestamp':        maintenant.strftime('%Y-%m-%dT%H:%M:%SZ'),
    }


def gen_capture(zone: str = None) -> dict:
    """
    Génère un message de capture de pirogue simulé.

    ATTENTION: Contient des champs PII (pirogue_id, nom_patron).
    Ces champs seront anonymisés/supprimés par la Privacy Layer Spark.

    Champs produits:
        pirogue_id (PII), nom_patron (PII), zone, espece,
        capture_kg, duree_mer_h, latitude, longitude,
        engin_peche, nb_pecheurs, timestamp
    """
    if zone is None:
        zone = random.choice(ZONES_MER)

    espece = random.choice(ESPECES)
    maintenant = datetime.utcnow()
    mois = maintenant.month
    factor = ABONDANCE_SAISON[espece](mois)
    lat_base, lon_base = GPS_ZONES[zone]

    return {
        # ── Champs PII — seront anonymisés par Spark ──────────────────
        'pirogue_id':   f'PIR_{uuid.uuid4().hex[:8].upper()}',
        'nom_patron':   f'Patron_{uuid.uuid4().hex[:4]}',
        # ── Données opérationnelles ────────────────────────────────────
        'zone':         zone,
        'espece':       espece,
        'capture_kg':   round(max(0.0, float(np.random.normal(250 * factor, 80))), 1),
        'duree_mer_h':  round(random.uniform(4.0, 16.0), 1),
        'latitude':     round(lat_base + float(np.random.normal(0, 0.2)), 4),
        'longitude':    round(lon_base + float(np.random.normal(0, 0.2)), 4),
        'engin_peche':  random.choice(['FILET_TOURNANT', 'LIGNE', 'CASIER', 'SENNE_DE_PLAGE']),
        'nb_pecheurs':  random.randint(3, 15),
        'timestamp':    maintenant.strftime('%Y-%m-%dT%H:%M:%SZ'),
    }


def create_producer(bootstrap_servers: str, retries: int = 10) -> KafkaProducer:
    """Crée le producteur Kafka avec retry."""
    for attempt in range(retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=[bootstrap_servers],
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
                acks='all',
                retries=3,
                request_timeout_ms=30000,
            )
            logger.info(f'Producteur Kafka connecté à {bootstrap_servers} ✓')
            return producer
        except NoBrokersAvailable:
            logger.warning(f'Kafka non disponible, tentative {attempt+1}/{retries} dans 5s...')
            time.sleep(5)
    raise RuntimeError(f'Impossible de se connecter à Kafka après {retries} tentatives')


def run(bootstrap_servers: str = 'localhost:29092', interval: float = 5.0) -> None:
    """
    Boucle principale du simulateur.
    Produit des données météo pour toutes les zones + une capture aléatoire
    toutes les `interval` secondes.
    """
    producer = create_producer(bootstrap_servers)
    logger.info('Simulateur Cayar-SN démarré ✓')
    logger.info(f'Topics: cayar_meteo_raw | cayar_captures_raw')
    logger.info(f'Intervalle: {interval}s')

    compteur_meteo = 0
    compteur_captures = 0

    try:
        while True:
            # ── Météo marine : une mesure par zone ────────────────────
            for zone in ZONES_MER:
                msg = gen_meteo_marine(zone)
                producer.send('cayar_meteo_raw', msg)
                compteur_meteo += 1

            # ── Capture : une pirogue aléatoire ───────────────────────
            msg_capt = gen_capture()
            producer.send('cayar_captures_raw', msg_capt)
            compteur_captures += 1

            producer.flush()

            if (compteur_captures % 10) == 0:
                logger.info(
                    f'Statistiques — météo: {compteur_meteo} msg | '
                    f'captures: {compteur_captures} msg'
                )

            time.sleep(interval)

    except KeyboardInterrupt:
        logger.info('\nSimulateur arrêté par l\'utilisateur')
        producer.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Simulateur Cayar-SN')
    parser.add_argument('--bootstrap', default='localhost:29092', help='Kafka bootstrap servers')
    parser.add_argument('--interval', type=float, default=5.0, help='Intervalle en secondes')
    args = parser.parse_args()

    run(bootstrap_servers=args.bootstrap, interval=args.interval)
