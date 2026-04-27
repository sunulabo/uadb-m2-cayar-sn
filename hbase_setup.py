"""
hbase_setup.py — Tables HBase Cayar-SN
UADB Master 2 Big Data & IA | 2025-2026

Crée les 3 tables HBase du projet.
À exécuter UNE SEULE FOIS avant le démarrage du pipeline.

Utilisation :
    python hbase_setup.py
"""
import happybase
import logging
import sys

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s — %(name)s — %(levelname)s — %(message)s'
)
logger = logging.getLogger('HBaseSetup')


# ── Définition des tables ────────────────────────────────────────────────────
TABLES = {
    'cayar:conditions_mer': {
        # Conditions météo marine en temps réel (vent, houle, temp eau)
        'meta': {'max_versions': 1},
        'data': {'max_versions': 5},
    },
    'cayar:alertes_securite': {
        # Alertes vent/houle par zone (TTL 12h)
        # RowKey: zone_timestamp
        'meta': {'max_versions': 1, 'time_to_live': 43200},  # 12h en secondes
        'alert': {'max_versions': 3},
    },
    'cayar:zones_recommandees': {
        # Carte des zones de pêche optimales par espèce
        # RowKey: zone_espece
        'meta':    {'max_versions': 1},
        'predict': {'max_versions': 10},
        'stats':   {'max_versions': 5},
    },
}


def create_cayar_sn_tables(host: str = 'hbase', port: int = 9090) -> bool:
    """
    Crée toutes les tables HBase nécessaires au projet Cayar-SN.

    Paramètres :
        host: Hôte HBase (défaut: 'hbase' pour Docker)
        port: Port Thrift HBase (défaut: 9090)

    Retourne :
        True si toutes les tables sont créées, False sinon
    """
    try:
        logger.info(f'Connexion à HBase: {host}:{port}')
        conn = happybase.Connection(host, port=port, timeout=10000)
        conn.open()
        logger.info('Connexion HBase établie ✓')

        # Récupérer les tables existantes
        existantes = [t.decode() for t in conn.tables()]
        logger.info(f'Tables existantes: {existantes}')

        for nom, familles in TABLES.items():
            if nom in existantes:
                logger.info(f'Table {nom} déjà existante — ignorée')
                continue

            conn.create_table(nom, familles)
            logger.info(f'Table {nom} créée ✓')

        conn.close()
        logger.info('Initialisation HBase terminée ✓')
        return True

    except Exception as e:
        logger.error(f'Erreur HBase: {e}')
        return False


def verify_tables(host: str = 'hbase', port: int = 9090) -> None:
    """Vérifie que toutes les tables existent et sont accessibles."""
    try:
        conn = happybase.Connection(host, port=port, timeout=10000)
        conn.open()
        tables = [t.decode() for t in conn.tables()]
        logger.info(f'\n── Vérification des tables Cayar-SN ──')
        for nom in TABLES:
            status = '✓' if nom in tables else '✗ MANQUANTE'
            logger.info(f'  {nom}: {status}')
        conn.close()
    except Exception as e:
        logger.error(f'Erreur vérification: {e}')


if __name__ == '__main__':
    host = 'hbase'
    port = 9090

    # Permettre la surcharge via arguments CLI
    if len(sys.argv) >= 2:
        host = sys.argv[1]
    if len(sys.argv) >= 3:
        port = int(sys.argv[2])

    success = create_cayar_sn_tables(host, port)
    verify_tables(host, port)

    if not success:
        logger.error('Initialisation échouée')
        sys.exit(1)
    else:
        logger.info('Cayar-SN HBase prêt !')
        sys.exit(0)
