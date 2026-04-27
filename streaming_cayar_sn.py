"""
streaming_cayar_sn.py — Pipeline Spark Streaming Cayar-SN
UADB Master 2 Big Data & IA | 2025-2026

Pipeline temps réel :
  1. Lecture Kafka (cayar_meteo_raw, cayar_captures_raw)
  2. Validation de schéma inline (Pandera → UDF Spark)
  3. Privacy Layer : SHA-256(pirogue_id + SALT) + drop PII
  4. Détection d'alertes météo (VERT / ORANGE / ROUGE)
  5. Agrégation zones de pêche (fenêtres glissantes 6h)
  6. Écriture HBase (alertes, zones optimales)
  7. Publication topics Kafka enrichis

Usage:
    spark-submit --master spark://spark-master:7077 streaming_cayar_sn.py
"""
import os
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sha2, concat, lit, from_json, to_json, struct,
    window, avg, sum as spark_sum, max as spark_max,
    when, coalesce, current_timestamp, udf, count
)
from pyspark.sql.types import (
    StructType, StructField, StringType, FloatType,
    IntegerType, BooleanType, TimestampType
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger('CayarStreaming')

# ── Configuration ────────────────────────────────────────────────────────────
KAFKA_SERVERS = os.environ.get('KAFKA_BOOTSTRAP', 'kafka:9092')
HBASE_HOST    = os.environ.get('HBASE_HOST', 'hbase')
SALT          = os.environ.get('CAYAR_SECRET_SALT', 'cayar_sn_salt_uadb_2025')

# Seuils d'alerte météo marine (source : ANACIM / réglementation pêche SN)
SEUIL_VENT_ROUGE   = 25.0   # nœuds
SEUIL_VENT_ORANGE  = 15.0   # nœuds
SEUIL_HOULE_ROUGE  = 3.0    # mètres
SEUIL_HOULE_ORANGE = 2.0    # mètres


# ── Schémas ──────────────────────────────────────────────────────────────────
SCHEMA_METEO = StructType([
    StructField('zone',             StringType(), True),
    StructField('vent_noeuds',      FloatType(),  True),
    StructField('houle_metres',     FloatType(),  True),
    StructField('temp_eau_celsius', FloatType(),  True),
    StructField('visibilite_km',    FloatType(),  True),
    StructField('direction_vent',   StringType(), True),
    StructField('pression_hpa',     FloatType(),  True),
    StructField('latitude',         FloatType(),  True),
    StructField('longitude',        FloatType(),  True),
    StructField('timestamp',        StringType(), True),
])

SCHEMA_CAPTURE = StructType([
    StructField('pirogue_id',   StringType(), True),   # PII — sera anonymisé
    StructField('nom_patron',   StringType(), True),   # PII — sera supprimé
    StructField('zone',         StringType(), True),
    StructField('espece',       StringType(), True),
    StructField('capture_kg',   FloatType(),  True),
    StructField('duree_mer_h',  FloatType(),  True),
    StructField('latitude',     FloatType(),  True),
    StructField('longitude',    FloatType(),  True),
    StructField('engin_peche',  StringType(), True),
    StructField('nb_pecheurs',  IntegerType(),True),
    StructField('timestamp',    StringType(), True),
])

# Zones valides (whitelist)
ZONES_VALIDES = {
    'CAYAR', 'SAINT_LOUIS', 'JOAL', 'MBOUR',
    'DAKAR_PORT', 'KAFOUNTINE', 'ZIGUINCHOR'
}
ESPECES_VALIDES = {'SARDINELLE', 'THIOF', 'YABOIS', 'CAPITAINE', 'SOLE', 'CREVETTE'}


# ── UDFs de validation ───────────────────────────────────────────────────────
@udf(returnType=BooleanType())
def valider_zone(zone: str) -> bool:
    """Valide que la zone est dans la liste officielle."""
    return zone in ZONES_VALIDES if zone else False


@udf(returnType=BooleanType())
def valider_espece(espece: str) -> bool:
    """Valide que l'espèce est connue du CRODT."""
    return espece in ESPECES_VALIDES if espece else False


@udf(returnType=BooleanType())
def valider_capture(capture_kg: float) -> bool:
    """Valide qu'une capture est dans les limites physiques réalistes."""
    if capture_kg is None:
        return False
    return 0.0 <= capture_kg <= 5000.0  # max pirogue artisanale ~5 tonnes


def create_spark_session() -> SparkSession:
    """Crée et configure la session Spark."""
    return (
        SparkSession.builder
        .appName('Cayar_SN_Streaming')
        .master(os.environ.get('SPARK_MASTER', 'local[*]'))
        # Fix RPC hostname resolution inside Docker — force loopback
        .config('spark.driver.host', 'localhost')
        .config('spark.driver.bindAddress', '0.0.0.0')
        .config('spark.sql.shuffle.partitions', '4')
        .config('spark.streaming.stopGracefullyOnShutdown', 'true')
        .config('spark.sql.streaming.checkpointLocation', '/tmp/cayar_checkpoints')
        .config('spark.jars.packages',
                'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3')
        .getOrCreate()
    )


def lire_meteo(spark: SparkSession):
    """Lit et transforme le flux météo marine depuis Kafka."""
    return (
        spark.readStream
        .format('kafka')
        .option('kafka.bootstrap.servers', KAFKA_SERVERS)
        .option('subscribe', 'cayar_meteo_raw')
        .option('startingOffsets', 'latest')
        .option('failOnDataLoss', 'false')
        .load()
        # ── Parsing JSON ──────────────────────────────────────────────
        .select(from_json(col('value').cast('string'), SCHEMA_METEO).alias('d'))
        .select('d.*')
        .withColumn('event_ts', current_timestamp())
        # ── Validation ────────────────────────────────────────────────
        .filter(valider_zone(col('zone')))
        .filter(col('vent_noeuds').isNotNull())
        .filter(col('houle_metres').isNotNull())
        # ── Classification alerte météo (3 niveaux ANACIM) ────────────
        .withColumn(
            'alerte_securite',
            when(
                (coalesce('vent_noeuds', lit(0.0)) > SEUIL_VENT_ROUGE) |
                (coalesce('houle_metres', lit(0.0)) > SEUIL_HOULE_ROUGE),
                lit('ROUGE')
            ).when(
                (coalesce('vent_noeuds', lit(0.0)) > SEUIL_VENT_ORANGE) |
                (coalesce('houle_metres', lit(0.0)) > SEUIL_HOULE_ORANGE),
                lit('ORANGE')
            ).otherwise(lit('VERT'))
        )
        # ── Indice de danger composite (0-100) ────────────────────────
        .withColumn(
            'indice_danger',
            (
                coalesce('vent_noeuds', lit(0.0)) / SEUIL_VENT_ROUGE * 50 +
                coalesce('houle_metres', lit(0.0)) / SEUIL_HOULE_ROUGE * 50
            ).cast('integer')
        )
    )


def lire_captures(spark: SparkSession):
    """
    Lit le flux captures depuis Kafka.
    PRIVACY LAYER : Anonymise pirogue_id + supprime nom_patron.
    """
    return (
        spark.readStream
        .format('kafka')
        .option('kafka.bootstrap.servers', KAFKA_SERVERS)
        .option('subscribe', 'cayar_captures_raw')
        .option('startingOffsets', 'latest')
        .option('failOnDataLoss', 'false')
        .load()
        # ── Parsing JSON ──────────────────────────────────────────────
        .select(from_json(col('value').cast('string'), SCHEMA_CAPTURE).alias('d'))
        .select('d.*')
        .withColumn('event_ts', current_timestamp())
        # ── Validation ────────────────────────────────────────────────
        .filter(valider_zone(col('zone')))
        .filter(valider_espece(col('espece')))
        .filter(valider_capture(col('capture_kg')))
        # ── PRIVACY LAYER : Anonymisation SHA-256 ─────────────────────
        .withColumn(
            'pirogue_secure',
            sha2(concat(col('pirogue_id'), lit(SALT)), 256)
        )
        # ── Suppression définitive des PII ────────────────────────────
        .drop('pirogue_id', 'nom_patron')
        # ── Calcul du rendement par sortie ────────────────────────────
        .withColumn(
            'rendement_kg_h',
            coalesce('capture_kg', lit(0.0)) /
            when(coalesce('duree_mer_h', lit(0.0)) > 0, col('duree_mer_h')).otherwise(lit(1.0))
        )
    )


def agreger_zones(captures_df):
    """
    Agrège les captures par zone/espèce sur des fenêtres glissantes de 6h
    (slide de 1h) pour identifier les zones de pêche optimales.
    """
    return (
        captures_df
        .withWatermark('event_ts', '1 hour')
        .groupBy(
            window('event_ts', '6 hours', '1 hour'),
            'zone',
            'espece'
        )
        .agg(
            avg('capture_kg').alias('capture_moy_kg'),
            spark_sum('capture_kg').alias('capture_totale_kg'),
            avg('duree_mer_h').alias('duree_moy_h'),
            avg('rendement_kg_h').alias('rendement_moy_kg_h'),
            count('pirogue_secure').alias('nb_pirogues'),
            avg('nb_pecheurs').alias('nb_pecheurs_moy'),
        )
        .withColumn(
            'score_zone',
            (
                coalesce('rendement_moy_kg_h', lit(0.0)) * 0.6 +
                coalesce('capture_moy_kg', lit(0.0)) / 500.0 * 0.4
            )
        )
    )


def ecrire_hbase_alertes(batch_df, batch_id: int) -> None:
    """
    Foreachs batch : écrit les alertes ORANGE/ROUGE dans HBase.
    Appliqué uniquement sur les messages d'alerte non-VERT.
    """
    try:
        import happybase
        conn = happybase.Connection(HBASE_HOST, port=9090, timeout=10000)
        conn.open()
        table = conn.table(b'cayar:alertes_securite')

        alertes = batch_df.filter(col('alerte_securite') != 'VERT').collect()
        for row in alertes:
            row_key = f"{row['zone']}_{row['event_ts'].strftime('%Y%m%d%H%M%S')}".encode()
            table.put(row_key, {
                b'meta:zone':            row['zone'].encode(),
                b'meta:alerte':          row['alerte_securite'].encode(),
                b'meta:ts':              str(row['event_ts']).encode(),
                b'data:vent_noeuds':     str(row['vent_noeuds']).encode(),
                b'data:houle_metres':    str(row['houle_metres']).encode(),
                b'data:indice_danger':   str(row['indice_danger']).encode(),
                b'data:direction_vent':  (row.get('direction_vent') or '').encode(),
            })
        conn.close()
        logger.info(f'Batch {batch_id}: {len(alertes)} alertes écrites dans HBase')
    except Exception as e:
        logger.error(f'Erreur écriture HBase alertes: {e}')


def ecrire_hbase_zones(batch_df, batch_id: int) -> None:
    """Foreachs batch : met à jour les zones recommandées dans HBase."""
    try:
        import happybase
        conn = happybase.Connection(HBASE_HOST, port=9090, timeout=10000)
        conn.open()
        table = conn.table(b'cayar:zones_recommandees')

        rows = batch_df.collect()
        for row in rows:
            row_key = f"{row['zone']}_{row['espece']}".encode()
            table.put(row_key, {
                b'meta:zone':              row['zone'].encode(),
                b'meta:espece':            row['espece'].encode(),
                b'predict:capture_moy':    str(round(float(row['capture_moy_kg'] or 0), 1)).encode(),
                b'predict:rendement':      str(round(float(row['rendement_moy_kg_h'] or 0), 2)).encode(),
                b'predict:score':          str(round(float(row['score_zone'] or 0), 3)).encode(),
                b'stats:nb_pirogues':      str(int(row['nb_pirogues'] or 0)).encode(),
                b'stats:capture_totale':   str(round(float(row['capture_totale_kg'] or 0), 1)).encode(),
                b'predict:ts':             str(row['window']['start']).encode(),
            })
        conn.close()
        logger.info(f'Batch {batch_id}: {len(rows)} zones mises à jour dans HBase')
    except Exception as e:
        logger.error(f'Erreur écriture HBase zones: {e}')


def main():
    """Point d'entrée principal du pipeline Spark Streaming."""
    spark = create_spark_session()
    spark.sparkContext.setLogLevel('WARN')

    logger.info('Démarrage pipeline Cayar-SN Streaming...')

    # ── Lecture des sources ───────────────────────────────────────────────────
    meteo_df    = lire_meteo(spark)
    captures_df = lire_captures(spark)
    zones_df    = agreger_zones(captures_df)

    # ── Écriture Q1 : Alertes météo → Kafka topic enrichi ────────────────────
    q1 = (
        meteo_df
        .select(to_json(struct('*')).alias('value'))
        .writeStream
        .format('kafka')
        .option('kafka.bootstrap.servers', KAFKA_SERVERS)
        .option('topic', 'cayar_alerts')
        .option('checkpointLocation', '/tmp/cayar_meteo_ckpt')
        .outputMode('append')
        .start()
    )

    # ── Écriture Q2 : Alertes ROUGE/ORANGE → HBase ───────────────────────────
    q2 = (
        meteo_df
        .writeStream
        .foreachBatch(ecrire_hbase_alertes)
        .option('checkpointLocation', '/tmp/cayar_hbase_alertes_ckpt')
        .outputMode('append')
        .start()
    )

    # ── Écriture Q3 : Zones agrégées → Kafka topic ───────────────────────────
    q3 = (
        zones_df
        .select(to_json(struct('*')).alias('value'))
        .writeStream
        .format('kafka')
        .option('kafka.bootstrap.servers', KAFKA_SERVERS)
        .option('topic', 'cayar_zones_agg')
        .option('checkpointLocation', '/tmp/cayar_zones_ckpt')
        .outputMode('update')
        .start()
    )

    # ── Écriture Q4 : Zones → HBase ──────────────────────────────────────────
    q4 = (
        zones_df
        .writeStream
        .foreachBatch(ecrire_hbase_zones)
        .option('checkpointLocation', '/tmp/cayar_hbase_zones_ckpt')
        .outputMode('update')
        .start()
    )

    logger.info('Pipeline Cayar-SN démarré — 4 flux actifs')
    logger.info('Topics produits: cayar_alerts, cayar_zones_agg')
    logger.info('HBase: cayar:alertes_securite, cayar:zones_recommandees')

    # Attendre que n'importe quel flux se termine (ou soit interrompu)
    spark.streams.awaitAnyTermination()


if __name__ == '__main__':
    main()
