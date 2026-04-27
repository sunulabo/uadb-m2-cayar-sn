"""
models/train_zone_optimale.py — Entraînement ML Cayar-SN
UADB Master 2 Big Data & IA | 2025-2026

Modèle : Random Forest (MLlib Spark)
Objectif : Prédire la zone de pêche optimale par espèce

Features utilisées :
  - Conditions météo (vent, houle, température)
  - Saison (mois, coefficient saisonnier)
  - Historique captures par zone/espèce

Métriques :
  - RMSE (régression capture_kg)
  - F1 / Recall (classification zone optimale)

Enregistrement : MLflow

Usage:
    spark-submit --master spark://spark-master:7077 models/train_zone_optimale.py
"""
import os
import logging
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, month, when, coalesce, lit
from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    StringIndexer, VectorAssembler, StandardScaler, OneHotEncoder
)
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import (
    MulticlassClassificationEvaluator,
    RegressionEvaluator
)
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger('CayarML')

# ── Configuration ────────────────────────────────────────────────────────────
HIVE_HOST    = os.environ.get('HIVE_HOST', 'hive-metastore')
MLFLOW_URI   = os.environ.get('MLFLOW_TRACKING_URI', 'http://localhost:5000')
MODEL_OUTPUT = '/opt/models/rf_zone_optimale'
RANDOM_STATE = 42


def create_spark_session() -> SparkSession:
    """Crée la session Spark avec support Hive et MLflow."""
    return (
        SparkSession.builder
        .appName('CayarSN_RF_Training')
        .config('spark.sql.shuffle.partitions', '8')
        .config('spark.serializer', 'org.apache.spark.serializer.KryoSerializer')
        .enableHiveSupport()
        .getOrCreate()
    )


def charger_donnees(spark: SparkSession):
    """
    Charge et prépare les données depuis Hive.
    Joint captures historiques + conditions météo + stocks CRODT.
    """
    logger.info('Chargement des données depuis Hive cayar_sn...')

    captures = spark.sql("""
        SELECT
            c.zone,
            c.espece,
            c.capture_kg,
            c.duree_mer_h,
            c.rendement_kg_h,
            c.engin_peche,
            c.nb_pecheurs,
            MONTH(TO_DATE(c.date_obs)) AS mois,
            -- Indicateur saisonnalité (saison froide = meilleure pêche)
            CASE
                WHEN MONTH(TO_DATE(c.date_obs)) IN (11,12,1,2,3) THEN 1.0
                ELSE 0.5
            END AS coef_saison,
            -- Jointure météo
            COALESCE(m.vent_moy, 10.0)   AS vent_moyen,
            COALESCE(m.houle_moy, 1.5)   AS houle_moyenne,
            COALESCE(m.vent_max, 15.0)   AS vent_max,
            -- Label pour classification : zone recommandée si rendement top 25%
            CASE
                WHEN c.rendement_kg_h > 25 THEN 'OPTIMALE'
                WHEN c.rendement_kg_h > 12 THEN 'CORRECTE'
                ELSE 'FAIBLE'
            END AS categorie_zone
        FROM cayar_sn.captures_historique c
        LEFT JOIN cayar_sn.vue_securite_maritime m ON c.zone = m.zone
        WHERE c.capture_kg > 0
          AND c.duree_mer_h > 0
          AND c.zone IS NOT NULL
          AND c.espece IS NOT NULL
    """)

    n = captures.count()
    logger.info(f'Dataset chargé: {n} enregistrements')

    if n < 100:
        logger.warning('Dataset trop petit pour un entraînement fiable. Génération de données synthétiques...')
        captures = generer_donnees_synthetiques(spark)

    return captures


def generer_donnees_synthetiques(spark: SparkSession):
    """
    Génère un dataset synthétique réaliste pour démonstration.
    Basé sur les réalités de la pêche artisanale sénégalaise (CRODT).
    """
    import random
    import numpy as np

    random.seed(RANDOM_STATE)
    np.random.seed(RANDOM_STATE)

    ZONES = ['CAYAR', 'SAINT_LOUIS', 'JOAL', 'MBOUR', 'DAKAR_PORT', 'KAFOUNTINE', 'ZIGUINCHOR']
    ESPECES = ['SARDINELLE', 'THIOF', 'YABOIS', 'CAPITAINE', 'SOLE', 'CREVETTE']
    ENGINS = ['FILET_TOURNANT', 'LIGNE', 'CASIER', 'SENNE_DE_PLAGE']

    ABONDANCE = {
        'SARDINELLE': lambda m: 1.5 if m in [11,12,1,2,3] else 0.7,
        'THIOF':      lambda m: 1.2 if m in [10,11,12,1,2] else 0.8,
        'YABOIS':     lambda m: 1.0,
        'CAPITAINE':  lambda m: 1.3 if m in [6,7,8,9] else 0.6,
        'SOLE':       lambda m: 1.1,
        'CREVETTE':   lambda m: 1.4 if m in [3,4,5] else 0.5,
    }

    records = []
    for _ in range(2000):
        zone   = random.choice(ZONES)
        espece = random.choice(ESPECES)
        mois   = random.randint(1, 12)
        factor = ABONDANCE[espece](mois)
        duree  = round(random.uniform(4, 16), 1)
        cap    = round(max(0, np.random.normal(250 * factor, 80)), 1)
        rend   = round(cap / duree, 2) if duree > 0 else 0
        vent   = round(max(0, np.random.normal(12 if mois in [11,12,1,2,3] else 8, 4)), 1)
        houle  = round(max(0, np.random.normal(1.2, 0.6)), 2)

        cat = 'OPTIMALE' if rend > 25 else ('CORRECTE' if rend > 12 else 'FAIBLE')

        records.append((
            zone, espece, float(cap), float(duree), float(rend),
            random.choice(ENGINS), random.randint(3, 15),
            mois, 1.0 if mois in [11,12,1,2,3] else 0.5,
            float(vent), float(houle), float(vent * 1.3), cat
        ))

    schema_cols = [
        'zone', 'espece', 'capture_kg', 'duree_mer_h', 'rendement_kg_h',
        'engin_peche', 'nb_pecheurs', 'mois', 'coef_saison',
        'vent_moyen', 'houle_moyenne', 'vent_max', 'categorie_zone'
    ]
    df = spark.createDataFrame(records, schema_cols)
    logger.info(f'Dataset synthétique généré: {df.count()} enregistrements')
    return df


def preparer_pipeline_ml(df):
    """
    Construit le pipeline ML Spark :
      - Encodage des variables catégorielles (zone, espece, engin)
      - Assemblage des features
      - StandardScaler
      - Random Forest Classifier (catégorie zone)
      - Random Forest Regressor (prédiction capture_kg)
    """
    # ── Encodage catégoriel ───────────────────────────────────────────────────
    idx_zone   = StringIndexer(inputCol='zone',        outputCol='zone_idx',   handleInvalid='keep')
    idx_espece = StringIndexer(inputCol='espece',      outputCol='espece_idx', handleInvalid='keep')
    idx_engin  = StringIndexer(inputCol='engin_peche', outputCol='engin_idx',  handleInvalid='keep')
    idx_label  = StringIndexer(inputCol='categorie_zone', outputCol='label',   handleInvalid='keep')

    ohe_zone   = OneHotEncoder(inputCol='zone_idx',   outputCol='zone_ohe')
    ohe_espece = OneHotEncoder(inputCol='espece_idx', outputCol='espece_ohe')
    ohe_engin  = OneHotEncoder(inputCol='engin_idx',  outputCol='engin_ohe')

    # ── Assemblage des features ───────────────────────────────────────────────
    feature_cols = [
        'zone_ohe', 'espece_ohe', 'engin_ohe',
        'vent_moyen', 'houle_moyenne', 'vent_max',
        'mois', 'coef_saison', 'nb_pecheurs',
        'duree_mer_h',
    ]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol='features_raw', handleInvalid='skip')
    scaler    = StandardScaler(inputCol='features_raw', outputCol='features', withStd=True, withMean=False)

    # ── Modèle de classification ──────────────────────────────────────────────
    rf_clf = RandomForestClassifier(
        featuresCol='features',
        labelCol='label',
        numTrees=100,
        maxDepth=8,
        seed=RANDOM_STATE,
        featureSubsetStrategy='auto',
    )

    # ── Pipeline classification ───────────────────────────────────────────────
    pipeline_clf = Pipeline(stages=[
        idx_zone, idx_espece, idx_engin, idx_label,
        ohe_zone, ohe_espece, ohe_engin,
        assembler, scaler, rf_clf
    ])

    return pipeline_clf


def evaluer_modele(predictions, label_col: str = 'label') -> dict:
    """Évalue le modèle de classification sur les données de test."""
    evaluators = {
        'f1':        MulticlassClassificationEvaluator(labelCol=label_col, metricName='f1'),
        'accuracy':  MulticlassClassificationEvaluator(labelCol=label_col, metricName='accuracy'),
        'recall':    MulticlassClassificationEvaluator(labelCol=label_col, metricName='weightedRecall'),
        'precision': MulticlassClassificationEvaluator(labelCol=label_col, metricName='weightedPrecision'),
    }
    metriques = {}
    for nom, ev in evaluators.items():
        metriques[nom] = round(ev.evaluate(predictions), 4)

    return metriques


def train_and_save():
    """Pipeline complet d'entraînement, évaluation et sauvegarde."""
    try:
        import mlflow
        import mlflow.spark
        mlflow.set_tracking_uri(MLFLOW_URI)
        mlflow.set_experiment('cayar_sn_zone_optimale')
        use_mlflow = True
    except ImportError:
        logger.warning('MLflow non disponible — enregistrement local uniquement')
        use_mlflow = False

    spark = create_spark_session()

    # ── Chargement des données ────────────────────────────────────────────────
    df = charger_donnees(spark)

    # ── Split train/test ──────────────────────────────────────────────────────
    train_df, test_df = df.randomSplit([0.8, 0.2], seed=RANDOM_STATE)
    logger.info(f'Train: {train_df.count()} | Test: {test_df.count()}')

    # ── Entraînement ─────────────────────────────────────────────────────────
    pipeline = preparer_pipeline_ml(df)

    run_id = datetime.utcnow().strftime('%Y%m%d_%H%M%S')

    if use_mlflow:
        with mlflow.start_run(run_name=f'cayar_rf_{run_id}'):
            logger.info('Entraînement Random Forest (classification zones)...')
            model = pipeline.fit(train_df)

            predictions = model.transform(test_df)
            metriques   = evaluer_modele(predictions)

            # ── Log MLflow ────────────────────────────────────────────────────
            mlflow.log_params({
                'num_trees':     100,
                'max_depth':     8,
                'train_size':    train_df.count(),
                'test_size':     test_df.count(),
                'random_state':  RANDOM_STATE,
            })
            mlflow.log_metrics(metriques)

            # ── Sauvegarde modèle ─────────────────────────────────────────────
            mlflow.spark.log_model(model, artifact_path='model_rf_zone')
            model.write().overwrite().save(MODEL_OUTPUT)

            logger.info(f'Métriques — F1: {metriques["f1"]:.4f} | '
                        f'Recall: {metriques["recall"]:.4f} | '
                        f'Accuracy: {metriques["accuracy"]:.4f}')
    else:
        logger.info('Entraînement Random Forest (sans MLflow)...')
        model = pipeline.fit(train_df)
        predictions = model.transform(test_df)
        metriques   = evaluer_modele(predictions)
        model.write().overwrite().save(MODEL_OUTPUT)
        logger.info(f'Métriques — {metriques}')

    logger.info(f'Modèle sauvegardé: {MODEL_OUTPUT} ✓')
    spark.stop()
    return metriques


if __name__ == '__main__':
    metriques = train_and_save()
    print('\n──── RÉSULTATS ENTRAÎNEMENT CAYAR-SN ────')
    for k, v in metriques.items():
        print(f'  {k:<12}: {v:.4f}')
    print('─' * 42)
