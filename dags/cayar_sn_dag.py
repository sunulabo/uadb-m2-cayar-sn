"""
dags/cayar_sn_dag.py — DAG Airflow MLOps Cayar-SN
UADB Master 2 Big Data & IA | 2025-2026

Pipeline MLOps quotidien :
  1. Vérification des conditions météo (zones ROUGE actives)
  2. Branchement automatique :
     - Si >= 3 zones ROUGE → réentraînement du modèle Random Forest
     - Sinon → mise à jour des recommandations depuis Hive
  3. Écriture des recommandations dans HBase (temps réel dashboard)
  4. Envoi de rapport quotidien

Schedule : 04:00 UTC chaque jour (avant la sortie des pirogues)

Interfaces:
  - Airflow UI : http://localhost:8082
  - DAG ID     : cayar_sn_monitoring
"""
from __future__ import annotations

import logging
import subprocess
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

logger = logging.getLogger('cayar_dag')

# ── Configuration du DAG ─────────────────────────────────────────────────────
DEFAULT_ARGS = {
    'owner':            'seye_ahmed',
    'depends_on_past':  False,
    'email_on_failure': False,
    'email_on_retry':   False,
    'retries':          2,
    'retry_delay':      timedelta(minutes=5),
    'retry_exponential_backoff': True,
}

# Seuil de zones ROUGE déclenchant le réentraînement
SEUIL_RETRAIN = 3


# ── Tâches Python ────────────────────────────────────────────────────────────

def check_conditions(**ctx) -> str:
    """
    Vérifie le nombre de zones avec alerte ROUGE active.
    Décide du branchement : réentraînement ou simple mise à jour.

    Returns:
        'retrain_model' si >= SEUIL_RETRAIN zones ROUGE
        'update_recommendations' sinon
    """
    try:
        from pyhive import hive
        conn = hive.Connection(host='hive-metastore', port=10000)
        cur = conn.cursor()
        cur.execute("""
            SELECT COUNT(*)
            FROM cayar_sn.vue_securite_maritime
            WHERE alerte_rouge_active = 1
        """)
        n_rouge = cur.fetchone()[0]
        cur.close()
        conn.close()

        logger.info(f'Zones ROUGE actives : {n_rouge}/{SEUIL_RETRAIN}')
        ctx['ti'].xcom_push(key='nb_zones_rouge', value=n_rouge)

        if n_rouge >= SEUIL_RETRAIN:
            logger.warning(f'ALERTE: {n_rouge} zones ROUGE → déclenchement réentraînement')
            return 'retrain_model'
        else:
            return 'update_recommendations'

    except Exception as e:
        logger.error(f'Erreur check_conditions: {e}')
        # En cas d'erreur, on fait la mise à jour par défaut (sécurité)
        return 'update_recommendations'


def retrain_model(**ctx) -> None:
    """
    Réentraîne le modèle Random Forest de prédiction des zones optimales.
    Soumet un job Spark via spark-submit.
    Enregistre les métriques dans MLflow.
    """
    logger.info('Démarrage réentraînement modèle Random Forest...')
    try:
        result = subprocess.run(
            [
                'spark-submit',
                '--master', 'local[*]',
                '--conf', 'spark.driver.host=localhost',
                '--conf', 'spark.driver.bindAddress=0.0.0.0',
                '--driver-memory', '2g',
                '/opt/models/train_zone_optimale.py',
            ],
            check=True,
            timeout=3600,
            capture_output=True,
            text=True,
        )
        logger.info(f'Réentraînement terminé ✓\n{result.stdout[-500:]}')
        ctx['ti'].xcom_push(key='retrain_status', value='SUCCESS')

    except subprocess.CalledProcessError as e:
        logger.error(f'Erreur réentraînement: {e.stderr[-500:]}')
        ctx['ti'].xcom_push(key='retrain_status', value='FAILED')
        raise
    except subprocess.TimeoutExpired:
        logger.error('Timeout réentraînement (1h dépassée)')
        raise


def update_recommendations(**ctx) -> None:
    """
    Lit les meilleures zones depuis Hive (vue_zones_peche)
    et les écrit dans HBase cayar:zones_recommandees.
    Limite à 50 recommandations (top zones par rendement).
    """
    import happybase

    logger.info('Mise à jour des recommandations dans HBase...')

    try:
        from pyhive import hive
        conn_hive = hive.Connection(host='hive-metastore', port=10000)
        cur = conn_hive.cursor()

        # Jointure zones + météo pour recommandations contextualisées
        cur.execute("""
            SELECT
                zone, espece,
                capture_moy_kg, rendement_kg_h,
                score_zone, recommandation,
                vent_moy, houle_moy
            FROM cayar_sn.vue_recommandations_jour
            LIMIT 50
        """)
        rows = cur.fetchall()
        cur.close()
        conn_hive.close()

        logger.info(f'{len(rows)} recommandations lues depuis Hive')

    except Exception as e:
        logger.error(f'Erreur lecture Hive: {e}')
        rows = []

    # ── Écriture dans HBase ────────────────────────────────────────────
    try:
        conn_hbase = happybase.Connection('hbase', port=9090, timeout=10000)
        conn_hbase.open()
        table = conn_hbase.table(b'cayar:zones_recommandees')

        ts_maj = datetime.utcnow().isoformat()
        for row in rows:
            zone, espece, cap, rend, score, reco, vent, houle = row
            row_key = f'{zone}_{espece}'.encode()
            table.put(row_key, {
                b'meta:zone':          (zone   or '').encode(),
                b'meta:espece':        (espece or '').encode(),
                b'predict:capture_moy':    str(round(float(cap   or 0), 1)).encode(),
                b'predict:rendement':      str(round(float(rend  or 0), 2)).encode(),
                b'predict:score':          str(round(float(score or 0), 3)).encode(),
                b'predict:recommandation': (reco  or 'INCONNU').encode(),
                b'data:vent_moy':          str(round(float(vent  or 0), 1)).encode(),
                b'data:houle_moy':         str(round(float(houle or 0), 2)).encode(),
                b'predict:ts':             ts_maj.encode(),
            })

        conn_hbase.close()
        logger.info(f'{len(rows)} recommandations écrites dans HBase ✓')
        ctx['ti'].xcom_push(key='nb_recommandations', value=len(rows))

    except Exception as e:
        logger.error(f'Erreur écriture HBase: {e}')
        raise


def verifier_alertes_hbase(**ctx) -> None:
    """
    Vérifie qu'il n'y a pas d'alertes ROUGE non traitées dans HBase.
    Envoie un log de rapport journalier.
    """
    try:
        import happybase
        conn = happybase.Connection('hbase', port=9090, timeout=10000)
        conn.open()
        table = conn.table(b'cayar:alertes_securite')

        # Scan des 100 dernières alertes
        alertes = list(table.scan(limit=100))
        nb_rouge = sum(
            1 for _, data in alertes
            if data.get(b'meta:alerte', b'').decode() == 'ROUGE'
        )
        conn.close()

        logger.info(f'Rapport journalier — Alertes ROUGE actives: {nb_rouge}')
        ctx['ti'].xcom_push(key='nb_alertes_rouge', value=nb_rouge)

    except Exception as e:
        logger.error(f'Erreur vérification alertes: {e}')


def generer_rapport(**ctx) -> None:
    """Génère un rapport journalier des métriques clés."""
    ti = ctx['ti']
    nb_rouge       = ti.xcom_pull(key='nb_zones_rouge',      task_ids='check_conditions') or 0
    nb_recos       = ti.xcom_pull(key='nb_recommandations',  task_ids='update_recommendations') or 0
    retrain_status = ti.xcom_pull(key='retrain_status',      task_ids='retrain_model') or 'N/A'

    rapport = f"""
╔══════════════════════════════════════════════════════╗
║         RAPPORT JOURNALIER CAYAR-SN                  ║
║         {datetime.utcnow().strftime('%Y-%m-%d %H:%M UTC')}                   ║
╠══════════════════════════════════════════════════════╣
║ Zones ROUGE actives  : {nb_rouge:<5}                         ║
║ Recommandations maj  : {nb_recos:<5}                         ║
║ Réentraînement       : {retrain_status:<10}                   ║
╚══════════════════════════════════════════════════════╝
    """
    logger.info(rapport)


# ── Définition du DAG ────────────────────────────────────────────────────────
with DAG(
    dag_id='cayar_sn_monitoring',
    default_args=DEFAULT_ARGS,
    description='Pipeline MLOps Cayar-SN — Pêche Artisanale Sénégal',
    schedule_interval='0 4 * * *',      # 04:00 UTC = avant sorties pirogues
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['cayar-sn', 'peche', 'securite-maritime', 'mlops', 'uadb'],
    doc_md="""
    ## DAG Cayar-SN MLOps

    Pipeline quotidien d'intelligence halieutique pour la pêche artisanale sénégalaise.

    **Flux décisionnel:**
    ```
    start → check_conditions ─┬→ retrain_model → update_recommendations → verifier_alertes → rapport → end
                               └→ update_recommendations ──────────────────────────────────────────┘
    ```

    **Horaire:** 04:00 UTC (avant les départs des pirogues)

    **Source:** UADB Master 2 Big Data & IA 2025-2026
    """,
) as dag:

    # ── Nœuds du DAG ─────────────────────────────────────────────────────────
    start = DummyOperator(task_id='start')
    end   = DummyOperator(
        task_id='end',
        trigger_rule='none_failed_min_one_success'
    )

    # Branchement basé sur le nombre de zones ROUGE
    branch = BranchPythonOperator(
        task_id='check_conditions',
        python_callable=check_conditions,
        provide_context=True,
    )

    # Réentraînement si dérive détectée
    t_train = PythonOperator(
        task_id='retrain_model',
        python_callable=retrain_model,
        provide_context=True,
        execution_timeout=timedelta(hours=2),
    )

    # Mise à jour des recommandations HBase
    t_reco = PythonOperator(
        task_id='update_recommendations',
        python_callable=update_recommendations,
        provide_context=True,
        trigger_rule='none_failed_min_one_success',  # Exécuté après train ou directement
    )

    # Vérification finale des alertes HBase
    t_alerte = PythonOperator(
        task_id='verifier_alertes_hbase',
        python_callable=verifier_alertes_hbase,
        provide_context=True,
    )

    # Rapport journalier
    t_rapport = PythonOperator(
        task_id='generer_rapport',
        python_callable=generer_rapport,
        provide_context=True,
        trigger_rule='all_done',
    )

    # ── Orchestration ─────────────────────────────────────────────────────────
    start >> branch >> [t_train, t_reco]
    t_train >> t_reco
    t_reco >> t_alerte >> t_rapport >> end
