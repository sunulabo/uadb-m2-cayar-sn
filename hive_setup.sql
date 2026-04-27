-- =============================================================
-- hive_setup.sql — Tables Hive Cayar-SN
-- UADB Master 2 Big Data & IA | 2025-2026
--
-- Crée le catalogue analytique du projet :
--   - Base de données cayar_sn
--   - Tables ORC partitionnées (Gold Layer)
--   - Vues analytiques métier
--
-- Exécution :
--   beeline -u jdbc:hive2://hive-metastore:10000 -f hive_setup.sql
-- =============================================================

-- ── Base de données ─────────────────────────────────────────────────────────
CREATE DATABASE IF NOT EXISTS cayar_sn
  COMMENT 'Pêche Artisanale Sénégal — UADB Master 2 Big Data & IA 2025-2026';

USE cayar_sn;

-- ── Table : Historique des captures ─────────────────────────────────────────
-- Partitionnée par date_obs pour performance des requêtes analytiques
-- Anonymisée : pirogue_id remplacé par pirogue_secure (SHA-256)
CREATE TABLE IF NOT EXISTS captures_historique (
    pirogue_secure  STRING  COMMENT 'Hash SHA-256 du pirogue_id (anonymisé)',
    zone            STRING  COMMENT 'Zone de pêche officielle',
    espece          STRING  COMMENT 'Espèce capturée (CRODT)',
    capture_kg      DOUBLE  COMMENT 'Poids capturé en kilogrammes',
    duree_mer_h     DOUBLE  COMMENT 'Durée de la sortie en mer (heures)',
    rendement_kg_h  DOUBLE  COMMENT 'Rendement calculé (kg/h)',
    latitude        DOUBLE  COMMENT 'Latitude GPS de la capture',
    longitude       DOUBLE  COMMENT 'Longitude GPS de la capture',
    engin_peche     STRING  COMMENT 'Type d\'engin utilisé',
    nb_pecheurs     INT     COMMENT 'Nombre de pêcheurs à bord',
    ingestion_ts    TIMESTAMP COMMENT 'Horodatage d\'ingestion dans le système'
)
PARTITIONED BY (
    date_obs STRING COMMENT 'Date d\'observation (YYYY-MM-DD) — clé de partition'
)
STORED AS ORC
TBLPROPERTIES (
    'orc.compress'='SNAPPY',
    'orc.create.index'='true',
    'comment'='Gold Layer — Données captures anonymisées'
);

-- ── Table : Conditions météo historiques ─────────────────────────────────────
CREATE TABLE IF NOT EXISTS conditions_mer_historique (
    zone                STRING  COMMENT 'Zone de pêche',
    vent_noeuds         DOUBLE  COMMENT 'Vitesse du vent (nœuds)',
    houle_metres        DOUBLE  COMMENT 'Hauteur de houle (mètres)',
    temp_eau_celsius    DOUBLE  COMMENT 'Température de l\'eau (°C)',
    visibilite_km       DOUBLE  COMMENT 'Visibilité en mer (km)',
    direction_vent      STRING  COMMENT 'Direction du vent',
    pression_hpa        DOUBLE  COMMENT 'Pression atmosphérique (hPa)',
    alerte_securite     STRING  COMMENT 'Niveau d\'alerte: VERT/ORANGE/ROUGE',
    indice_danger       INT     COMMENT 'Indice de danger composite (0-100)',
    latitude            DOUBLE,
    longitude           DOUBLE,
    ingestion_ts        TIMESTAMP
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- ── Table : Stocks CRODT ────────────────────────────────────────────────────
-- Données de stock de ressources halieutiques (Centre de Recherche
-- Océanographique de Dakar-Thiaroye)
CREATE TABLE IF NOT EXISTS stocks_crodt (
    espece              STRING  COMMENT 'Espèce halieutique',
    zone                STRING  COMMENT 'Zone de pêche',
    mois                INT     COMMENT 'Mois (1-12)',
    annee               INT     COMMENT 'Année',
    biomasse_tonnes     DOUBLE  COMMENT 'Biomasse estimée (tonnes)',
    quota_kg_pirogue    DOUBLE  COMMENT 'Quota recommandé par pirogue (kg)',
    statut_stock        STRING  COMMENT 'STABLE / MENACE / CRITIQUE',
    source              STRING  COMMENT 'Source des données (CRODT/ISRA)',
    ingestion_ts        TIMESTAMP
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- ── Vue : Zones de pêche optimales par espèce ────────────────────────────────
-- Calculée sur les 30 derniers jours glissants
-- Utilisée par le dashboard pêcheurs et le DAG Airflow
CREATE OR REPLACE VIEW vue_zones_peche AS
SELECT
    zone,
    espece,
    AVG(capture_kg)                                           AS capture_moy_kg,
    AVG(capture_kg / COALESCE(duree_mer_h, 1))                AS rendement_kg_h,
    SUM(capture_kg)                                           AS capture_totale_kg,
    COUNT(pirogue_secure)                                     AS nb_sorties,
    AVG(COALESCE(nb_pecheurs, 5))                             AS nb_pecheurs_moy,
    -- Score composite pour classement des zones
    (AVG(capture_kg / COALESCE(duree_mer_h, 1)) * 0.6 +
     AVG(capture_kg) / 500.0 * 0.4)                          AS score_zone,
    -- Bonus saisonnalité (mois courant)
    date_obs
FROM captures_historique
WHERE date_obs >= DATE_SUB(CURRENT_DATE(), 30)
GROUP BY zone, espece, date_obs
ORDER BY rendement_kg_h DESC;

-- ── Vue : Sécurité maritime par zone ─────────────────────────────────────────
-- Fenêtre glissante des dernières 6 heures
CREATE OR REPLACE VIEW vue_securite_maritime AS
SELECT
    zone,
    AVG(COALESCE(vent_noeuds, 0))                   AS vent_moy,
    MAX(COALESCE(vent_noeuds, 0))                   AS vent_max,
    AVG(COALESCE(houle_metres, 0))                  AS houle_moy,
    MAX(COALESCE(houle_metres, 0))                  AS houle_max,
    AVG(COALESCE(temp_eau_celsius, 24))             AS temp_eau_moy,
    MAX(CASE WHEN alerte_securite = 'ROUGE'  THEN 1 ELSE 0 END) AS alerte_rouge_active,
    MAX(CASE WHEN alerte_securite = 'ORANGE' THEN 1 ELSE 0 END) AS alerte_orange_active,
    COUNT(*)                                        AS nb_mesures,
    MAX(ingestion_ts)                               AS derniere_mesure
FROM conditions_mer_historique
WHERE ingestion_ts >= DATE_SUB(CURRENT_TIMESTAMP(), 6 / 24.0)
GROUP BY zone
ORDER BY vent_moy DESC;

-- ── Vue : Performance globale par espèce ─────────────────────────────────────
CREATE OR REPLACE VIEW vue_performance_especes AS
SELECT
    espece,
    COUNT(DISTINCT zone)                            AS nb_zones_actives,
    SUM(capture_kg)                                 AS capture_totale_30j,
    AVG(capture_kg)                                 AS capture_moy_par_sortie,
    AVG(capture_kg / COALESCE(duree_mer_h, 1))      AS rendement_moyen,
    MAX(capture_kg)                                 AS record_capture,
    COUNT(pirogue_secure)                           AS total_sorties,
    date_obs
FROM captures_historique
WHERE date_obs >= DATE_SUB(CURRENT_DATE(), 30)
GROUP BY espece, date_obs
ORDER BY capture_totale_30j DESC;

-- ── Vue : Recommandations quotidiennes ───────────────────────────────────────
-- Jointure captures + météo pour recommandations contextualisées
CREATE OR REPLACE VIEW vue_recommandations_jour AS
SELECT
    c.zone,
    c.espece,
    c.rendement_kg_h,
    c.capture_moy_kg,
    COALESCE(m.alerte_rouge_active, 0)              AS danger_rouge,
    COALESCE(m.alerte_orange_active, 0)             AS danger_orange,
    COALESCE(m.vent_moy, 0)                         AS vent_moy,
    COALESCE(m.houle_moy, 0)                        AS houle_moy,
    -- Recommandation finale
    CASE
        WHEN COALESCE(m.alerte_rouge_active, 0) = 1 THEN 'NE_PAS_SORTIR'
        WHEN COALESCE(m.alerte_orange_active, 0) = 1 THEN 'PRUDENCE'
        WHEN c.rendement_kg_h > 20 THEN 'ZONE_OPTIMALE'
        WHEN c.rendement_kg_h > 10 THEN 'ZONE_CORRECTE'
        ELSE 'ZONE_FAIBLE'
    END                                             AS recommandation,
    c.score_zone
FROM vue_zones_peche c
LEFT JOIN vue_securite_maritime m ON c.zone = m.zone
ORDER BY
    danger_rouge ASC,
    danger_orange ASC,
    c.score_zone DESC;

-- ── Affichage confirmation ───────────────────────────────────────────────────
SHOW TABLES IN cayar_sn;
