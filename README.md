# 🐟 Cayar-SN — Intelligence Halieutique & Optimisation des Sorties en Mer

**UADB — Master 2 Big Data & Intelligence Artificielle | 2025-2026**  
*Projet Tutoré | Pêche Artisanale & Ressources Halieutiques*

> *"Always be a solution, never a problem."*  
> — Mr Ahmed Ben Sidy Bouya SEYE, Senior Big Data & AI Engineer, Groupe Sonatel

---

## 📋 Contexte

La pêche artisanale représente **75% des captures nationales** et fait vivre **600 000 personnes** au Sénégal. La surpêche et la variabilité climatique menacent les stocks. Cayar-SN est un système de recommandation data-driven pour optimiser les sorties en mer des pirogues artisanales.

Ce projet s'inscrit dans la **Stratégie Sénégal Numérique 2025-2035** et le **Plan Sénégal Émergent**.

---

## 🏗️ Architecture End-to-End

```
[ SOURCES ]      [ NiFi ]          [ KAFKA ]          [ SPARK ML ]       [ STORAGE ]
  CRODT stocks ──► Orchestration ──► cayar_meteo_raw ──► Privacy Layer ──► HBase
  Météo ANACIM     & Routage        cayar_captures_raw   Alertes météo     HDFS
  GPS pirogues                      cayar_alerts         Zones optimales   Hive Gold Layer
                                    cayar_zones_agg      
                                                                      [ ANALYTICS ]
                                    [ ALERT LAYER ]                   Apache Hive
                                     VERT/ORANGE/ROUGE                vue_zones_peche
                                                                      vue_securite_maritime
                                         [ MLOPS ]
                                          Airflow DAG (04:00 UTC)
                                          RandomForest + MLflow
                                          BranchPythonOperator
```

---

## 🚀 Démarrage Rapide

### Prérequis

| Composant | Version |
|-----------|---------|
| Docker Engine | 24.x+ |
| Docker Compose | 2.x+ |
| RAM | 16 Go minimum |
| CPU | 4 cœurs minimum |
| OS | Ubuntu 22.04 LTS |
| Java | 11 (requis par Spark) |

### Installation & Lancement

```bash
# 1. Cloner le projet
git clone https://github.com/uadb/cayar-sn.git
cd cayar-sn

# 2. Créer les répertoires nécessaires
mkdir -p data dags models nifi_templates rapports

# 3. Démarrer l'infrastructure (ordre important)
docker compose up -d zookeeper
sleep 10
docker compose up -d kafka nifi hbase hive-metastore
sleep 30
docker compose up -d spark-master spark-worker airflow

# 4. Initialiser HBase (UNE SEULE FOIS)
pip install -r requirements.txt
python hbase_setup.py

# 5. Initialiser les tables Hive
beeline -u jdbc:hive2://localhost:10000 -f hive_setup.sql

# 6. Démarrer le simulateur de données
python kafka_producer_cayar_sn.py &

# 7. Lancer le pipeline Spark Streaming
spark-submit --master spark://localhost:7077 streaming_cayar_sn.py

# 8. Générer le dashboard
python dashboard/dashboard_cayar_sn.py --demo   # Mode démo
python dashboard/dashboard_cayar_sn.py          # Avec HBase réel
```

### Interfaces Web

| Service | URL | Identifiants |
|---------|-----|-------------|
| Apache NiFi | http://localhost:8081 | admin / CayarSN2025! |
| Apache Spark | http://localhost:8080 | — |
| HBase UI | http://localhost:16010 | — |
| Apache Airflow | http://localhost:8082 | admin / CayarSN2025! |

---

## 📁 Structure du Projet

```
cayar-sn/
├── docker-compose.yml              # Infrastructure complète
├── requirements.txt                # Dépendances Python
├── setup.sh                        # Script de démarrage
│
├── hbase_setup.py                  # Initialisation tables HBase
├── kafka_producer_cayar_sn.py      # Simulateur de données (météo + captures)
├── streaming_cayar_sn.py           # Pipeline Spark Streaming + Privacy Layer
├── validation_schemas.py           # Schémas Pandera (validation données)
├── hive_setup.sql                  # Tables & vues Hive (Gold Layer)
│
├── models/
│   └── train_zone_optimale.py      # Entraînement Random Forest (MLlib)
│
├── dags/
│   └── cayar_sn_dag.py             # DAG Airflow MLOps (BranchPythonOperator)
│
├── dashboard/
│   └── dashboard_cayar_sn.py       # Dashboard Matplotlib (6 graphiques)
│
├── nifi_templates/
│   └── cayar_sn_flow.xml           # Template NiFi (3 sources)
│
└── tests/
    └── test_schemas.py             # Tests Pytest (schémas + privacy + UDFs)
```

---

## 🔒 Privacy by Design

Le projet respecte le RGPD et les bonnes pratiques de protection des données :

1. **Anonymisation SHA-256** : `pirogue_id` → `pirogue_secure = SHA256(pirogue_id + SALT)`
2. **Suppression des PII** : `nom_patron` et `pirogue_id` bruts supprimés **immédiatement** après anonymisation
3. **0 PII dans HBase/Hive** : Vérification garantie par tests Pandera
4. **SALT sécurisé** : Configuré via variable d'environnement `CAYAR_SECRET_SALT`

```python
# Privacy Layer — streaming_cayar_sn.py
capt_df = (spark.readStream...
    .withColumn('pirogue_secure', sha2(concat(col('pirogue_id'), lit(SALT)), 256))
    .drop('pirogue_id', 'nom_patron')  # Suppression définitive PII
)
```

---

## 🤖 Modèle ML — Random Forest

### Features utilisées

| Feature | Type | Source |
|---------|------|--------|
| Zone (OHE) | Catégoriel | GPS pirogue |
| Espèce (OHE) | Catégoriel | Capture |
| Vent moyen | Numérique | ANACIM |
| Houle moyenne | Numérique | ANACIM |
| Mois | Numérique | Horodatage |
| Coefficient saison | Numérique | CRODT |
| Durée en mer (h) | Numérique | GPS pirogue |

### Métriques cibles

| Métrique | Cible | Excellent |
|----------|-------|-----------|
| F1 Score | ≥ 0.75 | ≥ 0.85 |
| Recall | ≥ 0.70 | ≥ 0.80 |
| Accuracy | ≥ 0.75 | ≥ 0.85 |

---

## 🎯 Alertes Météo (ANACIM)

| Niveau | Vent | Houle | Action |
|--------|------|-------|--------|
| 🟢 VERT | < 15 nœuds | < 2 m | Sortie recommandée |
| 🟡 ORANGE | 15–25 nœuds | 2–3 m | Prudence requise |
| 🔴 ROUGE | > 25 nœuds | > 3 m | **Ne pas sortir** |

---

## 🧪 Tests

```bash
# Lancer tous les tests
pytest tests/test_schemas.py -v

# Tests par catégorie
pytest tests/test_schemas.py -v -k "TestPrivacyLayer"
pytest tests/test_schemas.py -v -k "TestSchemaMétéo"
pytest tests/test_schemas.py -v -k "TestLogiquesAlertesMeteo"
pytest tests/test_schemas.py -v -k "TestSaisonnalité"
```

**Couverture des tests :**
- ✅ Validation schémas Pandera (météo + captures)
- ✅ Privacy Layer (détection PII, format SHA-256)
- ✅ Classification alertes météo (6 cas paramétrés)
- ✅ Saisonnalité des espèces (CRODT)
- ✅ Générateur de données (structure + cohérence physique)

---

## 📊 Sources de Données

| Source | Description | Format |
|--------|-------------|--------|
| **CRODT/ISRA** | Stocks halieutiques, quotas par espèce | CSV/API |
| **ANACIM** | Météo marine (vent, houle, température) | JSON/API |
| **GPS Pirogues** | Positions et captures en mer | GPS/NMEA |

---

## 👥 Équipe & Contact

**Enseignant :** Mr Ahmed Ben Sidy Bouya SEYE  
Senior Big Data & AI Engineer — Groupe Sonatel  
UADB — UFR Sciences & Technologies  

**Durée :** 4 semaines | **Équipe :** 2 étudiants

---

## 📈 Barème de Notation (/20 pts)

| Critère | Points | Pour le maximum |
|---------|--------|-----------------|
| Ingestion NiFi Multi-Sources | 3 pts | 3 sources + 2 topics géolocalisés |
| Validation & Privacy | 4 pts | Pandera + drop PII + 0 PII HBase |
| Streaming & Alertes Météo | 6 pts | 3 niveaux + fenêtres + watermarks |
| Prédiction Zones & MLOps | 4 pts | RF + DAG + F1/Recall + MLflow |
| Dashboard & Recommandations | 3 pts | Carte + alertes + quotas espèces |
| **TOTAL** | **20 pts** | + 2 pts bonus documentation |

**Bonus :** README (+0.5) · Commentaires FR (+0.5) · Tests pytest (+0.5) · Démo HBase live (+0.5)

---

*Projet réalisé dans le cadre du New Deal Technologique Sénégal — Stratégie Sénégal Numérique 2025-2035*
