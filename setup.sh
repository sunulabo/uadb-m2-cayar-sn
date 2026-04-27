#!/bin/bash
# setup.sh — Script de démarrage Cayar-SN
# UADB Master 2 Big Data & IA | 2025-2026
#
# Usage:
#   chmod +x setup.sh
#   ./setup.sh

set -euo pipefail

echo "╔═══════════════════════════════════════════════════╗"
echo "║          CAYAR-SN — Démarrage Infrastructure      ║"
echo "║    UADB Master 2 Big Data & IA | 2025-2026        ║"
echo "╚═══════════════════════════════════════════════════╝"
echo ""

# ── Répertoires ───────────────────────────────────────────────
echo "📁 Création des répertoires..."
mkdir -p data dags models nifi_templates rapports

# ── Infrastructure Docker ─────────────────────────────────────
echo ""
echo "🐳 Démarrage Zookeeper..."
docker compose up -d zookeeper
echo "   En attente (10s)..."
sleep 10

echo "🐳 Démarrage Kafka + NiFi + HBase + Hive..."
docker compose up -d kafka nifi hbase hive-metastore
echo "   En attente (30s)..."
sleep 30

echo "🐳 Démarrage Spark + Airflow..."
docker compose up -d spark-master spark-worker airflow
echo "   En attente (20s)..."
sleep 20

# ── Vérification ──────────────────────────────────────────────
echo ""
echo "📋 Statut des conteneurs:"
docker compose ps

# ── Initialisation HBase ──────────────────────────────────────
echo ""
echo "🗄️  Initialisation HBase..."
python hbase_setup.py

# ── Initialisation Hive ───────────────────────────────────────
echo ""
echo "🗄️  Initialisation Hive (tables + vues)..."
beeline -u jdbc:hive2://localhost:10000 -f hive_setup.sql || echo "  ⚠️  Hive non disponible — relancer manuellement"

# ── Simulateur ────────────────────────────────────────────────
echo ""
echo "🚀 Démarrage du simulateur Kafka..."
python kafka_producer_cayar_sn.py --bootstrap localhost:29092 &
SIM_PID=$!
echo "   PID simulateur: $SIM_PID"

# ── Dashboard démo ────────────────────────────────────────────
echo ""
echo "📊 Génération du dashboard (mode démo)..."
python dashboard/dashboard_cayar_sn.py --demo --output ./rapports/

# ── Résumé ────────────────────────────────────────────────────
echo ""
echo "╔═══════════════════════════════════════════════════╗"
echo "║            CAYAR-SN OPÉRATIONNEL ✓               ║"
echo "╠═══════════════════════════════════════════════════╣"
echo "║  NiFi    : http://localhost:8081                  ║"
echo "║  Spark   : http://localhost:8080                  ║"
echo "║  HBase   : http://localhost:16010                 ║"
echo "║  Airflow : http://localhost:8082                  ║"
echo "╠═══════════════════════════════════════════════════╣"
echo "║  Identifiants : admin / CayarSN2025!              ║"
echo "╚═══════════════════════════════════════════════════╝"
echo ""
echo "📌 Prochaines étapes :"
echo "   1. spark-submit --master spark://localhost:7077 streaming_cayar_sn.py"
echo "   2. spark-submit --master spark://localhost:7077 models/train_zone_optimale.py"
echo "   3. Accéder à Airflow et activer le DAG 'cayar_sn_monitoring'"
echo ""
echo "🧪 Lancer les tests : pytest tests/test_schemas.py -v"
