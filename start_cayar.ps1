# ============================================================
# start_cayar.ps1 — Démarrage complet Cayar-SN
# UADB Master 2 Big Data & IA 2025-2026
# Usage : .\start_cayar.ps1
# ============================================================

Write-Host "🐟 Démarrage Cayar-SN..." -ForegroundColor Cyan

# Étape 1 — Zookeeper
Write-Host "`n[1/6] Démarrage Zookeeper..." -ForegroundColor Yellow
docker compose up -d zookeeper
Start-Sleep -Seconds 10

# Étape 2 — Kafka + HBase + Hive
Write-Host "`n[2/6] Démarrage Kafka, HBase, Hive..." -ForegroundColor Yellow
docker compose up -d kafka hbase hive-metastore
Start-Sleep -Seconds 20

# Étape 3 — Spark
Write-Host "`n[3/6] Démarrage Spark..." -ForegroundColor Yellow
docker compose up -d spark-master spark-worker
Start-Sleep -Seconds 10

# Étape 4 — Copier scripts dans Spark + installer happybase
Write-Host "`n[4/6] Copie des scripts + installation happybase dans Spark..." -ForegroundColor Yellow
docker cp streaming_cayar_sn.py cayar_spark_master:/tmp/
docker cp validation_schemas.py cayar_spark_master:/tmp/
docker cp models/train_zone_optimale.py cayar_spark_master:/tmp/
docker exec cayar_spark_master pip install happybase -q

# Étape 5 — Nettoyer tous les checkpoints (global + individuels par flux)
Write-Host "`n[5/6] Nettoyage des checkpoints..." -ForegroundColor Yellow
docker exec cayar_spark_master rm -rf `
    /tmp/cayar_checkpoints `
    /tmp/cayar_meteo_ckpt `
    /tmp/cayar_hbase_alertes_ckpt `
    /tmp/cayar_zones_ckpt `
    /tmp/cayar_hbase_zones_ckpt

# Étape 6 — Statut final
Write-Host "`n[6/6] Statut des conteneurs :" -ForegroundColor Yellow
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

Write-Host "`n✅ Infrastructure prête !" -ForegroundColor Green
Write-Host "
📋 PROCHAINES ÉTAPES :
  Terminal 1 : python kafka_producer_cayar_sn.py
  Terminal 2 : docker exec -it cayar_spark_master /opt/spark/bin/spark-submit --master local[*] --conf spark.driver.host=localhost --conf spark.driver.bindAddress=0.0.0.0 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /tmp/streaming_cayar_sn.py
  Terminal 3 : python dashboard/dashboard_cayar_sn.py --demo

🌐 INTERFACES WEB :
  Spark UI  : http://localhost:8080
  HBase UI  : http://localhost:16010
" -ForegroundColor Cyan
