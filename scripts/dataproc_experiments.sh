#!/usr/bin/env bash
# Multi-node experiments on Google Cloud Dataproc.
# Requirements: gcloud CLI, a GCP project with billing/education credits,
# Dataproc + Cloud Storage APIs enabled.
#
#   export PROJECT=my-project REGION=europe-west1 BUCKET=my-chess-bucket
#   bash scripts/dataproc_experiments.sh upload      # shards -> GCS (once)
#   bash scripts/dataproc_experiments.sh run 2 n2-standard-4 5gb
#   bash scripts/dataproc_experiments.sh run 4 n2-standard-4 5gb
#   bash scripts/dataproc_experiments.sh run 4 n2-highmem-4  5gb
#   bash scripts/dataproc_experiments.sh run 8 n2-standard-2 5gb   # same 16 worker cores as 4 x n2-standard-4
#   bash scripts/dataproc_experiments.sh fetch       # results -> results/cluster/
#
# Project quota: 24 vCPUs across all regions (checked), e.g. 4 x n2-standard-4
# workers + n2-standard-4 master = 20 vCPUs. Quick, cheap test run:
#   MASTER_TYPE=n2-standard-2 REPS=1 bash scripts/dataproc_experiments.sh run 2 n2-standard-2 1gb
#
# Each "run" creates a cluster, submits the SAME spark_pipeline.py used
# locally, then DELETES the cluster (so you do not pay for idle machines).
set -euo pipefail
: "${PROJECT:?set PROJECT}" "${REGION:=europe-west1}" "${BUCKET:?set BUCKET}"
MONTH="${MONTH:-2017-04}"
MASTER_TYPE="${MASTER_TYPE:-n2-standard-4}"   # n2-standard-2 for small test clusters
DISK_GB="${DISK_GB:-50}"                      # boot disk per node (default is large -> disk quota)
REPS="${REPS:-3}"
cmd="${1:?upload|run|fetch}"

case "$cmd" in
upload)
  gsutil mb -p "$PROJECT" -l "$REGION" "gs://$BUCKET" || true
  for d in data/shards/${MONTH}_*; do
    gsutil -m cp -r "$d" "gs://$BUCKET/shards/"
  done ;;
run)
  WORKERS="${2:?n workers}"; MTYPE="${3:-n2-standard-4}"; SAMPLE="${4:-5gb}"
  NAME="chess-${WORKERS}w-$(echo "$MTYPE" | tr -c 'a-z0-9' '-' | sed 's/-$//')"
  # Dataproc needs >=2 primary workers; use --single-node for the 1-node point
  if [ "$WORKERS" -eq 1 ]; then NODES=(--single-node); else NODES=(--num-workers "$WORKERS"); fi
  # always delete the cluster, even if a job fails or the script is interrupted
  cleanup() { gcloud dataproc clusters delete "$NAME" --project "$PROJECT" --region "$REGION" --quiet || true; }
  trap cleanup EXIT
  gcloud dataproc clusters create "$NAME" --project "$PROJECT" --region "$REGION" \
    --image-version 2.2-debian12 --master-machine-type "$MASTER_TYPE" \
    --master-boot-disk-size "${DISK_GB}GB" --worker-boot-disk-size "${DISK_GB}GB" \
    --worker-machine-type "$MTYPE" "${NODES[@]}" \
    --properties "spark:spark.eventLog.enabled=true,spark:spark.executor.processTreeMetrics.enabled=true,dataproc:dataproc.monitoring.stackdriver.enable=false" \
    --max-idle 30m
  for REP in $(seq 1 "$REPS"); do
    gcloud dataproc jobs submit pyspark src/spark_pipeline.py --project "$PROJECT" \
      --region "$REGION" --cluster "$NAME" --py-files src/pgn_parse.py -- \
      --input "gs://$BUCKET/shards/${MONTH}_${SAMPLE}" \
      --out "gs://$BUCKET/parquet/${SAMPLE}_${NAME}" \
      --results "gs://$BUCKET/results/${SAMPLE}_${NAME}_r${REP}" \
      --label "${SAMPLE}_${NAME}_r${REP}"
  done ;;   # cluster deleted by the EXIT trap
fetch)
  mkdir -p results/cluster
  gsutil -m cp -r "gs://$BUCKET/results/*" results/cluster/ ;;
esac
