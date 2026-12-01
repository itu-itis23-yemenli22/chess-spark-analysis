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
# Boot disks are set to 100 GB: the Dataproc default (500 GB per node) can
# exceed the free-trial persistent-disk quota on larger clusters.
#   bash scripts/dataproc_experiments.sh fetch       # results -> results/cluster/
#
# Each "run" creates a cluster, submits the SAME spark_pipeline.py used
# locally, then DELETES the cluster (so you do not pay for idle machines).
set -euo pipefail
: "${PROJECT:?set PROJECT}" "${REGION:=europe-west1}" "${BUCKET:?set BUCKET}"
MONTH="${MONTH:-2017-04}"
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
  gcloud dataproc clusters create "$NAME" --project "$PROJECT" --region "$REGION" \
    --image-version 2.2-debian12 --master-machine-type n2-standard-4 \
    --worker-machine-type "$MTYPE" "${NODES[@]}" \
    --master-boot-disk-size 100GB --worker-boot-disk-size 100GB \
    --properties "spark:spark.eventLog.enabled=true,spark:spark.executor.processTreeMetrics.enabled=true,dataproc:dataproc.monitoring.stackdriver.enable=false" \
    --max-idle 30m
  for REP in 1 2 3; do
    gcloud dataproc jobs submit pyspark src/spark_pipeline.py --project "$PROJECT" \
      --region "$REGION" --cluster "$NAME" --py-files src/pgn_parse.py -- \
      --input "gs://$BUCKET/shards/${MONTH}_${SAMPLE}" \
      --out "gs://$BUCKET/parquet/${SAMPLE}_${NAME}" \
      --results "gs://$BUCKET/results/${SAMPLE}_${NAME}_r${REP}" \
      --label "${SAMPLE}_${NAME}_r${REP}"
  done
  gcloud dataproc clusters delete "$NAME" --project "$PROJECT" --region "$REGION" --quiet ;;
fetch)
  mkdir -p results/cluster
  gsutil -m cp -r "gs://$BUCKET/results/*" results/cluster/ ;;
esac
