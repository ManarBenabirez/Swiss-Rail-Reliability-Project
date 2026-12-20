#!/usr/bin/env bash
# Part 3: builds the station graph from the Part 1 tables, then analyses it with GraphFrames.
# Needs the Part 1 outputs (data/parquet/...): run run_pipeline.sh first.
# Without them, only the analysis runs, on the graph saved in part3_graph/.
set -euo pipefail
cd "$(dirname "$0")/src"

if ls ../data/parquet/stops_typed >/dev/null 2>&1 && ls ../data/parquet/stops_clean >/dev/null 2>&1; then
  echo "=== 1/2 Build the graph from the Part 1 tables ==="; python 04_graph_build.py
elif ls ../part3_graph/vertices.parquet >/dev/null 2>&1; then
  echo "=== 1/2 No Part 1 tables in data/parquet: using the graph saved in part3_graph/ ==="
else
  echo "No Part 1 tables (data/parquet/stops_typed, stops_clean) and no saved graph (part3_graph/)."
  echo "Run Part 1 first:  docker compose run --rm pipeline"
  exit 1
fi
echo "=== 2/2 Analyse the graph ===";                       python 05_graph_analyze.py "$@"
echo "Done. Results are in output/graph/ and output/figures/"
