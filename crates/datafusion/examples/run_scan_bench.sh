#!/usr/bin/env bash
# Usage: run_bench.sh <new-scan scan_bench binary> <upstream scan_bench binary> <ndjson dir> <work dir>
set -euo pipefail
NEW=$1; UP=$2; NDJSON=$3; WORK=$4
DICT=event_source,event_name,aws_region,error_code,event_type,event_version,recipient_account_id
rm -rf "$WORK/warehouse"; mkdir -p "$WORK/warehouse"
"$NEW" load "$NDJSON" "$WORK/warehouse" 5 | grep '^METADATA' | cut -d' ' -f2 > "$WORK/metadata_location"
M=$(cat "$WORK/metadata_location")
for P in 1 default; do
  if [ "$P" = 1 ]; then export TARGET_PARTITIONS=1; else unset TARGET_PARTITIONS; fi
  echo "== upstream main, target_partitions=$P";            "$UP"  query "$M" 7
  echo "== new scan, target_partitions=$P";                 "$NEW" query "$M" 7
  echo "== new scan + dictionaries, target_partitions=$P";  ICEBERG_DICT_COLUMNS=$DICT "$NEW" query "$M" 7
done
