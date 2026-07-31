#!/usr/bin/env bash

# setup_data.sh  – Copy raw datasets into project data/raw directory

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "${SCRIPT_DIR}")"
DATA_RAW="${PROJECT_ROOT}/data/raw"

echo "Creating data directory: ${DATA_RAW}"
mkdir -p "${DATA_RAW}"

# Paths to your downloaded source files – update these if needed
GTFS_ZIP="${1:-/mnt/user-data/uploads/GTFS_Realtime__1_.zip}"
RAIL_NET="${2:-/mnt/user-data/uploads/Rail_Network___OSi_National_250k_Map_Of_Ireland_-279542519760047573.csv}"
RAIL_TRF="${3:-/mnt/user-data/uploads/TCA02_20260413205135.csv}"
WEATHER_J="${4:-/mnt/user-data/uploads/showdata.json}"

echo "Copying datasets..."

[ -f "${GTFS_ZIP}"  ] && cp "${GTFS_ZIP}"  "${DATA_RAW}/GTFS_Realtime.zip"   && echo "  ✓ GTFS zip"
[ -f "${RAIL_NET}"  ] && cp "${RAIL_NET}"  "${DATA_RAW}/rail_network.csv"     && echo "  ✓ Rail network"
[ -f "${RAIL_TRF}"  ] && cp "${RAIL_TRF}"  "${DATA_RAW}/rail_traffic.csv"     && echo "  ✓ Rail traffic"
[ -f "${WEATHER_J}" ] && cp "${WEATHER_J}" "${DATA_RAW}/showdata.json"        && echo "  ✓ Weather JSON"

echo ""
echo "Data setup complete. Contents of ${DATA_RAW}:"
ls -lh "${DATA_RAW}"
