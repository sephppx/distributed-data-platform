#!/usr/bin/env bash
set -euo pipefail
exec bash "$(dirname "$0")/run_experiment.sh" cache_10mb "$@"
