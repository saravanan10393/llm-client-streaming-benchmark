#!/bin/bash
# rate sweep at 5,000 clients, ~12s of generation each
set -e
for spec in "2 24" "5 60" "10 120"; do
  set -- $spec
  uv run python run.py --name steady-5k-${1}tps --sessions 5000 --rate $1 --tokens $2 > results/steady-5k-${1}tps.log 2>&1
  uv run python run.py --name steady-5k-${1}tps-coalesce --coalesce --sessions 5000 --rate $1 --tokens $2 > results/steady-5k-${1}tps-coalesce.log 2>&1
done
