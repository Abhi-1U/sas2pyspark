#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
tar cf - examples/native_inputs sas_runtime | docker run --rm -i --network none --hostname localhost -e SPARK_LOCAL_IP=127.0.0.1 \
  --workdir /tmp --entrypoint sh sas-delta-lakehouse-spark:3.5.1 \
  -c 'tar xf - && export PYTHONPATH=/tmp:$PYTHONPATH &&
      python examples/native_inputs/check.py &&
      python examples/native_inputs/check_lazy.py'
