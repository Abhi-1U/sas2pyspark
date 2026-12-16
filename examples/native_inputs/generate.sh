#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
d=examples/native_inputs
generate() {
  lua cli/sas2pyspark --input "$d/orders.sas" --schema "$d/inputs.csv" \
    --target pyspark --spark-profile generic --spark-fidelity idiomatic "$@"
}
generate --output "$d/standard.py"
generate --output "$d/native.py" --spark-native-inputs
lua cli/sas2pyspark --input "$d/macros.sas" --schema "$d/inputs.csv" \
  --target pyspark --spark-profile generic --spark-fidelity idiomatic \
  --spark-native-inputs --retain-macros --output "$d/macros.py"
lua cli/sas2pyspark --input "$d/macro_types.sas" --schema "$d/inputs.csv" \
  --target pyspark --spark-profile generic --spark-fidelity idiomatic \
  --spark-native-inputs --retain-macros --output "$d/macro_types.py"
lua cli/sas2pyspark --input "$d/joins.sas" --schema "$d/inputs.csv" \
  --target pyspark --spark-profile generic --spark-fidelity idiomatic \
  --spark-native-inputs --output "$d/joins.py"
lua cli/sas2pyspark --input "$d/lazy.sas" --schema "$d/inputs.csv" \
  --target pyspark --spark-lazy-work --spark-native-inputs --retain-macros --output "$d/lazy.py"
