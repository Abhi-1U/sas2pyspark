#!/usr/bin/env bash
# MIT License
#
# Copyright (c) 2026 Abhishek Ulayil
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

# Verify installed files without importing a host-mounted copy of sas_runtime.
set -euo pipefail
cd "$(dirname "$0")/../.."
sha256sum sas_runtime/*.py | docker compose -f docker/lakehouse/compose.yaml exec -T spark python -I -c '
from hashlib import sha256
from pathlib import Path
import sys
import mpmath, pyspark, sas_runtime

root = Path(sas_runtime.__file__).parent
expected = {Path(name).name: digest for digest, name in (line.split() for line in sys.stdin)}
actual = {p.name: sha256(p.read_bytes()).hexdigest() for p in root.glob("*.py")}
errors = sorted(k for k in expected.keys() | actual.keys() if expected.get(k) != actual.get(k))
if errors:
    raise SystemExit("Rebuild and recreate the Spark service. Runtime differences: " + ", ".join(errors))
print(f"Verified {len(expected)} runtime files in {root}, PySpark {pyspark.__version__}, mpmath {mpmath.__version__}")
'
