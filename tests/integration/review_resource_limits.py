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

"""Linux-only bounded compiler probes. Only the Lua child receives the memory cap."""
import resource
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory


def limit_memory():
    cap = 64 * 1024 * 1024
    resource.setrlimit(resource.RLIMIT_AS, (cap, cap))


def check():
    failures = []
    with TemporaryDirectory() as directory:
        path = Path(directory) / "probe.sas"
        for body in ("array a[1000000];", "array a[4096] $ 32767;",
                     "array a[200] $ 32767 _temporary_;",
                     "array a[100] $ 2000; array b[100] $ 2000;",
                     "array a[513];", "array a[512] $ 1024;"):
            path.write_text(f"data stress; {body} run;")
            try:
                result = subprocess.run(["lua", "cli/sas2pyspark", "-i", path, "-t", "pyspark",
                                         "--spark-profile", "generic", "-o", "-"],
                                        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                                        text=True, timeout=10, preexec_fn=limit_memory)
                diagnostic = result.stderr.strip()
                print(body, result.returncode, diagnostic)
                if result.returncode != 1 or "SEM-ARRAY" not in diagnostic:
                    failures.append(body)
            except subprocess.TimeoutExpired:
                failures.append(body)
    return failures


if __name__ == "__main__":
    raise SystemExit(bool(check()))
