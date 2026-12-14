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

"""Run a trusted generic-profile job in a disposable Spark warehouse."""
import argparse
from pathlib import Path
import runpy
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


def main(job):
    run = runpy.run_path(str(job))["run"]
    with TemporaryDirectory() as directory:
        spark = (SparkSession.builder.master("local[2]").appName("SAS quick start")
                 .config("spark.ui.enabled", "false")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.shuffle.partitions", "2")
                 .config("spark.sql.warehouse.dir", Path(directory).as_uri())
                 .getOrCreate())
        try:
            spark.sparkContext.setLogLevel("ERROR")
            orders = [(1., 125., 15.), (2., 95., None), (3., 100., 0.)]
            spark.createDataFrame(orders, "id double, amount double, discount double").createOrReplaceTempView("orders")
            result, = run(spark)
            actual = [tuple(row) for row in result.collect()]
            expected = [(1., 110., 1.), (2., 95., 0.), (3., 100., 1.)]
            if result.columns != ["id", "net", "priority"] or actual != expected:
                raise AssertionError((result.columns, actual))
            print(result.columns)
            print(actual)
        finally:
            spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", type=Path)
    main(parser.parse_args().job)
