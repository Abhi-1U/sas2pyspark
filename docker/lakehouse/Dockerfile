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

FROM python:3.10-slim-bookworm AS spark

RUN sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list.d/debian.sources \
    && apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl openjdk-17-jre-headless lua5.4 lua-lpeg \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/sas2pyspark
COPY pyproject.toml LICENSE ./
COPY sas_runtime ./sas_runtime
RUN pip install --no-cache-dir --disable-pip-version-check '.[delta]' boto3==1.38.46

# Spark 3.5.1 ships Hadoop 3.3.4. Install the connectors directly so jobs also
# run offline and do not each resolve their own copy of the same dependencies.
RUN set -eu; \
    jars="$(python -c 'import pathlib, pyspark; print(pathlib.Path(pyspark.__file__).parent / "jars")')"; \
    maven=https://repo.maven.apache.org/maven2; \
    for artifact in \
      io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar \
      io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar; \
    do curl -fSsL --retry 3 "$maven/$artifact" -o "$jars/$(basename "$artifact")"; done

# The compiler creates files with LuaFileSystem; Spark launchers use ps.
RUN apt-get update \
    && apt-get install -y --no-install-recommends lua-filesystem procps \
    && rm -rf /var/lib/apt/lists/*

ENV SPARK_CONF_DIR=/opt/spark-conf \
    PYSPARK_PYTHON=python
COPY docker/lakehouse/spark-defaults.conf /opt/spark-conf/spark-defaults.conf
COPY docker/lakehouse/bootstrap_bucket.py /opt/lakehouse/bootstrap_bucket.py
WORKDIR /workspace
CMD ["sleep", "infinity"]

FROM apache/hive:3.1.3 AS metastore

USER root
# The Hive image uses Hadoop 3.1.0, so its S3A connector is separate from Spark's.
ADD --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.1.0/hadoop-aws-3.1.0.jar /opt/hive/lib/hadoop-aws-3.1.0.jar
ADD --chmod=0644 https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.11.271/aws-java-sdk-bundle-1.11.271.jar /opt/hive/lib/aws-java-sdk-bundle-1.11.271.jar
# Remove Hive's older bundled driver so PostgreSQL can keep SCRAM authentication.
RUN find "$HIVE_HOME/lib" "$HADOOP_HOME/share" -name 'postgresql*.jar' -delete
ADD --chmod=0644 https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar /opt/hive/lib/postgresql.jar
COPY docker/lakehouse/metastore.sh docker/lakehouse/core-site.xml docker/lakehouse/hive-site.xml /opt/lakehouse/
RUN cp /opt/lakehouse/core-site.xml "$HADOOP_HOME/etc/hadoop/core-site.xml" \
    && cp /opt/lakehouse/hive-site.xml "$HIVE_HOME/conf/hive-site.xml"
USER hive
ENTRYPOINT ["bash", "/opt/lakehouse/metastore.sh"]
