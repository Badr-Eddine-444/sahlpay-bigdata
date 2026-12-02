FROM apache/spark:3.5.1

USER root

RUN mkdir -p /tmp/ivy && \
    printf "print('Maven dependencies resolved')\n" > /tmp/resolve_deps.py && \
    /opt/spark/bin/spark-submit \
      --master "local[1]" \
      --conf spark.jars.ivy=/tmp/ivy \
      --repositories https://repos.spark-packages.org/ \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,graphframes:graphframes:0.8.3-spark3.5-s_2.12 \
      /tmp/resolve_deps.py && \
    cp /tmp/ivy/jars/*.jar /opt/spark/jars/ && \
    rm -rf /tmp/ivy /tmp/resolve_deps.py

RUN pip install --no-cache-dir \
    delta-spark==3.2.0 \
    graphframes \
    numpy \
    pandas

WORKDIR /opt/spark/work-dir

USER spark
