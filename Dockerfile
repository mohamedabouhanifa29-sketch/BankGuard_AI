FROM quay.io/jupyter/pyspark-notebook:spark-4.0.0
USER root
HEALTHCHECK NONE
COPY config/jars.py /tmp/
RUN python /tmp/jars.py
COPY requirements.txt /tmp/
RUN pip install --no-cache-dir --retries 5 -r /tmp/requirements.txt
WORKDIR /app
ENV PYTHONPATH=/app SPARK_LOCAL_IP=127.0.0.1 PYSPARK_SUBMIT_ARGS="--driver-memory 1024m pyspark-shell"
ENTRYPOINT ["python","-u"]
