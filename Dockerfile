FROM apache/spark:4.3.0-python3

WORKDIR /opt/spark/work-dir
ENV PYTHONPATH=/opt/spark/work-dir PYTHONDONTWRITEBYTECODE=1
COPY make_data.py spark_job.py test_spark_job.py ./
RUN python3 make_data.py 100000

CMD ["/opt/spark/bin/spark-submit", "spark_job.py"]
