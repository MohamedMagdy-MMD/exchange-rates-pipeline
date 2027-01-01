FROM apache/airflow:3.4.1-python3.12
COPY requirements.txt /tmp/de03-requirements.txt
RUN pip install --no-cache-dir "apache-airflow==3.4.1" -r /tmp/de03-requirements.txt
