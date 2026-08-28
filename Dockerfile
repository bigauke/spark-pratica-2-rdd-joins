FROM python:3.10-slim

# Instalação do Java JRE (necessário para o PySpark) e utilitários
RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jre-headless procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Instalação do PySpark via pip
RUN pip install --no-cache-dir pyspark==3.5.1

WORKDIR /app
COPY . /app

CMD ["python", "atividade_2_rdds_join.py"]
