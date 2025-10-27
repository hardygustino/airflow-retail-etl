FROM apache/airflow:2.10.5-python3.11

USER root

# Tambahkan toolchain & dev libs (tanpa menghapus paketmu yang lama)
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        build-essential \
        gcc \
        python3-dev \
        libpq-dev \
        default-libmysqlclient-dev \
        # Paketmu yang sudah ada - tetap dipertahankan
        default-mysql-client \
        libmariadb-dev \
        postgresql-client \
        curl && \
    rm -rf /var/lib/apt/lists/*

USER airflow

# Pakai constraints agar versi provider & deps kompatibel dengan Airflow 2.10.5 + Python 3.11
ARG AIRFLOW_CONSTRAINTS_FILE="https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"

# Install providers & libs. Semua paketmu dipertahankan.
# - Providers TIDAK dipin manual: biarkan constraints yang milih versi kompatibel
# - Tambah mysqlclient (driver C yang dipakai MySqlHook)
RUN pip install --no-cache-dir \
    apache-airflow-providers-postgres \
    apache-airflow-providers-mysql \
    psycopg2-binary==2.9.7 \
    mysqlclient \
    pymysql==1.1.0 \
    mysql-connector-python==8.1.0 \
    pandas==2.0.3 \
    numpy==1.24.3 \
    python-dotenv==1.0.0 \
    requests==2.31.0 \
    --constraint "${AIRFLOW_CONSTRAINTS_FILE}"
