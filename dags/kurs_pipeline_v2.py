from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests
import pandas as pd

# 1. Fungsi ETL Tunggal (Menggunakan PostgresHook resmi Airflow)
def run_etl_kurs():
    # --- EXTRACT ---
    url = "https://open.er-api.com/v6/latest/USD"
    response = requests.get(url)
    if response.status_code != 200:
        raise Exception(f"Gagal mengambil data dari API: {response.status_code}")
    
    data = response.json()
    raw_rate = data["rates"]["IDR"]
    raw_time = data["time_last_update_utc"]
    
    # --- TRANSFORM ---
    clean_date = pd.to_datetime(raw_time).strftime('%Y-%m-%d %H:%M:%S')
    fetched_now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    
    # --- LOAD (Menggunakan postgres_default yang baru kita daftarkan) ---
    create_table_query = """
    CREATE TABLE IF NOT EXISTS daily_usd_idr_rates (
        base_currency TEXT,
        target_currency TEXT,
        exchange_rate NUMERIC,
        last_updated TEXT,
        fetched_at TEXT
    );
    """
    
    insert_query = """
    INSERT INTO daily_usd_idr_rates (base_currency, target_currency, exchange_rate, last_updated, fetched_at)
    VALUES (%s, %s, %s, %s, %s);
    """
    
    # Memanggil koneksi 'postgres_default' yang mengarah ke financial_db
    hook = PostgresHook(postgres_conn_id='postgres_default')
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    try:
        # Eksekusi pembuatan tabel jika belum ada
        cursor.execute(create_table_query)
        # Eksekusi insert data kurs terbaru
        cursor.execute(insert_query, ('USD', 'IDR', float(raw_rate), clean_date, fetched_now))
        conn.commit()
        print(f"✅ [SUCCESS] 1 USD = {raw_rate} IDR sukses disimpan ke financial_db!")
    except Exception as e:
        conn.rollback()
        raise Exception(f"Gagal menyimpan data ke database: {str(e)}")
    finally:
        cursor.close()
        conn.close()

# 2. Definisi Konfigurasi DAG Airflow
default_args = {
    'owner': 'data_engineer',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='idr_kurs_monitor_fresh',
    default_args=default_args,
    description='Pipeline Kurs USD-IDR Menggunakan Koneksi Terdaftar',
    schedule='@daily',
    start_date=datetime(2026, 6, 1),
    catchup=False,
) as dag:

    # Task Tunggal Pelaksana ETL
    proses_etl = PythonOperator(
        task_id='jalan_kan_etl_kurs',
        python_callable=run_etl_kurs
    )