from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests, pandas as pd, sqlite3, os

# 🔑 TMDb API Key
API_KEY = "8d4f1199afc0ff8b31997506a57ec566"

# 📂 Data directory
DATA_DIR = "/opt/airflow/data"
os.makedirs(DATA_DIR, exist_ok=True)

def extract_nowplaying(**context):
    """ดึงหนังที่กำลังฉายในโรงประเทศไทย (Now Playing)"""
    records, log_lines = [], []

    for page in [1, 2]:
        url = (
            f"https://api.themoviedb.org/3/movie/now_playing"
            f"?api_key={API_KEY}&language=th-TH&region=TH&page={page}"
        )
        r = requests.get(url)
        movies = r.json().get("results", [])

        for m in movies:
            movie_id = m["id"]
            detail_url = f"https://api.themoviedb.org/3/movie/{movie_id}?api_key={API_KEY}&language=th-TH"
            d = requests.get(detail_url).json()

            title = d.get("title")
            release_date = d.get("release_date")

            line = f"🎬 {title} ({release_date})"
            print(line)
            log_lines.append(line)

            records.append({
                "id": d.get("id"),
                "title": title,
                "release_date": release_date,
                "language": d.get("original_language"),
                "overview": d.get("overview") or "No overview available",
                "popularity": float(d.get("popularity") or 0.0),
                "vote_average": float(d.get("vote_average") or 0.0),
                "vote_count": int(d.get("vote_count") or 0),
            })

    raw_path = os.path.join(DATA_DIR, "nowplaying_raw.json")
    pd.DataFrame(records).to_json(raw_path, orient="records")
    print(f"✅ Extracted {len(records)} movies now playing in TH")

def transform_nowplaying(**context):
    """Clean & Save CSV for now playing"""
    raw_path = os.path.join(DATA_DIR, "nowplaying_raw.json")
    raw = pd.read_json(raw_path)
    df = pd.DataFrame(raw)

    run_date = context["ds"]
    csv_name = f"nowplaying_{run_date}.csv"
    csv_path = os.path.join(DATA_DIR, csv_name)

    df.to_csv(csv_path, index=False, encoding="utf-8-sig")
    df.to_csv(os.path.join(DATA_DIR, "nowplaying_latest.csv"), index=False, encoding="utf-8-sig")
    print(f"✅ Cleaned & Saved {csv_path}")

def load_nowplaying(**context):
    """โหลดเข้า SQLite (append) ลง table etl_movies_nowplayingThai"""
    df = pd.read_csv(os.path.join(DATA_DIR, "nowplaying_latest.csv"))
    run_date = context["ds"]
    df["run_date"] = run_date

    db_path = os.path.join(DATA_DIR, "movies.db")
    con = sqlite3.connect(db_path)

    # ✅ ใช้ชื่อตารางใหม่ etl_movies_nowplayingThai
    con.execute("""
        CREATE TABLE IF NOT EXISTS etl_movies_nowplayingThai (
            id INTEGER,
            title TEXT,
            release_date TEXT,
            language TEXT,
            overview TEXT,
            popularity REAL,
            vote_average REAL,
            vote_count INTEGER,
            run_date TEXT
        );
    """)

    # ✅ append ข้อมูลเข้าไป
    df.to_sql("etl_movies_nowplayingThai", con, if_exists="append", index=False)

    con.close()
    print(f"✅ Loaded {len(df)} rows into SQLite {db_path} (table=etl_movies_nowplayingThai, run_date={run_date})")

# ⚙️ DAG definition
default_args = {
    "owner": "etl",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="etl_movies_nowplaying_dag",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="0 4 * * *",  # รันทุกวัน 11 โมง UTC (18:00 ไทย)
    catchup=False,
) as dag:

    t1 = PythonOperator(task_id="extract_nowplaying", python_callable=extract_nowplaying, provide_context=True)
    t2 = PythonOperator(task_id="transform_nowplaying", python_callable=transform_nowplaying, provide_context=True)
    t3 = PythonOperator(task_id="load_nowplaying", python_callable=load_nowplaying, provide_context=True)

    t1 >> t2 >> t3
