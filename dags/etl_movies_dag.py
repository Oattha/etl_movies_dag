from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests, pandas as pd, sqlite3, os

# 🔑 TMDb API Key
API_KEY = "8d4f1199afc0ff8b31997506a57ec566"   # <== ใส่ key ของคุณที่นี่

# 📂 Data directory
DATA_DIR = "/opt/airflow/data"
os.makedirs(DATA_DIR, exist_ok=True)

def extract(**context):
    """ดึงหนังที่เข้าฉายในประเทศไทย (เฉพาะวันนี้)"""
    records = []
    log_lines = []

    run_date = context["ds"]  # วันที่รัน DAG เช่น 2025-09-23

    for page in [1, 2]:
        url = (
            f"https://api.themoviedb.org/3/discover/movie"
            f"?api_key={API_KEY}&language=th-TH"
            f"&region=TH"
            f"&primary_release_date.gte={run_date}"
            f"&primary_release_date.lte={run_date}"
            f"&sort_by=popularity.desc&page={page}"
        )
        r = requests.get(url)
        movies = r.json().get("results", [])

        for m in movies:
            movie_id = m["id"]
            detail_url = f"https://api.themoviedb.org/3/movie/{movie_id}?api_key={API_KEY}&language=th-TH"
            d = requests.get(detail_url).json()

            title = d.get("title")
            release_date = d.get("release_date")
            revenue = d.get("revenue", 0)

            line = f"🎬 {title} ({release_date}) | Revenue: ${revenue:,}"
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
                "revenue": int(revenue or 0),
            })

    # 🔹 ลบไฟล์เก่าก่อนเซฟใหม่ (กันซ้อน)
    raw_path = os.path.join(DATA_DIR, "raw.json")
    if os.path.exists(raw_path):
        os.remove(raw_path)

    # save raw JSON (array)
    pd.DataFrame(records).to_json(raw_path, orient="records")
    print(f"✅ Extracted {len(records)} movies released today in TH")

    # 🔹 prepare log text
    summary_line = f"Total movies today: {len(records)}"
    log_block = f"=== Run date: {run_date} ===\n" + "\n".join(log_lines) + f"\n{summary_line}\n"

    # 🔹 เขียน log รายวัน
    daily_log = os.path.join(DATA_DIR, f"movies_log_{run_date}.txt")
    with open(daily_log, "w", encoding="utf-8") as f:
        f.write(log_block)
    print(f"📝 Saved daily log: {daily_log}")

    # 🔹 append log รวมทุกวัน
    all_log = os.path.join(DATA_DIR, "movies_log_all.txt")
    with open(all_log, "a", encoding="utf-8") as f:
        f.write("\n" + log_block)
    print(f"📝 Appended to all log: {all_log}")

def transform(**context):
    """Clean & Save CSV"""
    raw_path = os.path.join(DATA_DIR, "raw.json")

    try:
        raw = pd.read_json(raw_path)
        print("📥 Read raw.json as JSON array")
    except ValueError:
        raw = pd.read_json(raw_path, lines=True)
        print("📥 Read raw.json as JSON Lines")

    df = pd.DataFrame(raw)

    run_date = context["ds"]
    csv_name = f"movies_{run_date}.csv"
    csv_path = os.path.join(DATA_DIR, csv_name)

    # save CSV รายวัน + latest
    df.to_csv(csv_path, index=False, encoding="utf-8-sig")
    df.to_csv(os.path.join(DATA_DIR, "movies_latest.csv"), index=False, encoding="utf-8-sig")
    print(f"✅ Cleaned & Saved {csv_path}")

def load(**context):
    """โหลดเข้า SQLite แบบสะสม (append) พร้อม run_date"""
    df = pd.read_csv(os.path.join(DATA_DIR, "movies_latest.csv"))

    # เพิ่มคอลัมน์ run_date สำหรับอ้างอิงวันที่รัน DAG
    run_date = context["ds"]
    df["run_date"] = run_date

    db_path = os.path.join(DATA_DIR, "movies.db")
    con = sqlite3.connect(db_path)

    # ✅ สร้างตารางถ้ายังไม่มี (รวม run_date ด้วย)
    con.execute("""
        CREATE TABLE IF NOT EXISTS movies (
            id INTEGER,
            title TEXT,
            release_date TEXT,
            language TEXT,
            overview TEXT,
            popularity REAL,
            vote_average REAL,
            vote_count INTEGER,
            revenue INTEGER,
            run_date TEXT
        );
    """)

    # ✅ append ข้อมูลเข้าไป
    df.to_sql("movies", con, if_exists="append", index=False)

    con.close()
    print(f"✅ Loaded {len(df)} rows into SQLite {db_path} (run_date={run_date})")

# DAG definition
default_args = {
    "owner": "etl",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="etl_movies_dag",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="0 3 * * *",  # ✅ รันทุกวัน 9 โมง UTC (16:00 ไทย)
    catchup=False,
) as dag:

    t1 = PythonOperator(task_id="extract", python_callable=extract, provide_context=True)
    t2 = PythonOperator(task_id="transform", python_callable=transform, provide_context=True)
    t3 = PythonOperator(task_id="load", python_callable=load, provide_context=True)

    t1 >> t2 >> t3
