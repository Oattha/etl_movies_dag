# /opt/airflow/dags/etl_movies_tmdb_major.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests, pandas as pd, sqlite3, os

# 📂 Data directory
DATA_DIR = "/opt/airflow/data"
os.makedirs(DATA_DIR, exist_ok=True)

# 🎬 cinema_id ของ เมเจอร์ โลตัส กำแพงแสน
CINEMA_ID = "1737"

# ---------------------------
# Extract from Major
# ---------------------------
def extract_major(**context):
    """Extract showtimes from Major Cineplex (Lotus Kamphaeng Saen)"""
    url = "https://www.majorcineplex.com/apis/get_movie_showtimes"
    params = {
        "lang": "th",
        "date": datetime.today().strftime("%Y-%m-%d"),  # ใช้ format YYYY-MM-DD
        "cinema_id": CINEMA_ID
    }
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": f"https://www.majorcineplex.com/cinema/{CINEMA_ID}",
        "Accept": "application/json, text/javascript, */*; q=0.01",
    }

    # ❌ กันเผื่อถูก redirect
    res = requests.get(url, params=params, headers=headers, timeout=30, allow_redirects=False)

    print("🔎 Request URL:", res.url)
    print("🔎 Status:", res.status_code)

    if res.status_code != 200:
        raw_path = os.path.join(DATA_DIR, "major_error.html")
        with open(raw_path, "w", encoding="utf-8") as f:
            f.write(res.text)
        raise Exception(f"Major API error {res.status_code}. Saved to {raw_path}")

    try:
        data = res.json()
    except Exception:
        html_path = os.path.join(DATA_DIR, "major_error.html")
        with open(html_path, "w", encoding="utf-8") as f:
            f.write(res.text)
        raise Exception(f"Cannot parse JSON. Saved response to {html_path}")

    # 🔽 debug: ดูว่ามี key อะไรบ้าง
    print("🔑 Keys from response:", list(data.keys()))

    showtimes = []
    for movie in data.get("movies", []):
        title_th   = movie.get("title_th")
        title_en   = movie.get("title_en")
        release_dt = movie.get("release_date")
        rating     = movie.get("rating")
        duration   = movie.get("duration")

        for show in movie.get("showtimes", []):
            showtimes.append({
                "title_th": title_th,
                "title_en": title_en,
                "release_date": release_dt,
                "rating": rating,
                "duration": duration,
                "cinema": show.get("cinema_name"),
                "screen": show.get("screen_name"),
                "time": show.get("showtime"),
            })

    # 👉 กันกรณีไม่มีข้อมูล
    if not showtimes:
        print("⚠️ No showtimes found. Check raw response at major_error.html")
    else:
        df = pd.DataFrame(showtimes)
        csv_path = os.path.join(DATA_DIR, "major_latest.csv")
        df.to_csv(csv_path, index=False, encoding="utf-8-sig")
        print(f"✅ Extracted {len(showtimes)} showtimes from Major")
        print(f"📂 Saved to {csv_path}")


# ---------------------------
# Load to SQLite (separate table)
# ---------------------------
def load_major(**context):
    """Load Major showtimes into SQLite (table: showtimes_major)"""
    csv_path = os.path.join(DATA_DIR, "major_latest.csv")
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"{csv_path} not found. Run extract_major first.")

    df = pd.read_csv(csv_path)
    df["run_date"] = context["ds"]  # Airflow execution date (YYYY-MM-DD)

    db_path = os.path.join(DATA_DIR, "movies.db")
    con = sqlite3.connect(db_path)

    con.execute("""
        CREATE TABLE IF NOT EXISTS showtimes_major (
            title_th TEXT,
            title_en TEXT,
            release_date TEXT,
            rating TEXT,
            duration TEXT,
            cinema TEXT,
            screen TEXT,
            time TEXT,
            run_date TEXT
        );
    """)
    df.to_sql("showtimes_major", con, if_exists="append", index=False)
    con.close()
    print(f"✅ Loaded {len(df)} rows into {db_path} (table: showtimes_major, run_date={context['ds']})")


# ---------------------------
# Airflow DAG
# ---------------------------
default_args = {
    "owner": "etl",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# 🕛 Schedule: ทุกวัน 12:00 ไทย (05:00 UTC)
with DAG(
    dag_id="etl_movies_tmdb_major",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="0 5 * * *",  # 05:00 UTC daily
    catchup=False,
    description="Extract Major Cineplex showtimes (Lotus Kamphaeng Saen) and load to SQLite",
) as dag:

    t_extract_major = PythonOperator(
        task_id="extract_major",
        python_callable=extract_major,
    )

    t_load_major = PythonOperator(
        task_id="load_major",
        python_callable=load_major,
    )

    t_extract_major >> t_load_major
