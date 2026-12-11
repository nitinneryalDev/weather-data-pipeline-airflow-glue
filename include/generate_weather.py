"""
Roz ka mausam (weather) ka gandi CSV banane wali script.

Kya karti hai:
  - 20 shehron ka ek din ka mausam banati hai (city, date, temperature_c, humidity, rain_mm)
  - jaanbujhkar kuch gandi rows daalti hai taaki Glue job ko saaf karne ka kaam mile
  - file ko data/raw/dt=<date>/weather.csv mein likhti hai (dt= wali partition folder)

Chalane ka tareeka (AWS ko nahi chhuti, sirf laptop par file banati hai):
  python3 include/generate_weather.py              # default date 2026-12-08
  python3 include/generate_weather.py 2026-12-09   # koi aur date

Rerun karne par: seed date se banta hai, to same date ka output hamesha bilkul same aayega.
"""
import csv
import random
import sys
from pathlib import Path

# Date command line se lo, nahi di to default
DT = sys.argv[1] if len(sys.argv) > 1 else "2026-12-08"

CITIES = [
    "Sydney", "Melbourne", "Brisbane", "Perth", "Adelaide",
    "Canberra", "Hobart", "Darwin", "Mumbai", "Delhi",
    "Pune", "Bengaluru", "Chennai", "Kolkata", "Jaipur",
    "Hyderabad", "Ahmedabad", "Lucknow", "Nagpur", "Kochi",
]

# Seed date se banao: same date = same data (rerun par file same rahegi)
random.seed(DT)

rows = []
for city in CITIES:
    rows.append({
        "city": city,
        "date": DT,
        "temperature_c": round(random.uniform(12, 38), 1),
        "humidity": random.randint(30, 95),
        "rain_mm": round(random.choice([0, 0, 0, 1.2, 3.5, 8.0, 15.4]), 1),
    })

# ---- Jaanbujhkar gandi rows ----
# 1) temperature mein "NA" (number ki jagah text)
rows[2]["temperature_c"] = "NA"
rows[9]["temperature_c"] = "NA"

# 2) humidity 100 se upar (physically galat)
rows[4]["humidity"] = 130
rows[13]["humidity"] = 250

# 3) city khali
rows[6]["city"] = ""
rows[15]["city"] = ""

# 4) negative rain
rows[8]["rain_mm"] = -5.0
rows[17]["rain_mm"] = -12.3

# 5) duplicate rows (poori ki poori row dobara)
rows.append(dict(rows[0]))
rows.append(dict(rows[10]))
rows.append(dict(rows[10]))

# Output folder: data/raw/dt=<date>/weather.csv
out_dir = Path(__file__).resolve().parent.parent / "data" / "raw" / f"dt={DT}"
out_dir.mkdir(parents=True, exist_ok=True)
out_file = out_dir / "weather.csv"

with open(out_file, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=["city", "date", "temperature_c", "humidity", "rain_mm"])
    writer.writeheader()
    writer.writerows(rows)

print(f"Likh diya: {out_file}  ({len(rows)} rows)")
