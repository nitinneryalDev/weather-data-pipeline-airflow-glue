# Round 1: Weather Data Pipeline (Airflow 3 + AWS Glue 6.0)

## Main kaun hoon
Nitin, Data Engineer. JavaScript background, Python/SQL/Spark mein weak.
Goal: interview ke liye poora pipeline samajhna aur explain karna.
Is folder ke bahar ka kuch bhi (purane projects, purane AWS resources) KABHI mat chhuo.

## Tumhare liye rules (Claude Code)
1. Hinglish mein samjhao, simple bhasha mein. Naya term aaye to ek line mein example ke saath.
2. Har step se pehle bolo: ye kya hai aur kyun chahiye. Uske baad hi code ya command.
3. Code tum likh sakte ho, par har code mein Hinglish comments do.
4. Har code change ke baad chhota diff dikhao (kya badla).
5. Har step ke baad mujhse poochho:
   - isne kya kiya?
   - dobara run (rerun) karne par kya hoga?
   - ye kab tut sakta hai?
   Mera jawab galat ya adhura ho to samjhao, phir aage badho. Jawab ke bina agla step shuru mat karo.
6. Ek baar mein ek hi step. Lamba plan ek saath mat do.
7. AWS mein koi bhi resource banane ya delete karne se pehle mujhse poochho.
8. Cost ka dhyan: Glue job mein 2 workers (G.1X) se zyada nahi, aur kaam khatam hone par resources delete karne ka reminder do.

## Naming (sab naye, purane se alag)
- S3 prefix: `r1/`
- Glue database: `r1_db`
- Crawlers: `r1_raw_crawler`, `r1_curated_crawler`
- Glue job: `r1_clean`
- DQ ruleset: `r1_weather_dq`
- DAG: `r1_weather_pipeline`
- Region: ap-southeast-2
- Bucket: `r1-weather-5914-apse2` (nayi, sirf is round ke liye). Andar `r1/` prefix use karo. Purani bucket aur `nitin/` prefix ko mat chhuo

## Data
Roz ka mausam: city, date, temperature_c, humidity, rain_mm.
Jaanbujhkar gandi rows banao: temperature mein "NA", humidity 100 se upar, city khali, duplicate rows, negative rain.
Cleaning rules main khud sochunga, tum sirf hint do.

## Pipeline flow
S3 raw (dt= partition) -> S3 sensor -> raw crawler -> Glue job (clean) -> curated Parquet + rejected CSV -> curated crawler -> Data Quality (DQDL) -> Athena query -> notification

## Steps ka order
0. Docker, AWS CLI aur region check
1. Naya Astro project is folder mein
2. S3 mein weather data upload
3. Raw crawler chalao, table dekho
4. Glue job likho aur manually chalao
5. Data Quality ruleset
6. Athena se result verify karo
7. Airflow DAG, ek-ek task karke
8. Rerun (idempotency check) aur backfill

## Round khatam hone par
Main interview wale 3 sawal poochhunga. Phir saare r1 resources delete karne ki list do.