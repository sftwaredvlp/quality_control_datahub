# quality-control-data-hub

Minimal production-flavoured data pipeline that ingests a Kaggle manufacturing quality dataset, applies PySpark transformations & data quality (DQ) checks, and loads curated results into a Postgres warehouse. Orchestrated by Apache Airflow, fully containerised via Docker Compose.

## Amaç (Purpose)
Kaggle `podsyp/production-quality` veri seti indirilir → ham dosya saklanır → PySpark ile dönüştürülür & DQ uygulanır → sonuçlar Postgres (şema: `qcdh`) içinde tabloya yüklenir → depoda ek DQ kontrolleri yapılır.

## Mimarî Akış
```
          +----------------+
          |  KaggleHub     |
          +--------+-------+
                   |
         list_kaggle_files
                   |
                   v
        +----------+-----------+
        |  ingest_raw (CSV)    |  -> dags/data/raw/
        +----------+-----------+
                   |
                   v
        +----------+-----------+
        | spark_transform      |  Cleansing, feature eng, DQ
        +----------+-----------+
                   |
         Parquet ->| dags/data/curated/
                   v
        +----------+-----------+
        | create_schema_tables |
        +----------+-----------+
                   |
                   v
        +----------+-----------+
        | load_to_postgres     |  UPSERT
        +----------+-----------+
                   |
                   v
        +----------+-----------+
        | dq_checks_in_warehouse|
        +-----------------------+
```

## Teknolojiler
- Python 3.11
- Apache Airflow 2.9
- PySpark (local[*])
- PostgreSQL 16
- KaggleHub (dataset indirme)
- pandas (hafif kullanım)
- psycopg2-binary

## Dizin Yapısı
```
quality-control-data-hub/
├─ docker/
│  ├─ airflow.Dockerfile
│  └─ requirements.txt
├─ dags/
│  ├─ quality_control_dag.py
│  ├─ pipelines/
│  │  ├─ ingest.py
│  │  ├─ transform_spark.py
│  │  └─ load_postgres.py
│  ├─ sql/
│  │  ├─ create_schema.sql
│  │  ├─ create_tables.sql
│  │  └─ dq_checks.sql
│  └─ data/
│     ├─ raw/
│     └─ curated/
├─ include/
│  └─ spark_session.py
├─ .env.example
├─ docker-compose.yml
├─ Makefile
├─ README.md
└─ LICENSE (MIT)
```

## Kurulum (Setup)
Ön koşullar: Docker & Docker Compose kurulu olmalı, Kaggle API anahtarınız `kaggle.json` hazır olmalı.

### 1. Ortam Değişkenleri
```
cp .env.example .env
```
Gerekirse düzenleyin (özellikle Windows kullanıcıları için yol).

### 2. Kaggle Kimlik Dosyası Mount

Windows örneği (varsayılan compose zaten bu yolu kullanır - kullanıcı adınızı ayarlayın):
```
C:/Users/<username>/.kaggle/kaggle.json -> /opt/airflow/.kaggle/kaggle.json
```
Linux / macOS:
```
/home/<user>/.kaggle/kaggle.json -> /opt/airflow/.kaggle/kaggle.json
```
İsteğe bağlı: `.env` içine `KAGGLE_JSON_PATH` ekleyebilirsiniz.

### 3. Servisleri Başlat
```
make up
```
İlk çalıştırmada image build + Airflow init yapılır.

Airflow UI: http://localhost:8080  (kullanıcı: `airflow` parola: `airflow`)
Postgres: localhost:5432  (DB: `qcdh` kullanıcı/parola `.env` içindeki gibi)

### 4. Smoke Test (Container İçinde)
Servisler ayağa kalktıktan sonra temel kütüphaneler yüklenmiş mi kontrol edin:
```
docker compose exec airflow bash
python -c "import kagglehub; print('kagglehub OK')"
python -c "import pyspark; print('pyspark OK')"
python -c "import psycopg2; print('psycopg2 OK')"
```
### 5. DAG Çalıştırma
Airflow UI üzerinden `quality_control_dag` manuel tetikle.
Dataset dosya seçimi öncelik sırası:
1. Airflow Variable `KAGGLE_FILE_PATH`
2. Airflow Variable `KAGGLE_DATA_FILE` (geri uyum)
3. Env var `KAGGLE_FILE_PATH`
4. Otomatik: dataset içindeki ilk CSV

### 6. Sonuçlar
- Ham CSV: `dags/data/raw/`
- Curated Parquet: `dags/data/curated/production_quality.parquet`
- Postgres tablo: `qcdh.production_quality_fact`
 - Ek Doğrulama: `verification` task loglarında satır sayısı, örnek kayıtlar, DQ sonucu ve süre (elapsed_sec) yer alır.
 - Manuel Özet: Container içinde `python -m pipelines.verify_summary` çalıştırarak JSON özet alabilirsiniz.

## Tablo Şeması (Özet)
```
qcdh.production_quality_fact (
  batch_id text,
  product_id text,
  event_timestamp timestamptz,
  measure_1 numeric,
  measure_2 numeric,
  measure_3 numeric,
  defect_flag boolean,
  defect_reason text,
  batch_defect_rate numeric,
  outlier_flag boolean,
  created_at timestamptz default now(),
  updated_at timestamptz default now(),
  PK(batch_id, product_id, event_timestamp)
)
```

## DQ Kuralları (Spark Aşaması)
- Satır sayısı > 0
- PK alanları null değil
- Negatif ölçümler null’a çevrilir (sonra aralık kontrolü 0..1e6)
- Duplicate PK yok
- Z-score (measure_1) |z| > 3 => `outlier_flag = true`

## Warehouse DQ (Postgres)
Sorgular `dags/sql/dq_checks.sql` içinde:
- rowcount_violation = 0 (satır var mı?)
- null_key_violations = 0
- duplicate_rows = 0
- neg_m1/neg_m2/neg_m3 = 0 (negatif ölçüm kalmamalı)
Eşik ihlali olursa DAG fail.

## Make Komutları
```
make up      # build + compose up (init dahil)
make logs    # airflow container logları
make psql    # Postgres shell
make down    # servisleri durdur
make clean   # +volumes temizler
```

## Yaygın Hatalar (FAQ)
1. kaggle.json bulunamadı -> Mount yolunu ve izinleri kontrol edin; Windows için backslash yerine forward slash kullanın.
2. Ağ/proxy hatası -> Gerekirse yeniden deneyin; Kaggle rate limitlerini aşmayın.
3. PySpark bellek hatası -> Dataset büyükse spark config’te ek ayar gerekebilir (bu demo minimaldir).
4. DQ fail -> Airflow task loglarını inceleyin; sorunlu satırları ham CSV’de doğrulayın.

## Geliştirme Notları
- Minimal bağımlılık.
- Local Spark (cluster kurulumu yok).
- COPY + UPSERT (temp table) yaklaşımı performans için eklendi.

## Portfolio / Sunum Önerileri
Aşağıdaki artefact ve ekran görüntüleri portföy sunumunu güçlendirir:
1. Airflow UI'da başarılı `quality_control_dag` run (Gantt veya Graph view). 
2. `dags/data/raw/` klasörü listesi (indirilen kaynak CSV).
3. `dags/data/curated/production_quality.parquet` için `printSchema()` çıktısı.
4. Postgres: `SELECT COUNT(*) FROM qcdh.production_quality_fact;` sonucu.
5. Örnek satırlar: `SELECT * FROM qcdh.production_quality_fact LIMIT 5;`.
6. DQ task loglarından PASS satırları. 
7. (Opsiyonel) Performans notu: COPY + UPSERT ile X satır ~N saniye (gerçek koşumdan aldığınız ölçümle doldurun).

Ek geliştirme fikirleri:
- Great Expectations / Soda Core ile genişletilmiş DQ.
- Airflow parametreleri ile dinamik tarih aralığı / alt klasör ingest.
- pytest ile fonksiyonel testler ve CI entegrasyonu.
- Staging + değişiklik tespiti (hash) ve SCD boyut tablolar.

## Lisans
MIT. Ayrıntı için `LICENSE` dosyasına bakınız.
