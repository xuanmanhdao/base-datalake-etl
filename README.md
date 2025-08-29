Mô hình **Entity-first** (chọn cột qua getter, ghi bảng qua `write()`, `join` bằng getter) và phần **quy ước đặt tên**.

---

# VTB Datalake — ETL (Entity-first)

ETL chạy trên **IBM Cloud Pak for Data / Watson Studio** với **PySpark Notebooks**. Mọi logic ETL đều thao tác qua **Entity** (class ánh xạ bảng) để bảo trì dễ dàng:

* Chọn cột: dùng `entity.select(df, entity.getter, …)` (không hard-code tên cột).
* Gán/biến đổi cột: `entity.set_*()` / `entity.set()`
* Ghi bảng: dùng `entity.write(df, catalog=..., overwrite_partitions=...)` (Iceberg Writer V2).
* Join: điều kiện join dùng **getter** của 2 entity (ví dụ `c2.customer_id() == c_l.customer_id()`).
* Streaming sink: dùng `.toTable(entity.fqn(catalog))`.

## Phân tầng dữ liệu

* **Catalog (Zone)**:
  `vtb_landingzone` (LDZ), `vtb_standardizedzone` (SDZ), `vtb_curatedzone` (CRZ)
* **Domain (Schema)**: `PRF`, `TXN`, `C360`, …
* **Bảng**: UPPER\_SNAKE\_CASE (ví dụ: `CUSTOMER`, `CUSTOMER_SCD2`, `TRANS`)

---

## 1) Cấu trúc thư mục

```
vtb-datalake/
├── README.md
├── common/
│   ├── spark_session.py          # build SparkSession từ YAML (merge + flatten spark.*)
│   └── config_loader.py          # helper đọc YAML
├── config/
│   ├── env/
│   │   ├── dev.yaml              # cấu hình theo môi trường (Oracle JDBC, logging…)
│   │   ├── uat.yaml
│   │   └── prod.yaml
│   └── spark/
│       ├── common.yaml           # CẤU HÌNH SPARK CHUẨN (CAS signer, Hive MDS, catalogs…)
│       ├── dev.yaml              # override cho DEV (vd. shuffle.partitions)
│       ├── uat.yaml
│       └── prod.yaml
├── entities/                     # ánh xạ bảng ↔ class (get/set/fqn/write)
│   ├── base.py                   # BaseEntity: fqn(), c(), select(), set(), write()
│   ├── prf/
│   │   ├── customer.py           # entity CUSTOMER (PRF)
│   │   └── customer_scd1.py      # entity PRF.CUSTOMER_SCD1 (kế thừa Customer)
│   │   └── customer_scd2.py      # entity CUSTOMER_SCD2 (PRF)
│   ├── c360/
│   │   └── customer_daily_facts.py   # entity C360.CUSTOMER_DAILY_FACTS (helper build facts)
│   └── txn/
│       └── transaction.py        # entity TRANS (TXN) – dùng cho streaming
├── etl/
│   └── notebooks/
│       ├── vtb_landingzone/
│       │   ├── PRF/
│       │   │   └── NB_SRC2LDZ_PROFILE_CUSTOMER.ipynb      # Oracle -> Iceberg (landing)
│       │   └── TXN/
│       │       └── NB_STREAM_TXN_TO_LDZ.ipynb             # Kafka -> Iceberg (landing)
│       ├── vtb_standardizedzone/
│       │   └── PRF/
│       │       ├── NB_LDZ2SDZ_PROFILE_CUSTOMER_SCD1.ipynb # SCD1 (DF API)
│       │       └── NB_LDZ2SDZ_PROFILE_CUSTOMER_SCD2.ipynb # SCD2 (join qua getter)
│       └── vtb_curatedzone/
│           └── C360/
│               └── NB_SDZ2CRZ_DOMAIN_C360_FACTS.ipynb     # ví dụ facts sang curated
└── tests/
    └── test_scd2_merge.py        # chỗ gắn unit test cho logic SCD
```

---

## 2) Yêu cầu môi trường

* **CP4D/Watson Studio** (hoặc Spark cluster tương thích Iceberg v2 writer).
* Quyền truy cập **Object Storage** theo cấu hình **WatsonxCredentialsProvider** + **CAS signer**.

---

## 3) Cấu hình

### 3.1. Chọn môi trường chạy

Thiết lập biến môi trường trước khi chạy notebook (DEV mặc định):

```bash
export ENV_FILE=config/env/dev.yaml
export SPARK_ENV_FILE=config/spark/dev.yaml
```

### 3.2. `config/env/*.yaml`

Khai báo theo môi trường (đã mẫu sẵn), ví dụ DEV:

```yaml
env: dev
sources:
  oracle_profile:
    url: jdbc:oracle:thin:@//ora-dev:1521/ORCL
    user: PROFILE
    password: <pwd-dev>
    fetchsize: 100000
    table: PRF_CUSTOMER
logging: { level: INFO }
```

### 3.3. `config/spark/common.yaml`

Chứa đầy đủ:

* `spark.hadoop.fs.s3a.bucket.*` dùng `com.ibm.iae.s3.credentialprovider.WatsonxCredentialsProvider`
* `spark.hadoop.wxd.*` CAS signature
* Hive Metastore (TLS/cacerts)
* Iceberg catalogs: `vtb_landingzone`, `vtb_standardizedzone`, `vtb_curatedzone`

`common/spark_session.py` sẽ **merge** `common.yaml` với `dev/uat/prod.yaml` rồi **flatten** tất cả khóa dưới `spark.*` vào `SparkSession.builder.config("spark....")`.

---

## 4) Entity-first (get/set/select/write/join)

### BaseEntity (tóm tắt)

* `fqn(catalog, domain=None)` -> `${catalog}.${domain}.${table}`
* `c(name)` -> `Column` (tôn trọng alias nếu có)
* `select(df, *getters_or_names)` -> chọn cột **qua getter** (hoặc tên)
* `set(df, name, value)` -> gán/biến đổi cột
* `write(df, catalog, options=None, partition_by=None, overwrite_partitions=False)` -> ghi Iceberg Writer V2

### 4.1. SRC → LDZ: Oracle → Iceberg
- File: `etl/notebooks/vtb_landingzone/PRF/NB_SRC2LDZ_PROFILE_CUSTOMER.ipynb`
- Luồng chính:
  1. `Customer()` ↔ bảng `PRF.CUSTOMER` (entity)
  2. Read Oracle (JDBC) theo `config/env/*`
  3. `select` cột **qua getter** → `with_audit()` → ví dụ `set_full_name()`
  4. **Ghi** Iceberg: `c.write(df, catalog="vtb_landingzone", options={"write-format":"parquet"})`

### 4.2. LDZ → SDZ: SCD1
- File: `etl/notebooks/vtb_standardizedzone/PRF/NB_LDZ2SDZ_PROFILE_CUSTOMER_SCD1.ipynb`
- Luồng chính:
  1. Đọc LDZ qua `Customer("s")`, window theo `c.customer_id()` & `c.ingest_ts()`
  2. `select` bằng getter (cột cần cho snapshot)
  3. **Ghi**: `CustomerSCD1().write(..., catalog="vtb_standardizedzone", overwrite_partitions=True)`

### 4.3. SDZ → CRZ: Build facts
- File: `etl/notebooks/vtb_curatedzone/C360/NB_SDZ2CRZ_DOMAIN_C360_FACTS.ipynb`
- Luồng chính:
  1. Đọc `CustomerSCD1("s")` từ SDZ
  2. `select` bằng getter: `DT`, `CUSTOMER_ID`
  3. Dùng `CustomerDailyFacts.from_customer_df(...)` để nhóm theo `DT`
  4. **Ghi** curated: `facts.write(..., catalog="vtb_curatedzone", overwrite_partitions=True)`

### 4.4. Streaming: Kafka → LDZ
- File: `etl/notebooks/vtb_landingzone/TXN/NB_STREAM_TXN_TO_LDZ.ipynb`
- Luồng chính:
  1. `Transaction().schema()` để parse JSON
  2. `with_audit()` để thêm `DT/INGEST_TS`
  3. Sink: `.toTable(trx.fqn("vtb_landingzone"))` (Structured Streaming)

---

## 5) Quy ước đặt tên (Naming Conventions)

### 5.1. Catalog / Domain / Table

* **Catalog (zone)**: `vtb_landingzone`, `vtb_standardizedzone`, `vtb_curatedzone`
  (ghi đúng chính tả, toàn chữ thường, có tiền tố `vtb_`).
* **Domain (schema)**: **UPPER\_SNAKE\_CASE ngắn** (ví dụ: `PRF`, `TXN`, `C360`).
* **Table**: **UPPER\_SNAKE\_CASE** (ví dụ: `CUSTOMER`, `CUSTOMER_SCD1`, `CUSTOMER_SCD2`, `TRANS`).
* **FQN**: `catalog.schema.table` (ví dụ: `vtb_landingzone.PRF.CUSTOMER`).

### 5.2. Cột & Partition

* **Cột chuẩn**: **UPPER\_SNAKE\_CASE**.
* **Cột audit** mặc định: `INGEST_TS`, `SRC_SYSTEM`, `DT`.
* **Partition**:

  * LDZ/streaming: `DT`
  * SCD2: `EFFECTIVE_FROM` (hoặc theo entity `partition_cols`)

### 5.3. Notebook

* Định dạng: `NB_<FLOW>_<DOMAIN>_<SUBJECT>.ipynb`

  * `FLOW ∈ {SRC2LDZ, LDZ2SDZ, SDZ2CRZ, STREAM}`
  * `DOMAIN` = schema (ví dụ `PRF`, `TXN`, `C360`)
  * `SUBJECT` = chủ đề nghiệp vụ (ví dụ `PROFILE_CUSTOMER`, `TRANSACTION`, …)
  * Ví dụ: `NB_LDZ2SDZ_PROFILE_CUSTOMER_SCD2.ipynb`, `NB_STREAM_TXN_TO_LDZ.ipynb`.

### 5.4. Python packages & Entities

* **Package/Module**: `snake_case` (`customer.py`, `transaction.py`).
* **Entity class**: `PascalCase` theo nghiệp vụ (ví dụ `Customer`, `CustomerSCD2`, `Transaction`).
* **Getter/Setter**: `lower_snake_case()` (ví dụ `full_name()`, `set_full_name()`).
* **Biến/alias** khi join: ngắn gọn (`"s"`, `"c"`, `"t"`).

### 5.5. File cấu hình

* **YAML**: chữ thường, theo đường dẫn chuẩn:

  * `config/env/{dev,uat,prod}.yaml`
  * `config/spark/{common,dev,uat,prod}.yaml`

---

## 6) Thêm bảng mới — Checklist nhanh

1. **Tạo entity**: `entities/<domain>/<table_lower>.py`

   * Khai báo `domain`, `table`, `partition_cols` (nếu có).
   * Viết getter cho các cột, setter/utility cần thiết (`with_audit` nếu dùng).
2. **Viết notebook** (đúng catalog/domain):

   * `etl/notebooks/<catalog>/<DOMAIN>/NB_<FLOW>_<DOMAIN>_<SUBJECT>.ipynb`
   * Cell đầu gọi `build_spark(...)`; thao tác **chỉ qua entity**.
3. **Cấu hình nguồn** (nếu cần) trong `config/env/*.yaml`.
4. **Chạy & kiểm thử**: thêm test vào `tests/`.

---

## 7) Ghi chú bảo mật & vận hành

- Mặc định Iceberg writer sử dụng partition theo `entity.partition_cols` (hoặc truyền vào `partition_by=[]`).

---

## 8) Sự cố thường gặp

* **Thiếu `ojdbc8.jar`**: không đọc được Oracle -> thêm jar vào environment.
* **Không tạo được bảng Iceberg**: kiểm tra quyền S3A bucket và cấu hình CAS signer trong `config/spark/common.yaml`.
* **Join sai/nhầm cột**: đảm bảo **dùng getter** của entity ở cả 2 phía join (tránh hard-code tên cột).

---