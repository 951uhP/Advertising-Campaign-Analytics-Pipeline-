import argparse
import hashlib
import logging
import sys
import time
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, TimestampType

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────
CASSANDRA_HOST     = "cassandra"
CASSANDRA_PORT     = "9042"
CASSANDRA_USER     = "cassandra"
CASSANDRA_PASS     = "cassandra"
CASSANDRA_DC       = "datacenter1"
CASSANDRA_KEYSPACE = "de_pipeline"
CASSANDRA_TABLE    = "tracking"

MYSQL_HOST         = "mysql"
MYSQL_PORT         = "3306"
MYSQL_DB           = "etl_db"
MYSQL_USER         = "root"
MYSQL_PASS         = "123"
MYSQL_URL          = (
    f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}"
    "?useSSL=false&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true"
)
MYSQL_DRIVER       = "com.mysql.cj.jdbc.Driver"

POLL_INTERVAL_SEC  = 300
WATERMARK_JOB      = "cassandra_tracking_etl"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)


def get_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("ETL_Cassandra_MySQL")
        .config("spark.cassandra.connection.host",        CASSANDRA_HOST)
        .config("spark.cassandra.connection.port",        CASSANDRA_PORT)
        .config("spark.cassandra.auth.username",          CASSANDRA_USER)
        .config("spark.cassandra.auth.password",          CASSANDRA_PASS)
        .config("spark.cassandra.connection.localDC",     CASSANDRA_DC)
        .config("spark.cassandra.input.split.size_in_mb", "64")
        .config("spark.cassandra.read.timeout_ms",        "60000")
        .config("spark.sql.shuffle.partitions",           "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    logger.info(f"✅ Spark ready — UI: {spark.sparkContext.uiWebUrl}")
    return spark


def mysql_read(spark: SparkSession, query: str) -> DataFrame:
    return (
        spark.read.format("jdbc")
        .option("url",      MYSQL_URL)
        .option("driver",   MYSQL_DRIVER)
        .option("dbtable",  f"({query}) AS tmp")
        .option("user",     MYSQL_USER)
        .option("password", MYSQL_PASS)
        .option("fetchsize", "10000")
        .load()
    )


def mysql_write(df: DataFrame, table: str, mode: str = "append") -> None:
    (
        df.write.format("jdbc")
        .option("url",      MYSQL_URL)
        .option("driver",   MYSQL_DRIVER)
        .option("dbtable",  table)
        .option("user",     MYSQL_USER)
        .option("password", MYSQL_PASS)
        .option("batchsize", "10000")
        .mode(mode)
        .save()
    )
    logger.info(f"    → [{table}] written")


def get_watermark(spark: SparkSession) -> str:
    try:
        row = mysql_read(
            spark,
            f"SELECT MAX(last_processed_value) FROM etl_watermarks "
            f"WHERE job_name = '{WATERMARK_JOB}'"
        ).collect()
        if row and row[0][0]:
            val = str(row[0][0])
            logger.info(f"  Watermark: {val}")
            return val
    except Exception as e:
        logger.warning(f"  No watermark found: {e}")
    return "1970-01-01 00:00:00"


def save_watermark(spark: SparkSession, max_ts: str) -> None:
    try:
        # Dùng trực tiếp JDBC driver qua Py4J để thực hiện UPSERT (ON DUPLICATE KEY UPDATE)
        # Cách này giúp tránh lỗi Duplicate Entry khi job_name là khóa chính (Primary Key)
        driver_manager = spark._sc._gateway.jvm.java.sql.DriverManager
        conn = driver_manager.getConnection(MYSQL_URL, MYSQL_USER, MYSQL_PASS)
        stmt = conn.createStatement()
        
        upsert_query = f"""
            INSERT INTO etl_watermarks (job_name, last_processed_value, updated_at) 
            VALUES ('{WATERMARK_JOB}', '{max_ts}', CONVERT_TZ(CURRENT_TIMESTAMP, '+00:00', '+07:00')) 
            ON DUPLICATE KEY UPDATE 
                last_processed_value = '{max_ts}',
                updated_at =   CONVERT_TZ(CURRENT_TIMESTAMP, '+00:00', '+07:00')
        """
        stmt.executeUpdate(upsert_query)
        conn.close()
        logger.info(f"  Watermark saved → {max_ts} (UPSERT successful)")
    except Exception as e:
        logger.error(f"  Failed to save watermark: {e}")


# ─────────────────────────────────────────────
# EXTRACT
# ─────────────────────────────────────────────
def extract(spark: SparkSession, since: str = None) -> DataFrame:
    raw = (
        spark.read
        .format("org.apache.spark.sql.cassandra")
        .options(table=CASSANDRA_TABLE, keyspace=CASSANDRA_KEYSPACE)
        .load()
    )

    if since:
        # Lọc trực tiếp trên cột 'ts' dạng chuỗi để cho phép Cassandra pushdown
        df = raw.filter(F.col("ts") > F.lit(str(since)))
        logger.info(f"  Incremental filter: ts > {since}")
    else:
        df = raw
        logger.info("  Full load — no filter applied")

    # Cast sang timestamp sau khi filter
    df = df.withColumn("event_ts", F.to_timestamp(F.col("ts")))
    
    # Loại bỏ các event rác không có thời gian
    df = df.filter(F.col("event_ts").isNotNull() & F.col("create_time").isNotNull())

    return df


# ─────────────────────────────────────────────
# TRANSFORM
# ─────────────────────────────────────────────

@F.udf(returnType=StringType())
def make_device_hash(ua: str) -> str:
    if not ua:
        return None
    return hashlib.md5(ua.encode()).hexdigest()


def transform(df: DataFrame) -> dict:
    # ── dim_date ──────────────────────────────
    dim_date = (
        df.select(
            F.to_date("event_ts").alias("full_date"),
            F.hour("event_ts").alias("hour"),
            F.dayofweek("event_ts").alias("day_of_week"),
            F.weekofyear("event_ts").alias("week_of_year"),
            F.month("event_ts").alias("month"),
            F.quarter("event_ts").alias("quarter"),
            F.year("event_ts").alias("year"),
        )
        .filter(F.col("full_date").isNotNull())
        .dropDuplicates(["full_date", "hour"])
    )

    # ── dim_user ──────────────────────────────
    dim_user = (
        df.select(
            F.col("uid").substr(1, 255).alias("uid"),
            F.col("tz").substr(1, 100).alias("timezone"),
        )
        .filter(F.col("uid").isNotNull())
        .dropDuplicates(["uid"])
    )

    # ── dim_device ────────────────────────────
    dim_device = (
        df.select(
            F.col("bn").substr(1, 100).alias("browser_name"),
            F.col("ua").alias("user_agent"),
            F.col("sr").substr(1, 50).alias("screen_res"),
            F.col("vp").substr(1, 50).alias("viewport"),
            make_device_hash(F.col("ua")).alias("device_hash"),
        )
        .filter(F.col("device_hash").isNotNull())
        .dropDuplicates(["device_hash"])
    )

    # ── dim_campaign ──────────────────────────
    dim_campaign = (
        df.select(
            F.col("campaign_id").substr(1, 255).alias("campaign_source_id"),
            F.col("utm_source").substr(1, 255).alias("utm_source"),
            F.col("utm_medium").substr(1, 255).alias("utm_medium"),
            F.col("utm_campaign").substr(1, 255).alias("utm_campaign"),
            F.col("utm_content").substr(1, 255).alias("utm_content"),
            F.col("utm_term").substr(1, 255).alias("utm_term"),
        )
        .filter(F.col("campaign_source_id").isNotNull())
        .dropDuplicates(["campaign_source_id"])
    )

    # ── dim_publisher ─────────────────────────
    dim_publisher = (
        df.select(
            F.col("publisher_id").substr(1, 255).alias("publisher_source_id"),
        )
        .filter(F.col("publisher_source_id").isNotNull())
        .dropDuplicates(["publisher_source_id"])
    )

    # ── dim_job ───────────────────────────────
    dim_job = (
        df.select(
            F.col("job_id").substr(1, 255).alias("job_source_id"),
            F.col("group_id").substr(1, 255).alias("group_id"),
        )
        .filter(F.col("job_source_id").isNotNull())
        .dropDuplicates(["job_source_id"])
    )

    # ── fact (chưa join surrogate key — join ở bước load) ──
    fact_raw = (
        df.select(
            F.to_date("event_ts").alias("full_date"),
            F.hour("event_ts").alias("hour"),
            F.col("uid").substr(1, 255).alias("uid"),
            F.col("job_id").substr(1, 255).alias("job_source_id"),
            F.col("publisher_id").substr(1, 255).alias("publisher_source_id"),
            F.col("campaign_id").substr(1, 255).alias("campaign_source_id"),
            make_device_hash(F.col("ua")).alias("device_hash"),
            F.col("create_time").cast(StringType()).substr(1, 64).alias("source_create_time"),
            F.col("event_ts"),
            F.col("custom_track").substr(1, 100).alias("custom_track"),
            F.col("bid").cast("double"),
            F.col("ev").substr(1, 255).alias("event_value"),
            F.col("ed").alias("extra_data"),
            F.col("dl").alias("page_url"),
            F.col("dt").substr(1, 500).alias("page_title"),
            F.col("rl").alias("referrer_url"),
            F.col("de").substr(1, 50).alias("document_encoding"),
            F.col("v").substr(1, 50).alias("sdk_version"),
        )
    )

    return {
        "dim_date":      dim_date,
        "dim_user":      dim_user,
        "dim_device":    dim_device,
        "dim_campaign":  dim_campaign,
        "dim_publisher": dim_publisher,
        "dim_job":       dim_job,
        "fact_raw":      fact_raw,
    }


# ─────────────────────────────────────────────
# LOAD
# ─────────────────────────────────────────────
def load_dims(spark: SparkSession, tables: dict, incremental: bool = False) -> None:
    dim_configs = {
        "dim_date":      ("full_date",           ["full_date", "hour"]),
        "dim_user":      ("uid",                  ["uid"]),
        "dim_device":    ("device_hash",          ["device_hash"]),
        "dim_campaign":  ("campaign_source_id",   ["campaign_source_id"]),
        "dim_publisher": ("publisher_source_id",  ["publisher_source_id"]),
        "dim_job":       ("job_source_id",        ["job_source_id"]),
    }

    for table_name, (_, join_cols) in dim_configs.items():
        new_df = tables[table_name]

        if incremental:
            # Chỉ insert rows chưa có trong MySQL
            existing = mysql_read(
                spark,
                f"SELECT {', '.join(join_cols)} FROM {table_name}"
            )
            new_df = new_df.join(existing, on=join_cols, how="left_anti")

        count = new_df.count()
        if count > 0:
            mysql_write(new_df, table_name, mode="append")
            logger.info(f"    [{table_name}] {count} rows inserted")
        else:
            logger.info(f"    [{table_name}] no new rows")


def load_fact(spark: SparkSession, fact_raw: DataFrame) -> None:
    """
    Join fact_raw với surrogate keys từ MySQL rồi insert vào fact_tracking_events.
    Nếu không tìm thấy dim key → NULL (left join).
    """
    logger.info("  Loading fact table...")

    # Load surrogate keys từ MySQL
    dim_date_keys      = mysql_read(spark, "SELECT date_id, full_date, hour FROM dim_date")
    dim_user_keys      = mysql_read(spark, "SELECT user_id, uid FROM dim_user")
    dim_device_keys    = mysql_read(spark, "SELECT device_id, device_hash FROM dim_device")
    dim_campaign_keys  = mysql_read(spark, "SELECT campaign_id, campaign_source_id FROM dim_campaign")
    dim_publisher_keys = mysql_read(spark, "SELECT publisher_id, publisher_source_id FROM dim_publisher")
    dim_job_keys       = mysql_read(spark, "SELECT job_id, job_source_id FROM dim_job")

    # Sử dụng F.broadcast cho các bảng dim nhỏ để giảm chi phí shuffle
    fact = (
        fact_raw
        .join(F.broadcast(dim_date_keys),      on=["full_date", "hour"],      how="left")
        .join(dim_user_keys,                   on="uid",                       how="left")
        .join(dim_device_keys,                 on="device_hash",               how="left")
        .join(F.broadcast(dim_campaign_keys),  on="campaign_source_id",        how="left")
        .join(F.broadcast(dim_publisher_keys), on="publisher_source_id",       how="left")
        .join(F.broadcast(dim_job_keys),       on="job_source_id",             how="left")
        .select(
            F.coalesce(F.col("date_id"), F.lit(-1)).alias("date_id"),
            F.coalesce(F.col("user_id"), F.lit(-1)).alias("user_id"),
            F.coalesce(F.col("job_id"), F.lit(-1)).alias("job_id"),
            F.coalesce(F.col("publisher_id"), F.lit(-1)).alias("publisher_id"),
            F.coalesce(F.col("campaign_id"), F.lit(-1)).alias("campaign_id"),
            F.coalesce(F.col("device_id"), F.lit(-1)).alias("device_id"),
            F.col("source_create_time"),
            F.col("event_ts"),
            F.col("custom_track"),
            F.col("bid"),
            F.col("event_value"),
            F.col("extra_data"),
            F.col("page_url"),
            F.col("page_title"),
            F.col("referrer_url"),
            F.col("document_encoding"),
            F.col("sdk_version"),
            F.current_timestamp().alias("loaded_at"),
        )
    )

    # Giảm số lượng partition trước khi ghi xuống DB để kiểm soát pool kết nối
    fact = fact.coalesce(4)

    count = fact.count()
    mysql_write(fact, "fact_tracking_events", mode="append")
    logger.info(f"    [fact_tracking_events] {count} rows inserted")


# ─────────────────────────────────────────────
# PIPELINE MODES
# ─────────────────────────────────────────────
def run_full_load(spark: SparkSession) -> None:
    logger.info("=" * 50)
    logger.info("MODE: FULL LOAD")
    logger.info("=" * 50)

    # 1. Extract — toàn bộ Cassandra
    raw = extract(spark, since=None)
    raw.cache()
    total = raw.count()
    logger.info(f"  Total records in Cassandra: {total}")

    # 2. Transform
    tables = transform(raw)

    # 3. Load dims (full load — không cần check existing)
    logger.info("  Loading dimension tables...")
    load_dims(spark, tables, incremental=True)

    # 4. Load fact
    load_fact(spark, tables["fact_raw"])

    # 5. Lưu watermark = max event_ts của batch này
    max_ts = raw.agg(F.max("event_ts")).collect()[0][0]
    if max_ts:
        save_watermark(spark, str(max_ts))

    raw.unpersist()
    logger.info("✅ Full load complete")


def run_incremental(spark: SparkSession) -> None:
    logger.info("=" * 50)
    logger.info("MODE: INCREMENTAL — polling every %ds", POLL_INTERVAL_SEC)
    logger.info("=" * 50)

    while True:
        try:
            start = datetime.now()
            since = get_watermark(spark)

            # 1. Extract — chỉ data mới hơn watermark
            raw = extract(spark, since=since)
            raw.cache()
            total = raw.count()
            logger.info(f"  New records: {total}")

            if total == 0:
                logger.info("  No new data — sleeping...")
            else:
                # 2. Transform
                tables = transform(raw)

                # 3. Load dims (incremental — skip existing)
                logger.info("  Loading dimension tables...")
                load_dims(spark, tables, incremental=True)

                # 4. Load fact
                load_fact(spark, tables["fact_raw"])

                # 5. Update watermark
                max_ts = raw.agg(F.max("event_ts")).collect()[0][0]
                if max_ts:
                    save_watermark(spark, str(max_ts))

            raw.unpersist()
            elapsed = (datetime.now() - start).total_seconds()
            logger.info(f"  Run took {elapsed:.1f}s — next in {POLL_INTERVAL_SEC}s")
            for i in range(POLL_INTERVAL_SEC, 0, -1):
                print(f"Đợi... {i}s", end='\r')
                time.sleep(1)

        except Exception as e:
            logger.error(f"  Run failed: {e}", exc_info=True)

# ─────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--mode",
        choices=["full", "incremental"],
        default="full",
        help="full = load toàn bộ 1 lần | incremental = polling liên tục",
    )
    args = parser.parse_args()

    spark = get_spark()

    if args.mode == "full":
        run_full_load(spark)
        spark.stop()
    else:
        run_incremental(spark)
