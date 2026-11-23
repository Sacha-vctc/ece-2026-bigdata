"""Lab 08 - Explore Iceberg tables with Spark.

Run from the project root, with the AWS_* variables exported from the `default` profile:
    spark-submit --packages "$ICEBERG_PACKAGE" iceberg_lab/lab08_iceberg.py           # lab + exercises
    spark-submit --packages "$ICEBERG_PACKAGE" iceberg_lab/lab08_iceberg.py --rebuild # after the cleanup
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def title(text):
    print(f"\n{'=' * 70}\n{text}\n{'=' * 70}", flush=True)


os.environ["LAB_BUCKET_NAME"] = os.environ["KUBERNETES_NAMESPACE"]
BUCKET = os.environ["LAB_BUCKET_NAME"]
ICEBERG_PACKAGE = os.environ.get(
    "ICEBERG_PACKAGE", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"
)

spark = (
    SparkSession.builder
    .appName("lab-iceberg")
    # 2 cores: the Onyxia service has 2 CPU, one Python worker per core
    .master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    # S3 access
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
    )
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    # Iceberg
    .config("spark.jars.packages", ICEBERG_PACKAGE)
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{BUCKET}/warehouse")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def list_objects(prefix):
    """List the objects under s3a://BUCKET/<prefix>, like `aws s3 ls --recursive`."""
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(f"s3a://{BUCKET}/{prefix}")
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(path):
        return []
    files, iterator = [], fs.listFiles(path, True)
    while iterator.hasNext():
        status = iterator.next()
        files.append((status.getPath().toString().split(f"{BUCKET}/", 1)[1], status.getLen()))
    return sorted(files)


def print_layout(prefix):
    files = list_objects(prefix)
    for name, size in files:
        print(f"{size:>10}  {name}")
    data = [f for f in files if "/data/" in f[0] or f[0].endswith(".parquet")]
    metadata = [f for f in files if "/metadata/" in f[0]]
    print(f"-> {len(data)} data file(s), {len(metadata)} metadata file(s)")
    return files


def show_snapshots(table):
    spark.sql(f"""
        SELECT snapshot_id, parent_id, operation, committed_at,
               summary['added-records'] AS added, summary['total-records'] AS total
        FROM {table}.snapshots
        ORDER BY committed_at
    """).show(truncate=False)


# ---------------------------------------------------------------------------
if "--rebuild" in sys.argv:
    # After the cleanup of the warehouse: recreate the silver Iceberg tables from the Parquet files of
    # the Spark DataFrame lab, so the Polaris lab starts from clean `v1` tables.
    title("Rebuild lab.silver.orders and lab.silver.users from silver/spark/*.parquet")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.silver")
    for table in ("orders", "users"):
        df = spark.read.parquet(f"s3a://{BUCKET}/silver/spark/{table}.parquet")
        df.writeTo(f"lab.silver.{table}").createOrReplace()
        print(f"lab.silver.{table}: {spark.table(f'lab.silver.{table}').count()} rows")
        print_layout(f"warehouse/silver/{table}/")
    spark.stop()
    sys.exit(0)

# ---------------------------------------------------------------------------
title("Catalog")
spark.sql("SHOW NAMESPACES IN lab").show()

title("Create an Iceberg table")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.silver")
if not spark.catalog.tableExists("lab.silver.orders"):
    print("lab.silver.orders is missing: created from silver/spark/orders.parquet")
    spark.read.parquet(f"s3a://{BUCKET}/silver/spark/orders.parquet").writeTo("lab.silver.orders").createOrReplace()
spark.sql("SELECT count(*) AS orders, sum(quantity) AS quantity FROM lab.silver.orders").show()

title("Inspect the files")
files_initial = print_layout("warehouse/silver/orders/")

title("Explore Iceberg metadata")
show_snapshots("lab.silver.orders")
spark.sql("""
    SELECT file_path, file_format, record_count, file_size_in_bytes
    FROM lab.silver.orders.files
""").show(truncate=False)
data_files_initial = {r.file_path for r in spark.sql("SELECT file_path FROM lab.silver.orders.files").collect()}
print("Snapshots:", spark.sql("SELECT * FROM lab.silver.orders.snapshots").count())
print("Data files of the current table:", len(data_files_initial))

title("Create a second snapshot")
stg_orders = spark.table("lab.silver.orders")
stg_orders.show(5)
count_before = stg_orders.count()
new_orders = stg_orders.limit(3).withColumn("order_id", F.expr("uuid()"))
new_orders.writeTo("lab.silver.orders").append()
show_snapshots("lab.silver.orders")
spark.sql("SELECT count(*) FROM lab.silver.orders").show()
data_files_after = {r.file_path for r in spark.sql("SELECT file_path FROM lab.silver.orders.files").collect()}
print("Original data files still referenced:", data_files_initial <= data_files_after)
print("Data files: before", len(data_files_initial), "-> after", len(data_files_after))
print_layout("warehouse/silver/orders/")

title("Time travel")
snapshots = spark.sql("SELECT snapshot_id FROM lab.silver.orders.snapshots ORDER BY committed_at").collect()
print(snapshots)
first_snapshot = snapshots[0]["snapshot_id"]
spark.sql(f"SELECT count(*) AS rows_first_snapshot FROM lab.silver.orders VERSION AS OF {first_snapshot}").show()
spark.sql("SELECT count(*) AS rows_current FROM lab.silver.orders").show()

title("Schema evolution")
spark.sql("ALTER TABLE lab.silver.orders ADD COLUMN source STRING")
spark.sql("DESCRIBE lab.silver.orders").show()
spark.sql("""
    INSERT INTO lab.silver.orders
    SELECT order_id, user_id, ordered_at, quantity, product, 'spark'
    FROM lab.silver.orders
    LIMIT 1
""")
spark.sql("SELECT source, count(*) AS rows FROM lab.silver.orders GROUP BY source").show()
data_files_schema = {r.file_path for r in spark.sql("SELECT file_path FROM lab.silver.orders.files").collect()}
print("Existing data files rewritten by ADD COLUMN:", not data_files_after <= data_files_schema)
spark.sql("""
    SELECT timestamp, file
    FROM lab.silver.orders.metadata_log_entries
    ORDER BY timestamp
""").show(truncate=False)
show_snapshots("lab.silver.orders")

title("Compare Iceberg with Parquet")
print("--- silver/spark/orders.parquet/ (plain Parquet directory)")
print_layout("silver/spark/orders.parquet/")
print("--- warehouse/silver/orders/ (Iceberg table)")
print_layout("warehouse/silver/orders/")

# ===========================================================================
title("Exercise 1 - lab.silver.users as an Iceberg table")
if not spark.catalog.tableExists("lab.silver.users"):
    spark.read.parquet(f"s3a://{BUCKET}/silver/spark/users.parquet").writeTo("lab.silver.users").createOrReplace()
users_count_before = spark.table("lab.silver.users").count()
print("lab.silver.users:", users_count_before, "rows")
show_snapshots("lab.silver.users")

title("Exercise 2 - append a new batch of users")
new_users = (
    spark.table("lab.silver.users")
    .limit(5)
    .withColumn("user_id", F.expr("uuid()"))
    .withColumn("username", F.concat(F.col("username"), F.lit("_new")))
    .withColumn("email", F.concat(F.lit("new_"), F.col("email")))
)
new_users.writeTo("lab.silver.users").append()
show_snapshots("lab.silver.users")

title("Exercise 3 - time travel before and after the append")
users_snapshots = spark.sql("SELECT snapshot_id FROM lab.silver.users.snapshots ORDER BY committed_at").collect()
before, after = users_snapshots[0]["snapshot_id"], users_snapshots[-1]["snapshot_id"]
spark.sql(f"SELECT count(*) AS users_before FROM lab.silver.users VERSION AS OF {before}").show()
spark.sql(f"SELECT count(*) AS users_after FROM lab.silver.users VERSION AS OF {after}").show()
spark.sql(f"""
    SELECT username FROM lab.silver.users VERSION AS OF {after}
    EXCEPT
    SELECT username FROM lab.silver.users VERSION AS OF {before}
""").show()

title("Exercise 4 - add a country column and write with the evolved schema")
spark.sql("ALTER TABLE lab.silver.users ADD COLUMN country STRING")
spark.sql("DESCRIBE lab.silver.users").show(20)
spark.sql("""
    INSERT INTO lab.silver.users
    SELECT uuid(), concat(username, '_fr'), name, sex, concat('fr_', email), birthdate,
           street, city, state, zip_code, 'FR'
    FROM lab.silver.users
    WHERE country IS NULL
    LIMIT 2
""")
spark.sql("SELECT coalesce(country, 'NULL (old rows)') AS country, count(*) AS users FROM lab.silver.users GROUP BY country").show()
show_snapshots("lab.silver.users")

title("Exercise 5 - S3 layout of the users and orders tables")
for table in ("orders", "users"):
    print(f"--- warehouse/silver/{table}/")
    print_layout(f"warehouse/silver/{table}/")
    print(spark.sql(f"SELECT count(*) AS snapshots FROM lab.silver.{table}.snapshots").first()["snapshots"], "snapshots,",
          spark.sql(f"SELECT count(*) AS files FROM lab.silver.{table}.files").first()["files"], "current data files")

spark.stop()
