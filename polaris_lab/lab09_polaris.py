"""Lab 09 - Govern Iceberg tables with Polaris.

Each step runs in its own Spark session, because the Polaris principal is fixed when the session starts:
    spark-submit $OPTS polaris_lab/lab09_polaris.py dev            # register, create, schema change
    spark-submit $OPTS polaris_lab/lab09_polaris.py analyst        # read OK, writes Forbidden
    spark-submit $OPTS polaris_lab/lab09_polaris.py dev-check      # snapshots, exercise 1, gold namespace
    spark-submit $OPTS polaris_lab/lab09_polaris.py silver-reader  # exercise 2, silver OK, gold denied
    spark-submit $OPTS polaris_lab/lab09_polaris.py cleanup        # drop the tables created in Polaris
with OPTS="--packages $ICEBERG_PACKAGE --conf spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem"
"""

import os
import sys

from pyspark.sql import SparkSession

STEP = sys.argv[1] if len(sys.argv) > 1 else "dev"
POLARIS_PRINCIPAL = {"analyst": "analyst", "silver-reader": "silver_reader"}.get(STEP, "dev")
POLARIS_CREDENTIAL = os.environ[f"POLARIS_{POLARIS_PRINCIPAL.upper()}_CREDENTIAL"]

BUCKET = os.environ["LAB_BUCKET_NAME"]
POLARIS_URI = os.environ["POLARIS_URI"]
POLARIS_CATALOG = os.environ["POLARIS_CATALOG"]
ICEBERG_PACKAGE = os.environ.get(
    "ICEBERG_PACKAGE", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"
)

spark = (
    SparkSession.builder
    .appName("lab-polaris")
    .master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    # S3 access, identical to the Spark lab
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config("spark.hadoop.fs.s3a.endpoint.region", os.environ.get("AWS_REGION", "us-east-1"))
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
    )
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.jars.packages", ICEBERG_PACKAGE)
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    # Hadoop catalog of the Spark lab
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{BUCKET}/warehouse")
    # Polaris catalog, REST API, principal chosen by the step
    .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.polaris.type", "rest")
    .config("spark.sql.catalog.polaris.uri", f"{POLARIS_URI}/api/catalog")
    .config("spark.sql.catalog.polaris.warehouse", POLARIS_CATALOG)
    .config("spark.sql.catalog.polaris.credential", POLARIS_CREDENTIAL)
    .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
    # No credential vending on this S3 storage: files are read with the S3A keys above
    .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def title(text):
    print(f"\n{'=' * 70}\n{text}\n{'=' * 70}", flush=True)


def attempt(label, statement):
    """Run a statement expected to be denied, and print the reason instead of crashing."""
    try:
        result = spark.sql(statement)
        result.collect()
        print(f"{label}: SUCCEEDED")
        return True
    except Exception as error:  # noqa: BLE001
        text = str(getattr(error, "java_exception", None) or error)
        lines = [l.strip() for l in text.splitlines() if l.strip()]
        message = next((l for l in lines if "Exception" in l), lines[0] if lines else "")[:300]
        print(f"{label}: FAILED -> {message}")
        return False


def read_text(path):
    jvm = spark._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
    stream = fs.open(hpath)
    content = jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
    stream.close()
    return content.strip()


def count_objects(prefix):
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(f"s3a://{BUCKET}/{prefix}")
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    names, iterator = [], fs.listFiles(path, True)
    while iterator.hasNext():
        names.append(iterator.next().getPath().toString().split(f"{BUCKET}/", 1)[1])
    return sorted(names)


def show_snapshots(table):
    spark.sql(f"SELECT snapshot_id, operation, committed_at FROM {table}.snapshots ORDER BY committed_at").show(truncate=False)


print("Polaris principal:", POLARIS_PRINCIPAL, "| step:", STEP)
print("fs.s3.impl:", spark.sparkContext.getConf().get("spark.hadoop.fs.s3.impl", None))

# ---------------------------------------------------------------------------
if STEP == "dev":
    title("Two catalogs: lab (Hadoop, files in the bucket) and polaris (REST)")
    spark.sql("SHOW NAMESPACES IN lab").show()
    spark.sql("SHOW NAMESPACES IN polaris").show()

    title("Register the Silver table in Polaris")
    version = read_text(f"s3a://{BUCKET}/warehouse/silver/orders/metadata/version-hint.text")
    metadata_file = f"s3a://{BUCKET}/warehouse/silver/orders/metadata/v{version}.metadata.json"
    print("version-hint.text:", version, "->", metadata_file)
    objects_before = count_objects("warehouse/silver/orders/")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.silver")
    if spark.catalog.tableExists("polaris.silver.orders"):
        print("polaris.silver.orders is already registered")
    else:
        try:
            spark.sql(f"CALL polaris.system.register_table(table => 'silver.orders', metadata_file => '{metadata_file}')").show(truncate=False)
        except Exception as error:  # noqa: BLE001
            # The allowed location of the catalog is declared with the s3:// scheme
            print("s3a:// refused, retrying with s3:// ->", str(error).splitlines()[0][:200])
            spark.sql(f"CALL polaris.system.register_table(table => 'silver.orders', metadata_file => '{metadata_file.replace('s3a://', 's3://')}')").show(truncate=False)
    spark.sql("SELECT count(*) AS orders FROM polaris.silver.orders").show()
    spark.sql("SELECT count(*) AS orders FROM lab.silver.orders").show()
    objects_after = count_objects("warehouse/silver/orders/")
    print(f"Objects under warehouse/silver/orders/: before {len(objects_before)}, after {len(objects_after)}")
    print("New objects:", sorted(set(objects_after) - set(objects_before)))

    title("Create tables as dev")
    spark.sql("SHOW TABLES IN polaris.silver").show()
    show_snapshots("polaris.silver.orders")
    stg_users = spark.table("lab.silver.users").drop("country")  # country was added in the Iceberg lab
    stg_users.writeTo("polaris.silver.users").createOrReplace()
    spark.sql("SELECT count(*) AS users FROM polaris.silver.users").show()
    for name in count_objects("warehouse/silver/"):
        print(name)

    title("Schema change as dev")
    spark.sql("ALTER TABLE polaris.silver.users ADD COLUMN country STRING")
    spark.sql("DESCRIBE polaris.silver.users").show()
    spark.sql("SELECT timestamp, file FROM polaris.silver.users.metadata_log_entries ORDER BY timestamp").show(truncate=False)

# ---------------------------------------------------------------------------
elif STEP == "analyst":
    title("Read as the analyst")
    spark.sql("SHOW TABLES IN polaris.silver").show()
    spark.sql("SELECT product, count(*) AS orders FROM polaris.silver.orders GROUP BY product ORDER BY product").show()

    title("Write as the analyst (expected: Forbidden)")
    attempt("INSERT INTO polaris.silver.orders", "INSERT INTO polaris.silver.orders SELECT * FROM polaris.silver.orders LIMIT 1")
    attempt("ALTER TABLE polaris.silver.users ADD COLUMN phone", "ALTER TABLE polaris.silver.users ADD COLUMN phone STRING")

# ---------------------------------------------------------------------------
elif STEP == "dev-check":
    title("Snapshots of silver.orders as dev, after the analyst's failed INSERT")
    show_snapshots("polaris.silver.orders")

    title("Exercise 1 - drop the country column")
    show_snapshots("polaris.silver.users")
    if "country" in spark.table("polaris.silver.users").columns:
        spark.sql("ALTER TABLE polaris.silver.users DROP COLUMN country")
    else:
        print("country was already dropped by a previous run")
    spark.sql("DESCRIBE polaris.silver.users").show()
    show_snapshots("polaris.silver.users")
    spark.sql("SELECT timestamp, file, latest_snapshot_id, latest_schema_id FROM polaris.silver.users.metadata_log_entries ORDER BY timestamp").show(truncate=False)

    title("Exercise 2 - gold namespace and table, created as dev")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.gold")
    spark.sql("""
        SELECT product, count(*) AS orders, sum(quantity) AS quantity
        FROM polaris.silver.orders GROUP BY product
    """).writeTo("polaris.gold.orders_by_product").createOrReplace()
    spark.sql("SELECT * FROM polaris.gold.orders_by_product ORDER BY product").show()

# ---------------------------------------------------------------------------
elif STEP == "silver-reader":
    title("Exercise 2 - principal with the silver_reader catalog role")
    attempt("SHOW TABLES IN polaris.silver", "SHOW TABLES IN polaris.silver")
    attempt("SELECT FROM polaris.silver.orders", "SELECT count(*) FROM polaris.silver.orders")
    spark.sql("SELECT count(*) AS orders FROM polaris.silver.orders").show()
    attempt("SHOW TABLES IN polaris.gold (expected: Forbidden)", "SHOW TABLES IN polaris.gold")
    attempt("SELECT FROM polaris.gold.orders_by_product (expected: Forbidden)", "SELECT * FROM polaris.gold.orders_by_product")
    attempt("INSERT INTO polaris.silver.orders (expected: Forbidden)", "INSERT INTO polaris.silver.orders SELECT * FROM polaris.silver.orders LIMIT 1")

# ---------------------------------------------------------------------------
elif STEP == "cleanup":
    title("Cleanup as dev (silver.orders is kept for the Trino lab)")
    spark.sql("DROP TABLE IF EXISTS polaris.silver.users")
    spark.sql("DROP TABLE IF EXISTS polaris.gold.orders_by_product")
    spark.sql("DROP NAMESPACE IF EXISTS polaris.gold")
    spark.sql("SHOW NAMESPACES IN polaris").show()
    spark.sql("SHOW TABLES IN polaris.silver").show()

spark.stop()
