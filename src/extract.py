from pyspark.sql import SparkSession
import logging
import os

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

RAW_PATH = "data/raw"

# -----------------------------------------------------------------------------
# SPARKSESSION — el punto de entrada a PySpark
# En un cluster real esto conectaría con los nodos del cluster.
# En local, "local[*]" usa todos los cores de tu máquina.
# El appName aparece en la interfaz web de Spark (localhost:4040 mientras corre)
# -----------------------------------------------------------------------------
def create_spark_session():
    spark = SparkSession.builder \
        .appName("EcommerceAnalytics") \
        .master("local[*]") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()

    # Reducimos el nivel de logs de Spark — por defecto es muy verboso
    spark.sparkContext.setLogLevel("WARN")
    logging.info("SparkSession creada correctamente.")
    return spark


# -----------------------------------------------------------------------------
# CARGA DE TABLAS
# spark.read.csv() es el equivalente de pd.read_csv() en pandas.
# header=True usa la primera fila como nombres de columna.
# inferSchema=True detecta automáticamente los tipos de cada columna.
# -----------------------------------------------------------------------------
def load_tables(spark):
    logging.info("Cargando tablas desde data/raw/...")

    tables = {
        "orders":       "olist_orders_dataset.csv",
        "customers":    "olist_customers_dataset.csv",
        "order_items":  "olist_order_items_dataset.csv",
        "payments":     "olist_order_payments_dataset.csv",
        "reviews":      "olist_order_reviews_dataset.csv",
        "products":     "olist_products_dataset.csv",
        "sellers":      "olist_sellers_dataset.csv",
        "categories":   "product_category_name_translation.csv",
    }

    dfs = {}
    for name, filename in tables.items():
        path = os.path.join(RAW_PATH, filename)
        df = spark.read.csv(path, header=True, inferSchema=True)
        dfs[name] = df
        logging.info(f"  {name}: {df.count()} filas, {len(df.columns)} columnas")

    return dfs


# -----------------------------------------------------------------------------
# VALIDACIÓN BÁSICA
# Comprobamos que las tablas clave tienen datos y mostramos
# cuántos nulos hay en las columnas más importantes.
# En un pipeline real esto generaría alertas si algo falla.
# -----------------------------------------------------------------------------
def validate(dfs):
    logging.info("Validando tablas clave...")

    checks = {
        "orders":      "order_id",
        "order_items": "order_id",
        "customers":   "customer_id",
        "payments":    "order_id",
    }

    for table, col in checks.items():
        nulls = dfs[table].filter(dfs[table][col].isNull()).count()
        if nulls > 0:
            logging.warning(f"  {table}.{col}: {nulls} nulos detectados")
        else:
            logging.info(f"  {table}.{col}: OK — sin nulos")


if __name__ == "__main__":
    spark = create_spark_session()
    dfs = load_tables(spark)
    validate(dfs)

    print("\n=== MUESTRA: ORDERS ===")
    dfs["orders"].show(5)

    print("\n=== SCHEMA: ORDERS ===")
    dfs["orders"].printSchema()

    spark.stop()