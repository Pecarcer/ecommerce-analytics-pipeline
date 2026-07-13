from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
import logging
import os

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

PROCESSED_PATH = "data/processed"


# -----------------------------------------------------------------------------
# IMPORTAMOS create_spark_session y load_tables del módulo extract
# Reutilizamos lo que ya tenemos en lugar de duplicar código
# -----------------------------------------------------------------------------
import sys
sys.path.insert(0, "src")
from extract import create_spark_session, load_tables


# -----------------------------------------------------------------------------
# PASO 1: LIMPIEZA
# Filtramos pedidos cancelados o inválidos para los KPIs de negocio.
# Solo nos interesan pedidos entregados para calcular métricas reales.
# -----------------------------------------------------------------------------
def clean(dfs):
    logging.info("Limpiando datos...")

    orders_clean = dfs["orders"].filter(
        F.col("order_status") == "delivered"
    )

    # try_cast: si el valor no se puede convertir a Double, devuelve NULL
    # en lugar de lanzar excepción — equivale a TRY_CAST en SQL
    payments_clean = dfs["payments"].withColumn(
        "payment_value",
        F.expr("try_cast(payment_value as double)")
    ).filter(F.col("payment_value").isNotNull())

    items_clean = dfs["order_items"] \
        .withColumn("price", F.expr("try_cast(price as double)")) \
        .withColumn("freight_value", F.expr("try_cast(freight_value as double)")) \
        .filter(F.col("price").isNotNull())

    reviews_clean = dfs["reviews"].withColumn(
        "review_score",
        F.expr("try_cast(review_score as double)")
    ).filter(F.col("review_score").isNotNull())

    logging.info(f"Pedidos entregados: {orders_clean.count()} de {dfs['orders'].count()} totales")

    return {
        **dfs,
        "orders": orders_clean,
        "payments": payments_clean,
        "order_items": items_clean,
        "reviews": reviews_clean
    }


# -----------------------------------------------------------------------------
# PASO 2: JOINS
# Construimos una tabla maestra uniendo todas las tablas relevantes.
# En PySpark los joins son exactamente como en SQL:
# df1.join(df2, on="columna", how="left/inner/outer")
# -----------------------------------------------------------------------------
def build_master_table(dfs):
    logging.info("Construyendo tabla maestra con joins...")

    # orders + customers
    master = dfs["orders"].join(
        dfs["customers"].select("customer_id", "customer_city", "customer_state"),
        on="customer_id",
        how="left"
    )

    # + payments (agregados por order_id para evitar duplicados)
    payments_agg = dfs["payments"].groupBy("order_id").agg(
        F.sum("payment_value").alias("total_payment"),
        F.count("payment_sequential").alias("num_payments"),
        F.first("payment_type").alias("payment_type")
    )
    master = master.join(payments_agg, on="order_id", how="left")

    # + order_items con productos y categorías
    items_with_category = dfs["order_items"].join(
        dfs["products"].select("product_id", "product_category_name"),
        on="product_id",
        how="left"
    ).join(
        dfs["categories"],
        on="product_category_name",
        how="left"
    ).join(
        dfs["sellers"].select("seller_id", "seller_city", "seller_state"),
        on="seller_id",
        how="left"
    )

    # Agregamos items por order_id
    items_agg = items_with_category.groupBy("order_id").agg(
        F.sum("price").alias("items_total"),
        F.sum("freight_value").alias("freight_total"),
        F.count("order_item_id").alias("num_items"),
        F.first("product_category_name_english").alias("main_category"),
        F.first("seller_state").alias("seller_state")
    )
    master = master.join(items_agg, on="order_id", how="left")

    # + reviews
    reviews_agg = dfs["reviews"].groupBy("order_id").agg(
        F.avg("review_score").alias("review_score")
    )
    master = master.join(reviews_agg, on="order_id", how="left")

    # Columnas de tiempo derivadas
    master = master.withColumn("year", F.year("order_purchase_timestamp")) \
                   .withColumn("month", F.month("order_purchase_timestamp")) \
                   .withColumn("day_of_week", F.dayofweek("order_purchase_timestamp")) \
                   .withColumn(
                       "delivery_days",
                       F.datediff(
                           F.col("order_delivered_customer_date"),
                           F.col("order_purchase_timestamp")
                       )
                   )

    logging.info(f"Tabla maestra construida: {master.count()} filas, {len(master.columns)} columnas")
    return master, items_with_category


# -----------------------------------------------------------------------------
# PASO 3: KPIs
# Calculamos las métricas de negocio clave.
# Cada función devuelve un DataFrame con un resumen específico.
# Esto es lo que en un entorno real alimentaría un dashboard de BI.
# -----------------------------------------------------------------------------
def calculate_kpis(master, items_with_category):
    logging.info("Calculando KPIs...")

    # -- KPI 1: Revenue total y métricas globales --
    global_kpis = master.agg(
        F.count("order_id").alias("total_orders"),
        F.round(F.sum("total_payment"), 2).alias("total_revenue"),
        F.round(F.avg("total_payment"), 2).alias("avg_order_value"),
        F.round(F.avg("num_items"), 2).alias("avg_items_per_order"),
        F.round(F.avg("review_score"), 2).alias("avg_review_score"),
        F.round(F.avg("delivery_days"), 1).alias("avg_delivery_days")
    )

    # -- KPI 2: Revenue por categoría de producto --
    revenue_by_category = items_with_category \
        .filter(F.col("product_category_name_english").isNotNull()) \
        .groupBy("product_category_name_english") \
        .agg(
            F.round(F.sum("price"), 2).alias("total_revenue"),
            F.count("order_item_id").alias("units_sold"),
            F.round(F.avg("price"), 2).alias("avg_price")
        ) \
        .orderBy(F.desc("total_revenue")) \
        .limit(10)

    # -- KPI 3: Revenue mensual (tendencia) --
    monthly_revenue = master \
        .groupBy("year", "month") \
        .agg(
            F.count("order_id").alias("orders"),
            F.round(F.sum("total_payment"), 2).alias("revenue")
        ) \
        .orderBy("year", "month")

    # -- KPI 4: Puntuación media por categoría --
    reviews_by_category = master \
        .filter(F.col("main_category").isNotNull()) \
        .groupBy("main_category") \
        .agg(
            F.round(F.avg("review_score"), 2).alias("avg_score"),
            F.count("order_id").alias("num_reviews")
        ) \
        .filter(F.col("num_reviews") >= 100) \
        .orderBy(F.desc("avg_score")) \
        .limit(10)

    # -- KPI 5: Top estados por revenue --
    revenue_by_state = master \
        .groupBy("customer_state") \
        .agg(
            F.round(F.sum("total_payment"), 2).alias("revenue"),
            F.count("order_id").alias("orders")
        ) \
        .orderBy(F.desc("revenue"))

    # -- KPI 6: Métodos de pago --
    payment_methods = master \
        .groupBy("payment_type") \
        .agg(
            F.count("order_id").alias("num_orders"),
            F.round(F.sum("total_payment"), 2).alias("total_revenue")
        ) \
        .orderBy(F.desc("num_orders"))

    logging.info("KPIs calculados correctamente.")

    return {
        "global_kpis": global_kpis,
        "revenue_by_category": revenue_by_category,
        "monthly_revenue": monthly_revenue,
        "reviews_by_category": reviews_by_category,
        "revenue_by_state": revenue_by_state,
        "payment_methods": payment_methods
    }


# -----------------------------------------------------------------------------
# PASO 4: GUARDADO
# Guardamos cada KPI como CSV en data/processed/
# Usamos coalesce(1) para que genere un solo fichero en lugar de
# múltiples particiones — en producción no harías esto pero para
# portfolio y análisis local es más manejable
# -----------------------------------------------------------------------------
def save_kpis(kpis):
    logging.info("Guardando KPIs en data/processed/...")
    os.makedirs(PROCESSED_PATH, exist_ok=True)

    for name, df in kpis.items():
        path = f"{PROCESSED_PATH}/{name}.csv"
        # Convertimos a pandas para guardar — evita la dependencia de winutils
        # en Windows. En producción (Linux/cluster) usaríamos el writer de Spark.
        df.toPandas().to_csv(path, index=False)
        logging.info(f"  {name} guardado en {path}")


if __name__ == "__main__":
    spark = create_spark_session()
    dfs = load_tables(spark)
    dfs = clean(dfs)
    master, items_with_category = build_master_table(dfs)
    kpis = calculate_kpis(master, items_with_category)

    print("\n=== KPIs GLOBALES ===")
    kpis["global_kpis"].show()

    print("\n=== TOP 10 CATEGORÍAS POR REVENUE ===")
    kpis["revenue_by_category"].show(truncate=False)

    print("\n=== REVENUE MENSUAL ===")
    kpis["monthly_revenue"].show(30)

    save_kpis(kpis)
    spark.stop()