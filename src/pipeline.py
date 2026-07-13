import logging
import sys
import time

sys.path.insert(0, "src")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


def run_pipeline():
    inicio = time.time()
    logging.info("=" * 60)
    logging.info("INICIO DEL PIPELINE — ECOMMERCE ANALYTICS")
    logging.info("=" * 60)

    # --- FASE 1: EXTRACT ---
    try:
        logging.info("[1/3] Validando datos raw...")
        from extract import create_spark_session, load_tables, validate
        spark = create_spark_session()
        dfs = load_tables(spark)
        validate(dfs)
        logging.info("[1/3] Validación completada.")
    except Exception as e:
        logging.error(f"Pipeline ABORTADO en extracción: {e}")
        sys.exit(1)

    # --- FASE 2: TRANSFORM ---
    try:
        logging.info("[2/3] Transformando datos y calculando KPIs...")
        from transform import clean, build_master_table, calculate_kpis, save_kpis
        dfs = clean(dfs)
        master, items_with_category = build_master_table(dfs)
        kpis = calculate_kpis(master, items_with_category)
        save_kpis(kpis)
        logging.info("[2/3] Transformación completada.")
    except Exception as e:
        logging.error(f"Pipeline ABORTADO en transformación: {e}")
        sys.exit(1)
    finally:
        spark.stop()

    # --- FASE 3: AI REPORT ---
    try:
        logging.info("[3/3] Generando informe ejecutivo con IA...")
        from ai_report import load_kpis, build_context, generate_report, save_report
        kpis_df = load_kpis()
        context = build_context(kpis_df)
        report = generate_report(context)
        save_report(report, context)
        logging.info("[3/3] Informe generado.")
    except Exception as e:
        logging.error(f"Pipeline ABORTADO en generación de informe: {e}")
        sys.exit(1)

    duracion = round(time.time() - inicio, 2)
    logging.info("=" * 60)
    logging.info(f"PIPELINE COMPLETADO EN {duracion}s")
    logging.info("=" * 60)


if __name__ == "__main__":
    run_pipeline()