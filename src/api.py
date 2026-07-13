from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
import pandas as pd
import json
import os
import logging
import sys

sys.path.insert(0, "src")
from ai_report import load_kpis, build_context, generate_report, save_report

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

app = FastAPI(
    title="Ecommerce Analytics API",
    description="API que expone KPIs del marketplace Olist y genera informes ejecutivos con IA",
    version="1.0.0"
)

REPORTS_PATH = "reports"
PROCESSED_PATH = "data/processed"


# -----------------------------------------------------------------------------
# ENDPOINT 1: GET /health
# Comprueba que la API está viva — estándar en cualquier API de producción.
# Los orquestadores como Kubernetes usan este endpoint para health checks.
# -----------------------------------------------------------------------------
@app.get("/health")
def health_check():
    return {"status": "ok", "service": "ecommerce-analytics-api"}


# -----------------------------------------------------------------------------
# ENDPOINT 2: GET /kpis
# Devuelve todos los KPIs calculados por PySpark en formato JSON.
# Cualquier aplicación frontend o dashboard puede consumir este endpoint.
# -----------------------------------------------------------------------------
@app.get("/kpis")
def get_kpis():
    try:
        kpis = {}

        files = {
            "global": "global_kpis.csv",
            "revenue_by_category": "revenue_by_category.csv",
            "monthly_revenue": "monthly_revenue.csv",
            "reviews_by_category": "reviews_by_category.csv",
            "payment_methods": "payment_methods.csv",
            "revenue_by_state": "revenue_by_state.csv"
        }

        for key, filename in files.items():
            path = f"{PROCESSED_PATH}/{filename}"
            if os.path.exists(path):
                df = pd.read_csv(path)
                # Convertimos NaN a None para que JSON lo serialice como null
                kpis[key] = json.loads(df.to_json(orient="records"))
            else:
                logging.warning(f"Fichero no encontrado: {path}")

        return JSONResponse(content={"status": "ok", "data": kpis})

    except Exception as e:
        logging.error(f"Error al cargar KPIs: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# -----------------------------------------------------------------------------
# ENDPOINT 3: GET /report
# Devuelve el último informe ejecutivo generado.
# Si no existe, devuelve un error 404 claro.
# -----------------------------------------------------------------------------
@app.get("/report")
def get_report():
    report_path = f"{REPORTS_PATH}/report_data.json"

    if not os.path.exists(report_path):
        raise HTTPException(
            status_code=404,
            detail="No hay ningún informe generado. Llama primero a POST /regenerate"
        )

    try:
        with open(report_path, "r", encoding="utf-8") as f:
            report_data = json.load(f)
        return JSONResponse(content={"status": "ok", "data": report_data})

    except Exception as e:
        logging.error(f"Error al leer el informe: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# -----------------------------------------------------------------------------
# ENDPOINT 4: POST /regenerate
# Regenera el informe llamando de nuevo a OpenAI.
# Útil cuando los datos se actualizan — en producción lo llamaría Airflow
# automáticamente tras cada ejecución del pipeline.
# -----------------------------------------------------------------------------
@app.post("/regenerate")
def regenerate_report():
    try:
        logging.info("Regenerando informe ejecutivo...")

        kpis = load_kpis()
        context = build_context(kpis)
        report = generate_report(context)
        save_report(report, context)

        return JSONResponse(content={
            "status": "ok",
            "message": "Informe regenerado correctamente",
            "preview": report[:300] + "..."
        })

    except Exception as e:
        logging.error(f"Error al regenerar el informe: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# -----------------------------------------------------------------------------
# ENDPOINT 5: GET /summary
# Resumen ejecutivo en una sola llamada — combina KPIs globales e informe.
# Ideal para un dashboard que necesite los datos más importantes de golpe.
# -----------------------------------------------------------------------------
@app.get("/summary")
def get_summary():
    try:
        # KPIs globales
        global_path = f"{PROCESSED_PATH}/global_kpis.csv"
        global_kpis = {}
        if os.path.exists(global_path):
            df = pd.read_csv(global_path)
            global_kpis = json.loads(df.to_json(orient="records"))[0]

        # Preview del informe
        report_preview = None
        report_path = f"{REPORTS_PATH}/report_data.json"
        if os.path.exists(report_path):
            with open(report_path, "r", encoding="utf-8") as f:
                report_data = json.load(f)
            report_preview = report_data["report"][:500] + "..."

        return JSONResponse(content={
            "status": "ok",
            "global_kpis": global_kpis,
            "report_preview": report_preview
        })

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))