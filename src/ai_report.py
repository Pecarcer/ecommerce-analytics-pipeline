import os
import json
import logging
import pandas as pd
from openai import OpenAI
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

PROCESSED_PATH = "data/processed"
REPORTS_PATH = "reports"

client = OpenAI(api_key=os.getenv("OPENAI_API_KEY"))


# -----------------------------------------------------------------------------
# PASO 1: CARGAR LOS KPIs CALCULADOS POR PYSPARK
# Leemos los CSVs que generó transform.py y los preparamos
# para pasárselos al LLM como contexto
# -----------------------------------------------------------------------------
def load_kpis():
    logging.info("Cargando KPIs desde data/processed/...")

    kpis = {}

    kpis["global"] = pd.read_csv(f"{PROCESSED_PATH}/global_kpis.csv")
    kpis["categories"] = pd.read_csv(f"{PROCESSED_PATH}/revenue_by_category.csv")
    kpis["monthly"] = pd.read_csv(f"{PROCESSED_PATH}/monthly_revenue.csv")
    kpis["reviews"] = pd.read_csv(f"{PROCESSED_PATH}/reviews_by_category.csv")
    kpis["payments"] = pd.read_csv(f"{PROCESSED_PATH}/payment_methods.csv")

    logging.info("KPIs cargados correctamente.")
    return kpis


# -----------------------------------------------------------------------------
# PASO 2: FORMATEAR LOS KPIs COMO CONTEXTO PARA EL LLM
# El LLM necesita recibir los datos en texto estructurado.
# Cuanto más claro y organizado sea el contexto, mejor será el informe.
# Esta es la parte de "prompt engineering" del proyecto.
# -----------------------------------------------------------------------------
def build_context(kpis):
    g = kpis["global"].iloc[0]

    # Formateamos las categorías top como lista legible
    top_categories = "\n".join([
        f"  - {row['product_category_name_english']}: "
        f"${row['total_revenue']:,.2f} revenue, "
        f"{row['units_sold']} unidades vendidas, "
        f"precio medio ${row['avg_price']}"
        for _, row in kpis["categories"].iterrows()
    ])

    # Tendencia mensual — últimos 6 meses
    recent_months = kpis["monthly"].tail(6)
    monthly_trend = "\n".join([
        f"  - {int(row['year'])}-{int(row['month']):02d}: "
        f"{int(row['orders'])} pedidos, ${row['revenue']:,.2f}"
        for _, row in recent_months.iterrows()
    ])

    # Top categorías por puntuación
    top_reviews = "\n".join([
        f"  - {row['main_category']}: {row['avg_score']}/5 "
        f"({int(row['num_reviews'])} reseñas)"
        for _, row in kpis["reviews"].head(5).iterrows()
    ])

    # Métodos de pago
    payments = "\n".join([
        f"  - {row['payment_type']}: {int(row['num_orders'])} pedidos"
        for _, row in kpis["payments"].iterrows()
    ])

    context = f"""
DATOS DEL MARKETPLACE OLIST (2016-2018)

MÉTRICAS GLOBALES:
- Total pedidos entregados: {int(g['total_orders']):,}
- Revenue total: ${float(g['total_revenue']):,.2f}
- Ticket medio por pedido: ${float(g['avg_order_value']):.2f}
- Items medios por pedido: {float(g['avg_items_per_order']):.2f}
- Puntuación media de reseñas: {float(g['avg_review_score']):.2f}/5
- Días de entrega promedio: {float(g['avg_delivery_days']):.1f} días

TOP 10 CATEGORÍAS POR REVENUE:
{top_categories}

TENDENCIA MENSUAL (últimos 6 meses del dataset):
{monthly_trend}

TOP CATEGORÍAS POR SATISFACCIÓN DEL CLIENTE:
{top_reviews}

MÉTODOS DE PAGO:
{payments}
"""
    return context


# -----------------------------------------------------------------------------
# PASO 3: GENERAR EL INFORME CON OPENAI
# Pasamos el contexto con los KPIs y pedimos un informe ejecutivo.
# El system prompt define el rol del LLM — en este caso un analista senior.
# El user prompt contiene los datos y las instrucciones específicas.
# -----------------------------------------------------------------------------
def generate_report(context):
    logging.info("Generando informe ejecutivo con OpenAI...")

    system_prompt = """Eres un analista de datos senior especializado en e-commerce y marketplaces.
Tu tarea es analizar métricas de negocio y generar informes ejecutivos claros,
concisos y orientados a la acción. Escribes en inglés profesional.
Tus informes siempre incluyen: resumen ejecutivo, hallazgos clave,
oportunidades de mejora y recomendaciones accionables."""

    user_prompt = f"""Analiza los siguientes datos del marketplace Olist y genera un informe ejecutivo completo.

{context}

El informe debe incluir:
1. Executive Summary (3-4 líneas con los highlights más importantes)
2. Key Findings (5-6 hallazgos específicos basados en los datos)
3. Growth Opportunities (3-4 oportunidades concretas identificadas en los datos)
4. Recommendations (3-4 recomendaciones accionables para el equipo de negocio)
5. Risk Factors (2-3 aspectos que requieren atención)

Sé específico, usa los números del dataset y mantén un tono ejecutivo profesional."""

    response = client.chat.completions.create(
        model="gpt-4o-mini",   # modelo más económico, perfecto para este caso
        messages=[
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt}
        ],
        temperature=0.3,       # temperatura baja = respuestas más consistentes y precisas
        max_tokens=1500
    )

    report = response.choices[0].message.content
    logging.info(f"Informe generado. Tokens usados: {response.usage.total_tokens}")
    return report


# -----------------------------------------------------------------------------
# PASO 4: GUARDAR EL INFORME
# Guardamos tanto el texto del informe como los metadatos en JSON
# para que la API de FastAPI pueda servirlo después
# -----------------------------------------------------------------------------
def save_report(report, context):
    os.makedirs(REPORTS_PATH, exist_ok=True)

    # Informe en texto plano
    with open(f"{REPORTS_PATH}/executive_report.txt", "w", encoding="utf-8") as f:
        f.write(report)

    # Metadatos en JSON para la API
    report_data = {
        "report": report,
        "data_context": context.strip(),
        "model": "gpt-4o-mini",
        "status": "generated"
    }

    with open(f"{REPORTS_PATH}/report_data.json", "w", encoding="utf-8") as f:
        json.dump(report_data, f, ensure_ascii=False, indent=2)

    logging.info(f"Informe guardado en {REPORTS_PATH}/")


if __name__ == "__main__":
    kpis = load_kpis()
    context = build_context(kpis)
    report = generate_report(context)
    save_report(report, context)

    print("\n" + "="*60)
    print("EXECUTIVE REPORT — OLIST MARKETPLACE")
    print("="*60)
    print(report)