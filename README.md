# 🛒 Ecommerce Analytics Pipeline

Pipeline de análisis de datos para el marketplace Olist que procesa
96.000+ pedidos reales con PySpark, calcula KPIs de negocio y genera
informes ejecutivos automáticos con IA (OpenAI GPT-4o-mini).

---

## Arquitectura

```
Kaggle Dataset (CSV)
       ↓
  extract.py  →  Validación con PySpark
       ↓
  transform.py  →  Joins + KPIs con PySpark
       ↓
  data/processed/  →  6 tablas de métricas
       ↓
  ai_report.py  →  Informe ejecutivo con OpenAI
       ↓
  api.py  →  FastAPI expone KPIs e informe via REST
```

---

## Stack tecnológico

| Herramienta | Uso |
|---|---|
| **PySpark 4.1** | Procesamiento distribuido de 100k+ registros |
| **OpenAI GPT-4o-mini** | Generación de informes ejecutivos con LLM |
| **FastAPI** | API REST para consumo de KPIs e informes |
| **pandas** | Serialización y guardado de resultados |
| **Python 3.11** | Lenguaje principal |

---

## KPIs calculados

- Revenue total y ticket medio por pedido
- Top 10 categorías por revenue y unidades vendidas
- Tendencia de revenue mensual (2016–2018)
- Puntuación media de reseñas por categoría
- Distribución de métodos de pago
- Revenue por estado de Brasil

---

## Estructura del proyecto

```
ecommerce-analytics-pipeline/
├── src/
│   ├── extract.py       # Carga y validación con PySpark
│   ├── transform.py     # Joins, KPIs y guardado
│   ├── ai_report.py     # Informe ejecutivo con OpenAI
│   ├── api.py           # FastAPI REST API
│   └── pipeline.py      # Orquestación del flujo completo
├── data/
│   ├── raw/             # Dataset Olist (no incluido en repo)
│   └── processed/       # KPIs generados (no incluido en repo)
├── reports/             # Informes generados (no incluido en repo)
├── notebooks/
│   └── eda.ipynb        # Análisis exploratorio
├── .env                 # Credenciales (no incluido en repo)
├── requirements.txt
└── README.md
```

---

## Cómo ejecutar

```bash
# 1. Clonar el repositorio
git clone https://github.com/Pecarcer/ecommerce-analytics-pipeline.git
cd ecommerce-analytics-pipeline

# 2. Crear entorno virtual
python -m venv venv
venv\Scripts\activate    # Windows

# 3. Instalar dependencias
pip install -r requirements.txt

# 4. Configurar credenciales
cp .env.example .env
# Edita .env con tu OPENAI_API_KEY

# 5. Descargar dataset
# https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
# Coloca los CSVs en data/raw/

# 6. Ejecutar pipeline completo
python src/pipeline.py

# 7. Arrancar la API
uvicorn src.api:app --reload --port 8000
```

---

## API endpoints

| Método | Endpoint | Descripción |
|---|---|---|
| GET | `/health` | Estado de la API |
| GET | `/kpis` | Todos los KPIs en JSON |
| GET | `/report` | Último informe ejecutivo |
| POST | `/regenerate` | Regenera el informe con IA |
| GET | `/summary` | KPIs globales + preview del informe |

Documentación interactiva disponible en `http://localhost:8000/docs`

---

## Muestra del informe generado por IA

> *"The Olist marketplace has achieved significant milestones from 2016
> to 2018, delivering 96,478 orders and generating $15.4M in revenue.
> Health & Beauty leads with $1.25M, while an average delivery time of
> 12.5 days represents the main area for improvement..."*

---

## Próximos pasos

- [ ] Dashboard visual con Streamlit o Metabase
- [ ] Carga de KPIs a Snowflake
- [ ] Orquestación con Apache Airflow
