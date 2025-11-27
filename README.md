# Proyecto ETL: Calidad del Aire (Actividad)

Plazo de entrega: lunes 24 de noviembre

Resumen
-------
Esta tarea entrega una tubería ETL construida con Apache Airflow que genera un dataset sintético de calidad del aire, lo limpia, crea agregados y guarda los datos transformados en `data/cleaned/`. Además genera un dashboard HTML interactivo (Plotly) con al menos 2 gráficos y 1 KPI que apoya la justificación del problema.

Fase 1 — Justificación (1 párrafo)
----------------------------------
Dataset elegido: Calidad del aire (datos sintéticos generados para reproducibilidad).

Justificación (párrafo completo): La calidad del aire es un determinante crítico de salud pública y del bienestar ambiental: la exposición prolongada a contaminantes como PM2.5, PM10, NO2 y O3 incrementa enfermedades respiratorias y cardiovasculares, reduce la calidad de vida y afecta ecosistemas urbanos. Analizar series temporales y espaciales de estas mediciones permite identificar focos de alta exposición, evaluar el impacto de políticas de movilidad y emisiones, y priorizar acciones de mitigación. Los beneficiarios incluyen autoridades municipales (para planificación urbana y regulaciones), servicios de salud (para prevención y alerta temprana), comunidades vulnerables (para reducir exposiciones) e investigadores interesados en modelado ambiental y epidemiológico.

Fase 2 — ETL con Airflow
-------------------------
- DAG: `dags/air_quality_etl.py`
- Extracción: generación de datos sintéticos (varias estaciones y mediciones horarias).
- Transformación: limpieza (NaNs, duplicados), creación de `pollution_score`, agregación diaria por estación.
- Carga: guarda datos transformados en `data/cleaned/air_quality_cleaned.parquet` (o CSV si no hay pyarrow).
- Programación: ejecución diaria (`schedule_interval='@daily'`); parámetros de reintento configurados.
- Escalabilidad: procesamiento por chunks cuando se leen archivos crudos; intento de escribir Parquet (formato eficiente).
- Manejo de errores: try/except con logging; `retries` en `default_args`.

Fase 3 — Dashboard
------------------
- Script: `dashboards/generate_dashboard.py` — crea `reports/dashboard.html` con 2 gráficos (mapa/heatmap o series temporales y barras por estación) y 1 KPI (PM2.5 promedio último día).

Ejecución rápida (local)
------------------------
1. Arrancar Airflow con Docker Compose (desde el directorio del repo):

```powershell
cd C:\Users\valer\airflow_fresh
docker-compose up -d
docker-compose logs --tail=200 --follow
```

2. Abrir la UI de Airflow en `http://localhost:8080` y confirmar que `webserver` y `scheduler` estén listos. Credenciales por defecto (configuradas por el init): `airflow` / `airflow` (o el usuario que definas en `docker-compose.yml`).

3. Ejecutar el DAG manualmente desde la UI o via CLI:

```powershell
airflow dags trigger air_quality_etl
airflow tasks list air_quality_etl
airflow tasks test air_quality_etl extract_generate_synthetic 2025-11-24
```

4. Revisar salida del ETL y dashboard:

- Datos transformados y finales: `data/cleaned/air_quality_cleaned.parquet` (o `.csv`) y `data/cleaned/air_quality_daily_summary.parquet`.
- Dashboard HTML: `reports/dashboard.html`. Para ver localmente, abrelo en el navegador o ejecútalo con Python para regenerarlo:

```powershell
python dashboards\generate_dashboard.py
start reports\dashboard.html
```

Archivos añadidos
- `dags/air_quality_etl.py`
- `dashboards/generate_dashboard.py`
- `README.md`

Estructura del proyecto
-----------------------
- `docker-compose.yml` - configuración para ejecutar Airflow y Postgres en Docker (ya presente).
- `dags/air_quality_etl.py` - DAG principal con Extract/Transform/Load/Dashboard.
- `dags/` - carpeta para DAGs.
- `data/raw/` - archivos crudos generados por la tarea de extracción.
- `data/cleaned/` - archivos transformados y resúmenes (Parquet/CSV).
- `reports/dashboard.html` - página HTML generada con visualizaciones.
- `dashboards/generate_dashboard.py` - script independiente para crear el dashboard.

Notas finales
------------
Si la imagen de Airflow que usas en Docker no incluye `pyarrow` o `plotly`, la tarea de generación de dashboard puede fallar. Para entornos reproducibles puedo añadir un `Dockerfile` que instale las dependencias necesarias e indicar cómo usar `build: .` en `docker-compose.yml`. Dime si lo quieres y lo preparo.

Si quieres que el DAG escriba en Postgres en lugar de archivos, o que incluya paquetes Python adicionales en la imagen de Airflow (pandas, pyarrow, plotly), dime y genero el `Dockerfile` y compose actualizado.
