# -*- coding: utf-8 -*-
"""Script simple para generar dashboard de calidad del aire."""
import os
import pandas as pd

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CLEAN_DIR = os.path.join(BASE_DIR, 'data', 'cleaned')
REPORTS_DIR = os.path.join(BASE_DIR, 'reports')
os.makedirs(REPORTS_DIR, exist_ok=True)

def create_dashboard():
    """Crea un dashboard HTML con Plotly."""
    try:
        import plotly.express as px
    except ImportError:
        print("ERROR: Plotly no esta instalado")
        print("Ejecuta: pip install plotly")
        return
    
    import glob
    files = glob.glob(os.path.join(CLEAN_DIR, 'air_quality_daily_summary*'))
    if not files:
        print(f"ERROR: No hay datos en {CLEAN_DIR}")
        print("Ejecuta el DAG en Airflow primero")
        return
    
    summary_file = files[0]
    print(f"Leyendo: {summary_file}")
    
    if summary_file.endswith('.parquet'):
        df = pd.read_parquet(summary_file)
    else:
        df = pd.read_csv(summary_file)
    
    df['date'] = pd.to_datetime(df['date'])
    last_date = df['date'].max()
    kpi_pm25 = df.loc[df['date'] == last_date, 'pm25_mean'].mean()
    
    print(f"KPI: {kpi_pm25:.2f} ug/m3")
    
    ts = df.groupby('date')['pm25_mean'].mean().reset_index().sort_values('date')
    fig1 = px.line(ts, x='date', y='pm25_mean', title='PM2.5 Promedio Diario')
    
    last_day = df[df['date'] == last_date].sort_values('pollution_score_mean', ascending=False)
    fig2 = px.bar(last_day, x='station', y='pollution_score_mean', 
                  title='Indice de Contaminacion por Estacion', 
                  color='pollution_score_mean', color_continuous_scale='Reds')
    
    html_path = os.path.join(REPORTS_DIR, 'dashboard.html')
    
    html = f"""<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>Dashboard - Calidad del Aire</title>
    <style>
        body {{ font-family: Arial; margin: 20px; background: #f5f5f5; }}
        .container {{ max-width: 1200px; margin: 0 auto; background: white; padding: 30px; border-radius: 10px; }}
        h1 {{ color: #2c3e50; border-bottom: 3px solid #3498db; padding-bottom: 10px; }}
        .kpi {{ background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); color: white; padding: 20px; border-radius: 8px; text-align: center; margin: 20px 0; }}
        .kpi-value {{ font-size: 48px; font-weight: bold; }}
        .chart {{ margin: 30px 0; padding: 20px; background: #fafafa; border-radius: 8px; }}
    </style>
</head>
<body>
    <div class="container">
        <h1>Dashboard - Calidad del Aire</h1>
        <div class="kpi">
            <div>KPI: PM2.5 Promedio Ultimo Dia</div>
            <div class="kpi-value">{kpi_pm25:.2f} ug/m3</div>
            <div>Fecha: {last_date.strftime('%d/%m/%Y')}</div>
        </div>
        <div class="chart">
            <h2>Evolucion Temporal PM2.5</h2>
            {fig1.to_html(full_html=False, include_plotlyjs='cdn')}
        </div>
        <div class="chart">
            <h2>Indice por Estacion</h2>
            {fig2.to_html(full_html=False, include_plotlyjs=False)}
        </div>
    </div>
</body>
</html>"""
    
    with open(html_path, 'w', encoding='utf-8') as f:
        f.write(html)
    
    print(f"\nDashboard creado: {html_path}")
    return html_path

if __name__ == '__main__':
    create_dashboard()