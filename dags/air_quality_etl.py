"""Airflow DAG: ETL pipeline for synthetic air quality data.

This DAG implements a clear Extract -> Transform -> Load -> Dashboard flow:

- extract_generate_synthetic: Generates synthetic hourly measurements for several
  monitoring stations and writes CSV files into `data/raw/`.
- transform: Reads the CSV(s) (processing in chunks), cleans data, creates a
  `pollution_score` feature and writes intermediate cleaned files.
- load: Writes final, stable filenames into `data/cleaned/` (Parquet preferred,
  CSV fallback). This task is separated so other systems can depend on a
  single "load complete" step.
- generate_dashboard: Reads the cleaned summary and writes `reports/dashboard.html`

All tasks include logging and retries; the extract task returns the raw file
paths via XCom so downstream tasks can explicitly consume the produced files.
"""

from __future__ import annotations

import os
import glob
import shutil
import logging
from datetime import datetime, timedelta
from typing import List

import pandas as pd
import numpy as np

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator


# Directories (relative to repository root)
BASE_DIR = '/opt/airflow'
RAW_DIR = os.path.join(BASE_DIR, 'data', 'raw')
CLEAN_DIR = os.path.join(BASE_DIR, 'data', 'cleaned')
REPORTS_DIR = os.path.join(BASE_DIR, 'reports')

for d in (RAW_DIR, CLEAN_DIR, REPORTS_DIR):
	os.makedirs(d, exist_ok=True)


def _on_failure(context):
	"""Simple failure callback that logs the failure context."""
	task_instance = context.get('task_instance')
	logging.error('Task failed: %s', task_instance.task_id if task_instance else 'unknown')


default_args = {
	'owner': 'airflow',
	'depends_on_past': False,
	'email_on_failure': False,
	'retries': 2,
	'retry_delay': timedelta(minutes=1),
	'on_failure_callback': _on_failure,
}


def generate_synthetic_data(**context) -> List[str]:
	"""Generate synthetic air-quality CSV(s) and return list of written file paths.

	The function produces one CSV containing ~30 days of hourly measurements for
	multiple stations. It intentionally injects a small number of NaNs and
	duplicates to exercise the transform step.
	"""
	try:
		now = datetime.utcnow()
		periods = 24 * 30  # 30 days hourly
		stations = [f'STATION_{i+1}' for i in range(6)]

		rows = []
		for station in stations:
			base_pm25 = np.random.uniform(5, 40)
			for i in range(periods):
				ts = now - timedelta(hours=i)
				pm25 = max(0, np.random.normal(base_pm25, 10))
				pm10 = pm25 + np.random.normal(5, 3)
				no2 = max(0, np.random.normal(20, 8))
				o3 = max(0, np.random.normal(15, 6))
				temp = np.random.normal(20, 6)
				humidity = np.clip(np.random.normal(60, 15), 10, 100)
				rows.append((station, ts.isoformat(), pm25, pm10, no2, o3, temp, humidity))

		df = pd.DataFrame(rows, columns=['station', 'timestamp', 'pm25', 'pm10', 'no2', 'o3', 'temp_c', 'humidity_pct'])

		# introduce some missing values and duplicates
		df.loc[df.sample(frac=0.02).index, 'pm25'] = np.nan
		df.loc[df.sample(frac=0.01).index, 'pm10'] = np.nan
		df = pd.concat([df, df.sample(frac=0.005)])

		raw_path = os.path.join(RAW_DIR, f'air_quality_raw_{now.strftime("%Y%m%d%H%M%S")}.csv')
		df.to_csv(raw_path, index=False)
		logging.info('Synthetic raw data written to %s', raw_path)

		# Return the list of produced files via XCom (single file here)
		return [raw_path]
	except Exception:
		logging.exception('Error generating synthetic data')
		raise


def transform(**context) -> dict:
	"""Transform raw CSV(s) into cleaned DataFrame(s) and write intermediate files.

	Reads paths from XCom (extract task). Processes data in chunks to demonstrate
	scalability considerations, handles missing data and duplicates, creates
	a simple `pollution_score`, and writes intermediate Parquet/CSV files.

	Returns a dictionary with keys `clean_full` and `daily_summary` pointing to
	the intermediate filenames written.
	"""
	try:
		ti = context['ti']
		raw_files = ti.xcom_pull(task_ids='extract_generate_synthetic') or []
		if not raw_files:
			# If no XCom found, still attempt to process any raw files in RAW_DIR
			raw_files = sorted(glob.glob(os.path.join(RAW_DIR, 'air_quality_raw_*.csv')))

		if not raw_files:
			raise AirflowSkipException('No raw files found to process')

		# Read all raw files in chunks (simulate large dataset)
		chunks = []
		for f in raw_files:
			for chunk in pd.read_csv(f, chunksize=100000):
				chunks.append(chunk)

		df = pd.concat(chunks, ignore_index=True)

		# Cleaning and type conversion
		df.drop_duplicates(inplace=True)
		df['timestamp'] = pd.to_datetime(df['timestamp'])
		numeric_cols = ['pm25', 'pm10', 'no2', 'o3', 'temp_c', 'humidity_pct']
		for c in numeric_cols:
			df[c] = pd.to_numeric(df[c], errors='coerce')

		# Fill missing values per station using median (robust)
		df[numeric_cols] = df.groupby('station')[numeric_cols].transform(lambda x: x.fillna(x.median()))

		# Feature engineering: pollution_score (weights chosen for demonstration)
		df['pollution_score'] = (
			0.5 * df['pm25'].fillna(0) + 0.2 * df['pm10'].fillna(0) + 0.2 * df['no2'].fillna(0) + 0.1 * df['o3'].fillna(0)
		)

		# Daily aggregation
		df['date'] = df['timestamp'].dt.date
		daily = (
			df.groupby(['station', 'date'])
			.agg(
				pm25_mean=('pm25', 'mean'),
				pm10_mean=('pm10', 'mean'),
				no2_mean=('no2', 'mean'),
				o3_mean=('o3', 'mean'),
				pollution_score_mean=('pollution_score', 'mean'),
			)
			.reset_index()
		)

		# Write intermediate files (timestamped) and return paths
		ts = datetime.utcnow().strftime('%Y%m%d%H%M%S')
		cleaned_full = os.path.join(CLEAN_DIR, f'air_quality_cleaned_{ts}.parquet')
		daily_summary = os.path.join(CLEAN_DIR, f'air_quality_daily_summary_{ts}.parquet')

		try:
			df.to_parquet(cleaned_full, index=False)
			daily.to_parquet(daily_summary, index=False)
			logging.info('Wrote parquet: %s, %s', cleaned_full, daily_summary)
		except Exception:
			# Fallback to CSV if Parquet unsupported
			cleaned_full = cleaned_full.replace('.parquet', '.csv')
			daily_summary = daily_summary.replace('.parquet', '.csv')
			df.to_csv(cleaned_full, index=False)
			daily.to_csv(daily_summary, index=False)
			logging.info('Parquet write failed; wrote CSV: %s, %s', cleaned_full, daily_summary)

		return {'clean_full': cleaned_full, 'daily_summary': daily_summary}
	except AirflowSkipException:
		logging.warning('Transform skipped: no input')
		raise
	except Exception:
		logging.exception('Error during transform')
		raise


def load(**context) -> dict:
	"""Finalize load by copying intermediate files to stable filenames.

	This separation allows downstream consumers to rely on stable paths such as
	`air_quality_cleaned.parquet` and `air_quality_daily_summary.parquet`.
	"""
	try:
		ti = context['ti']
		paths = ti.xcom_pull(task_ids='transform') or {}
		if not paths:
			raise AirflowSkipException('No transform artifacts to load')

		# Determine stable filenames (prefer parquet)
		cleaned_final = os.path.join(CLEAN_DIR, 'air_quality_cleaned.parquet')
		daily_final = os.path.join(CLEAN_DIR, 'air_quality_daily_summary.parquet')

		# If intermediate are CSV then change final names accordingly
		src_clean = paths.get('clean_full')
		src_daily = paths.get('daily_summary')
		if src_clean.endswith('.csv'):
			cleaned_final = cleaned_final.replace('.parquet', '.csv')
			daily_final = daily_final.replace('.parquet', '.csv')

		# Copy (overwrite) to stable names
		shutil.copyfile(src_clean, cleaned_final)
		shutil.copyfile(src_daily, daily_final)
		logging.info('Loaded cleaned artifacts to stable paths: %s, %s', cleaned_final, daily_final)

		return {'cleaned_final': cleaned_final, 'daily_final': daily_final}
	except AirflowSkipException:
		logging.warning('Load skipped: no artifacts')
		raise
	except Exception:
		logging.exception('Error during load')
		raise


def generate_dashboard(**context):
	"""Generate a simple Plotly dashboard HTML from the daily summary file.

	Expects `air_quality_daily_summary.parquet` (or .csv) to exist in `data/cleaned/`.
	Writes `reports/dashboard.html`.
	"""
	try:
		import plotly.express as px
		import plotly.graph_objects as go
	except Exception:
		logging.exception('Plotly not available in this environment; skipping dashboard generation')
		return

	try:
		summary_path = os.path.join(CLEAN_DIR, 'air_quality_daily_summary.parquet')
		if not os.path.exists(summary_path):
			summary_path = os.path.join(CLEAN_DIR, 'air_quality_daily_summary.csv')
		if not os.path.exists(summary_path):
			logging.warning('No daily summary found for dashboard')
			return

		if summary_path.endswith('.parquet'):
			df = pd.read_parquet(summary_path)
		else:
			df = pd.read_csv(summary_path, parse_dates=['date'])

		# KPI: PM2.5 average on the last date (mean across stations)
		df['date'] = pd.to_datetime(df['date'])
		last_date = df['date'].max()
		kpi_pm25 = df.loc[df['date'] == last_date, 'pm25_mean'].mean()

		# Chart 1: Time series of daily average PM2.5 (average across stations)
		ts = df.groupby('date')['pm25_mean'].mean().reset_index().sort_values('date')
		fig1 = px.line(ts, x='date', y='pm25_mean', title='PM2.5 promedio (todas las estaciones)')

		# Chart 2: Bar chart of pollution_score by station for last_date
		last = df[df['date'] == last_date].sort_values('pollution_score_mean', ascending=False)
		fig2 = px.bar(last, x='station', y='pollution_score_mean', title=f'Pollution score por estación ({last_date.date()})')

		# Compose HTML dashboard
		html_path = os.path.join(REPORTS_DIR, 'dashboard.html')
		with open(html_path, 'w', encoding='utf-8') as f:
			f.write('<html><head><meta charset="utf-8"><title>Dashboard - Calidad del Aire</title></head><body>')
			f.write(f'<h1>Dashboard - Calidad del Aire</h1>')
			f.write(f'<h2>KPI: PM2.5 promedio último día: {kpi_pm25:.2f} µg/m³</h2>')
			f.write(fig1.to_html(full_html=False, include_plotlyjs='cdn'))
			f.write(fig2.to_html(full_html=False, include_plotlyjs=False))
			f.write('</body></html>')

		logging.info('Dashboard written to %s', html_path)
		return html_path
	except Exception:
		logging.exception('Error creating dashboard')
		raise


with DAG(
	dag_id='air_quality_etl',
	default_args=default_args,
	description='ETL de calidad del aire (sintético) con generación de dashboard',
	schedule_interval='@daily',
	start_date=datetime(2025, 11, 1),
	catchup=False,
) as dag:

	extract = PythonOperator(
		task_id='extract_generate_synthetic',
		python_callable=generate_synthetic_data,
		provide_context=True,
	)

	transform_task = PythonOperator(
		task_id='transform',
		python_callable=transform,
		provide_context=True,
	)

	load_task = PythonOperator(
		task_id='load',
		python_callable=load,
		provide_context=True,
	)

	dashboard = PythonOperator(
		task_id='generate_dashboard',
		python_callable=generate_dashboard,
		provide_context=True,
		retries=0,
	)

	extract >> transform_task >> load_task >> dashboard

