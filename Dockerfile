FROM apache/airflow:2.7.3-python3.11

# Follow Airflow guidance: install system deps as root, then install Python packages
# as the non-root `airflow` user using --user. This avoids the "pip as root"
# warning included in the official image.
USER root
# Install minimal build tools in case binary wheels are not available for some packages
RUN apt-get update \
	&& apt-get install -y --no-install-recommends gcc g++ build-essential \
	&& apt-get clean \
	&& rm -rf /var/lib/apt/lists/*

USER airflow
# Install Python packages into the user's home with --user
RUN pip install --user --no-cache-dir pandas pyarrow plotly
