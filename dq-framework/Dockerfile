FROM apache/airflow:2.9.3-python3.11
# Pinned: GE 1.x API (suites/validation definitions/checkpoints in code). The build fails if Airflow breaks.
RUN pip install --no-cache-dir "great-expectations==1.3.13" "duckdb==1.1.3" \
 && airflow version && python -c "import great_expectations as gx, duckdb; print(gx.__version__, duckdb.__version__)"
