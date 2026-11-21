"""Great Expectations suites + checkpoints for bronze / silver / gold, defined in code.

GE persists them as JSON under great_expectations/gx/ (expectations/, checkpoints/,
validation_definitions/) and builds HTML Data Docs under gx/uncommitted/data_docs/local_site/.
"""
import duckdb
import great_expectations as gx
import great_expectations.expectations as gxe

GE_ROOT = "/opt/airflow/great_expectations"
DB_PATH = "/opt/airflow/duckdb/warehouse.duckdb"  # same as dq_pipeline.DB_PATH
DATASOURCE = "duckdb_warehouse"
TIMESTAMP_TYPES = ["datetime64[ns]", "datetime64[us]"]

SUITES = {
    # Bronze: schema + completeness only
    "bronze": ("bronze_trips", [
        gxe.ExpectTableColumnsToMatchOrderedList(column_list=[
            "pickup_datetime", "dropoff_datetime", "passenger_count",
            "trip_distance", "fare_amount", "tip_amount"]),
        gxe.ExpectColumnValuesToNotBeNull(column="pickup_datetime"),
        gxe.ExpectColumnValuesToNotBeNull(column="fare_amount"),
        gxe.ExpectColumnValuesToNotBeNull(column="passenger_count", mostly=0.80),  # >20% nulls fails
    ]),
    # Silver: value ranges + types + freshness
    "silver": ("silver_trips", [
        gxe.ExpectColumnValuesToBeBetween(column="fare_amount", min_value=0, max_value=500),
        gxe.ExpectColumnValuesToBeBetween(column="trip_distance", min_value=0, max_value=100),
        gxe.ExpectColumnValuesToBeBetween(column="passenger_count", min_value=1, max_value=8),
        gxe.ExpectColumnValuesToBeInTypeList(column="pickup_datetime", type_list=TIMESTAMP_TYPES),
        # full datetimes: a bare "2020-01-01" parses to datetime.date, which pandas can't compare to Timestamp
        gxe.ExpectColumnMaxToBeBetween(column="pickup_datetime",
                                       min_value="2020-01-01T00:00:00", max_value="2026-12-31T23:59:59"),
    ]),
    # Gold: row count + distribution
    "gold": ("gold_metrics", [
        gxe.ExpectTableRowCountToBeBetween(min_value=1, max_value=10_000_000),
        gxe.ExpectColumnMeanToBeBetween(column="avg_fare", min_value=5, max_value=50),
    ]),
}


def _checkpoint(context, layer):
    table, expectations = SUITES[layer]
    try:
        ds = context.data_sources.get(DATASOURCE)
    except KeyError:
        ds = context.data_sources.add_pandas(DATASOURCE)
    try:
        asset = ds.get_asset(table)
    except LookupError:
        asset = ds.add_dataframe_asset(table)
    try:
        batch_def = asset.get_batch_definition("whole_table")
    except KeyError:
        batch_def = asset.add_batch_definition_whole_dataframe("whole_table")

    # add_or_update keeps the stored JSON in sync with this file on every run
    suite = context.suites.add_or_update(gx.ExpectationSuite(
        name=f"{layer}_suite", expectations=[e.copy() for e in expectations]))
    vd = context.validation_definitions.add_or_update(gx.ValidationDefinition(
        name=f"{layer}_validation", data=batch_def, suite=suite))
    return context.checkpoints.add_or_update(gx.Checkpoint(
        name=f"{layer}_checkpoint", validation_definitions=[vd],
        actions=[gx.checkpoint.UpdateDataDocsAction(name="update_data_docs")]))


def run_checkpoint(layer: str):
    """Validate one layer's DuckDB table. Raises on failure so Airflow marks the task FAILED."""
    context = gx.get_context(mode="file", project_root_dir=GE_ROOT)
    checkpoint = _checkpoint(context, layer)
    with duckdb.connect(DB_PATH, read_only=True) as con:
        df = con.table(SUITES[layer][0]).df()
    result = checkpoint.run(batch_parameters={"dataframe": df})

    failed = [
        f"{r.expectation_config.type}({r.expectation_config.kwargs.get('column', '')})"
        for vr in result.run_results.values() for r in vr.results if not r.success
    ]
    print(f"{layer}_checkpoint: rows={len(df)} success={result.success} failed={failed}")
    if not result.success:
        raise ValueError(f"GE checkpoint failed: {layer}_checkpoint. Failed expectations: {failed}")
