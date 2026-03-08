# Great Expectations Framework

Reusable setup and execution utilities for [Great Expectations](https://greatexpectations.io/) with file context, Pandas, and optional Spark/Databricks.

## Prerequisites

- Python 3.8+
- [Great Expectations](https://greatexpectations.io/) (installed via `requirements.txt`)
- Optional: Apache Spark / Databricks for `run_ge.py` (Databricks notebook) and Spark-backed validation

## Installation

```bash
git clone <repository-url>
cd great_expectations_framework
pip install -r requirements.txt
```

## Project structure

```
ge_utils/
  first_configuration.ipynb   # One-time setup: create context, data source, suites, validation definitions
  execute_ge.py               # GreatExpectationsExecute class (local/Spark session; pass spark explicitly)
  run_ge.py                   # Databricks notebook version (uses global spark)
sample_run.ipynb              # Example: run validation using GreatExpectationsExecute
```

- **execute_ge.py**: Use in local Python or in a notebook where you have a `spark` session. Pass `spark` into the constructor when validating Spark tables.
- **run_ge.py**: Databricks notebook that uses the global `spark`; use when running on Databricks.

## Quick start

1. **One-time setup**  
   Run `ge_utils/first_configuration.ipynb` once per project to:
   - Create a File Data Context
   - Add a Pandas data source
   - Define gold table configs (`GOLD_TABLE_CONFIGS`)
   - Build expectation suites and validation definitions

2. **Run validation**  
   Use `sample_run.ipynb` or import `GreatExpectationsExecute` from `ge_utils.execute_ge` (or `ge_utils.run_ge` on Databricks). Fill in:
   - `data_source_name`, `suite_name`, `asset_name`, `batch_def_name`, `expectation_suite_name`, `table_name`
   - Pass `spark` when validating Spark tables (required for `execute_ge.py`)

   Example:

   ```python
   from ge_utils.execute_ge import GreatExpectationsExecute

   runner = GreatExpectationsExecute(
       data_source_name="my_datasource",
       suite_name="my_suite",
       asset_name="my_asset",
       batch_def_name="my_batch_def",
       expectation_suite_name="my_expectation_suite",
       table_name="my_schema.my_table",
       spark=spark,  # required when reading from Spark tables
   )
   runner.run(build_data_docs=True)
   ```

## License

See [LICENSE](LICENSE) if present.
