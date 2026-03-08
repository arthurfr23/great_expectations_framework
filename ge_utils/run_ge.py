# Databricks notebook source
# MAGIC %pip install great_expectations

# COMMAND ----------

# MAGIC %pip install -U "typing_extensions>=4.12"  # can be >=4.13/4.14 as well
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import great_expectations as gx
import great_expectations.expectations as gxe
from great_expectations.validator.validator import Validator
from great_expectations.checkpoint import UpdateDataDocsAction
from great_expectations.exceptions import DataContextError

# COMMAND ----------

class GreatExpectationsExecute:

    def __init__ (self, 
                  data_source_name, 
                  suite_name, 
                  asset_name, 
                  batch_def_name, 
                  expectation_suite_name, 
                  table_name,
                  context_mode: str = "file"):
        
        self.data_source_name = data_source_name
        self.suite_name = suite_name
        self.asset_name = asset_name
        self.batch_def_name = batch_def_name
        self.expectation_suite_name = expectation_suite_name
        self.table_name = table_name
        self.context = gx.get_context(mode=context_mode)

    def data_source_name_check (self):
        try:
            self.data_source = self.context.data_sources.get(self.data_source_name)
        except Exception:
            print("Data source not found")
            raise

    def suite_name_check (self):
        try:
            self.suite = self.context.suites.get(self.suite_name)
        except Exception:
            print("Suite not found")
            raise

    def asset_name_check (self):
        try:
            self.asset = self.data_source.get_asset(self.asset_name)

        except Exception:
            print("Asset not found")
            raise
    
    def batch_def_name_check (self):
        try:
            self.asset.get_batch_definition(self.batch_def_name)
            
        except Exception:
            print("Batch definition not found")
            raise

    def expectation_suite_name_check (self):
        try:
            self.suite = self.context.suites.get(self.expectation_suite_name)
        except Exception:
            print("Expectation suite not found")
            raise
            
    def table_name_check (self):
        try:
            self.table = spark.table(self.table_name)
        except Exception:
            print("Table not found")
            raise

    def run(self, build_data_docs: bool = False):
        """Run all checks in order and then run validation.

        Args:
            build_data_docs: If True, calls _build_data_docs() after validation.
        """
        self.data_source_name_check()
        self.suite_name_check()
        self.asset_name_check()
        self.batch_def_name_check()
        self.expectation_suite_name_check()
        self.table_name_check()
        self._execute()
        if build_data_docs:
            self._build_data_docs()
            
    def _execute(self):
        validation_definition_name = self.expectation_suite_name.replace("_suite", "_validation")
        vd = self.context.validation_definitions.get(validation_definition_name)
        df_spark = spark.read.table(self.asset_name)
        df = df_spark.toPandas()
        batch_parameters = {"dataframe": df}
        result = vd.run(batch_parameters=batch_parameters)
        success = result.get("success", False) if isinstance(result, dict) else getattr(result, "success", False)
        status = "OK" if success else "FAILED"
        print(f"{self.asset_name}: validation {status}")
        if not success:
            raise ValueError(
                f"GE validation failed for {self.asset_name}. "
                f"See full result in result / Data Docs."
            )
        return status

    def _build_data_docs(self):
        docs = self.context.build_data_docs()
        if docs:
            for site_name, path in docs.items():
                print(f"Data Docs ({site_name}): {path}")
                print(f"Open in browser: file://{path}")
        else:
            print("No Data Docs site configured. Check great_expectations.yml.")



# COMMAND ----------

runner = GreatExpectationsExecute(
    data_source_name="",
    suite_name="",
    asset_name="",
    batch_def_name="",
    expectation_suite_name="",
    table_name=""
)

runner.run(build_data_docs=True)
