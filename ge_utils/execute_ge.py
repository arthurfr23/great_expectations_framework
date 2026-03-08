import great_expectations as gx
import great_expectations.expectations as gxe
from great_expectations.validator.validator import Validator
from great_expectations.checkpoint import UpdateDataDocsAction
from great_expectations.exceptions import DataContextError



class GreatExpectationsExecute:

    def __init__ (self, 
                  data_source_name, 
                  suite_name, 
                  asset_name, 
                  batch_def_name, 
                  expectation_suite_name, 
                  table_name,
                  spark=None,
                  context_mode: str = "file",
                  success: bool = False,
                  status: str = "OK"
                  ):
        
        self.data_source_name = data_source_name
        self.suite_name = suite_name
        self.asset_name = asset_name
        self.batch_def_name = batch_def_name
        self.expectation_suite_name = expectation_suite_name
        self.table_name = table_name
        self.spark = spark
        self.context = gx.get_context(mode=context_mode)
        self.success = success
        self.status = status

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
            self.table = self.spark.table(self.table_name)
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
        if not self.success:
            raise ValueError(
                f"GE validation failed for {self.asset_name}. "
                f"See full result in result / Data Docs."
            )
        return self.status
            
    def _execute(self):
        validation_definition_name = self.expectation_suite_name.replace("_suite", "_validation")
        vd = self.context.validation_definitions.get(validation_definition_name)
        df_spark = self.spark.read.table(self.asset_name)
        df = df_spark.toPandas()
        batch_parameters = {"dataframe": df}
        result = vd.run(batch_parameters=batch_parameters)
        self.success = result.get("success", False) if isinstance(result, dict) else getattr(result, "success", False)
        self.status = "OK" if self.success else "FAILED"
        print(f"{self.asset_name}: validation {self.status}")


    def _build_data_docs(self):
        docs = self.context.build_data_docs()
        if docs:
            for site_name, path in docs.items():
                print(f"Data Docs ({site_name}): {path}")
        else:
            print("No Data Docs site configured. Check great_expectations.yml.")



