from abc import ABC, abstractmethod
from pyspark.sql import DataFrame, SparkSession
from src.utils.logger import get_logger, log_pipeline_start, log_pipeline_end
from src.utils.delta_utils import upsert_delta


class BaseTransformer(ABC):
    def __init__(self, spark: SparkSession, table_name: str, source_path: str,
                 target_path: str, merge_keys: list[str]):
        self.spark = spark
        self.table_name = table_name
        self.source_path = source_path
        self.target_path = target_path
        self.merge_keys = merge_keys
        self.logger = get_logger(f"silver.{table_name}")

    def read_bronze(self) -> DataFrame:
        return self.spark.read.format("delta").load(self.source_path)

    @abstractmethod
    def transform(self, df: DataFrame) -> DataFrame:
        """Apply cleansing and standardization logic."""
        ...

    def write(self, df: DataFrame) -> int:
        upsert_delta(self.spark, df, self.target_path, self.merge_keys)
        return df.count()

    def run(self) -> None:
        log_pipeline_start(self.logger, "silver", self.table_name)
        df = self.read_bronze()
        df = self.transform(df)
        rows = self.write(df)
        log_pipeline_end(self.logger, "silver", self.table_name, rows)
