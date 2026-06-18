from abc import ABC, abstractmethod
from pyspark.sql import DataFrame, SparkSession
from src.utils.logger import get_logger, log_pipeline_start, log_pipeline_end
from src.utils.delta_utils import append_delta


class BaseIngestor(ABC):
    def __init__(self, spark: SparkSession, source_name: str, target_path: str):
        self.spark = spark
        self.source_name = source_name
        self.target_path = target_path
        self.logger = get_logger(f"bronze.{source_name}")

    @abstractmethod
    def read(self) -> DataFrame:
        """Read raw data from source."""
        ...

    def add_metadata(self, df: DataFrame) -> DataFrame:
        from pyspark.sql import functions as F
        return df.withColumn("_ingested_at", F.current_timestamp()) \
                 .withColumn("_source", F.lit(self.source_name))

    def write(self, df: DataFrame) -> int:
        append_delta(df, self.target_path)
        return df.count()

    def run(self) -> None:
        log_pipeline_start(self.logger, "bronze", self.source_name)
        df = self.read()
        df = self.add_metadata(df)
        rows = self.write(df)
        log_pipeline_end(self.logger, "bronze", self.source_name, rows)
