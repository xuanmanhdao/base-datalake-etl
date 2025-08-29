from pyspark.sql.types import StructType, StructField, LongType, StringType, DateType, TimestampType
from pyspark.sql import functions as F
from entities.base import BaseEntity

class Customer(BaseEntity):
    domain = "PRF"
    table = "CUSTOMER"
    partition_cols = ["DT"]

    @staticmethod
    def schema():
        return StructType([
            StructField("CUSTOMER_ID", LongType()),
            StructField("FULL_NAME", StringType()),
            StructField("DOB", DateType()),
            StructField("ADDRESS", StringType()),
            StructField("PHONE", StringType()),
            StructField("INGEST_TS", TimestampType()),
            StructField("SRC_SYSTEM", StringType()),
            StructField("DT", DateType()),
        ])

    # getters (Column expressions)
    def customer_id(self): return self.c("CUSTOMER_ID")
    def full_name(self): return self.c("FULL_NAME")
    def dob(self): return self.c("DOB")
    def address(self): return self.c("ADDRESS")
    def phone(self): return self.c("PHONE")
    def ingest_ts(self): return self.c("INGEST_TS")
    def src_system(self): return self.c("SRC_SYSTEM")
    def dt(self): return self.c("DT")

    # setters
    def set_full_name(self, df, value_col): return self.set(df, "FULL_NAME", value_col)

    # utilities
    def with_audit(self, df, src_system: str):
        df = self.set(df, "INGEST_TS", F.current_timestamp())
        df = self.set(df, "SRC_SYSTEM", F.lit(src_system))
        df = self.set(df, "DT", F.to_date(F.current_timestamp()))
        return df
