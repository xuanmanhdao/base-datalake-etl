from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, DateType
from pyspark.sql import functions as F
from entities.base import BaseEntity

class Transaction(BaseEntity):
    domain = "TXN"
    table = "TRANS"
    partition_cols = ["DT"]

    @staticmethod
    def schema():
        return StructType([
            StructField("txn_id", StringType()),
            StructField("account_id", StringType()),
            StructField("amount", DoubleType()),
            StructField("currency", StringType()),
            StructField("event_ts", TimestampType()),
            StructField("DT", DateType()),
            StructField("INGEST_TS", TimestampType()),
        ])

    def txn_id(self): return self.c("txn_id")
    def account_id(self): return self.c("account_id")
    def amount(self): return self.c("amount")
    def currency(self): return self.c("currency")
    def event_ts(self): return self.c("event_ts")
    def dt(self): return self.c("DT")
    def ingest_ts(self): return self.c("INGEST_TS")

    def with_audit(self, df):
        df = self.set(df, "DT", F.to_date(self.event_ts()))
        df = self.set(df, "INGEST_TS", F.current_timestamp())
        return df
