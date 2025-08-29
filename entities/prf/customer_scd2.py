from pyspark.sql.types import StructType, StructField, LongType, StringType, DateType, TimestampType, BooleanType
from pyspark.sql import functions as F
from entities.base import BaseEntity

class CustomerSCD2(BaseEntity):
    domain = "PRF"
    table = "CUSTOMER_SCD2"
    partition_cols = ["EFFECTIVE_FROM"]

    @staticmethod
    def schema():
        return StructType([
            StructField("CUSTOMER_ID", LongType()),
            StructField("FULL_NAME", StringType()),
            StructField("DOB", DateType()),
            StructField("ADDRESS", StringType()),
            StructField("PHONE", StringType()),
            StructField("EFFECTIVE_FROM", TimestampType()),
            StructField("EFFECTIVE_TO", TimestampType()),
            StructField("IS_CURRENT", BooleanType()),
        ])

    def customer_id(self): return self.c("CUSTOMER_ID")
    def full_name(self): return self.c("FULL_NAME")
    def dob(self): return self.c("DOB")
    def address(self): return self.c("ADDRESS")
    def phone(self): return self.c("PHONE")
    def effective_from(self): return self.c("EFFECTIVE_FROM")
    def effective_to(self): return self.c("EFFECTIVE_TO")
    def is_current(self): return self.c("IS_CURRENT")
