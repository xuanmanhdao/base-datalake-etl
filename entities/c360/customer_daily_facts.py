from entities.base import BaseEntity
from pyspark.sql import functions as F
class CustomerDailyFacts(BaseEntity):
    domain = "C360"
    table  = "CUSTOMER_DAILY_FACTS"
    partition_cols = ["DT"]
    def dt(self):           return self.c("DT")
    def customer_cnt(self): return self.c("CUSTOMER_CNT")
    def from_customer_df(self, cust_df, dt_col, id_col):
        return cust_df.groupBy(dt_col).agg(F.countDistinct(id_col).alias("CUSTOMER_CNT"))
