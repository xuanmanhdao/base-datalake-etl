from __future__ import annotations
from typing import Iterable, Optional, Dict, Any, List
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

class BaseEntity:
    """Ánh xạ 1 bảng dữ liệu sang class entity.
    - Cung cấp: fqn(), c(), set(), select(), write()
    - Các subclass định nghĩa: domain, table, các getter/setter theo cột nghiệp vụ.
    """
    catalog: str = ""     # vtb_landingzone/vtb_standardizedzone/vtb_curatedzone
    domain: str = ""      # PRF/C360/...
    table: str = ""       # CUSTOMER/...
    partition_cols: List[str] = []  # gợi ý partition Iceberg

    def __init__(self, alias: Optional[str] = None):
        self.alias = alias

    # ---- FQN & Column helpers ----
    def fqn(self, catalog: Optional[str] = None, domain: Optional[str] = None) -> str:
        cat = catalog or self.catalog
        dom = domain or self.domain
        return f"{cat}.{dom}.{self.table}"

    def c(self, name: str):
        return F.col(f"{self.alias}.{name}") if self.alias else F.col(name)

    # ---- DataFrame helpers ----
    def set(self, df: DataFrame, name: str, value_col):
        return df.withColumn(name, value_col)

    def select(self, df: DataFrame, *cols):
        """Chọn các cột dựa trên getter hoặc tên cột."""
        exprs = []
        for colref in cols:
            if callable(colref):
                exprs.append(colref())
            elif isinstance(colref, str):
                exprs.append(self.c(colref))
            else:
                exprs.append(colref)
        return df.select(*exprs)

    def write(self, df: DataFrame, catalog: str, options: Optional[Dict[str, Any]] = None,
              partition_by: Optional[Iterable[str]] = None, overwrite_partitions: bool = False):
        writer = df.writeTo(self.fqn(catalog))
        if options:
            for k, v in options.items():
                writer = writer.option(k, v)
        parts = list(partition_by or self.partition_cols or [])
        for p in parts:
            writer = writer.partitionedBy(p)
        if overwrite_partitions:
            return writer.overwritePartitions()
        return writer.createOrReplace()
