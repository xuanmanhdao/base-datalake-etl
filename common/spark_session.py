from copy import deepcopy
from pathlib import Path
import yaml
from pyspark.sql import SparkSession

def _load_yaml(p):
    if not p:
        return {}
    path = Path(p)
    return yaml.safe_load(path.read_text()) if path.exists() else {}

def _deep_merge(a: dict, b: dict) -> dict:
    out = deepcopy(a or {})
    for k, v in (b or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out

def _flatten(prefix: str, d: dict):
    for k, v in d.items():
        key = f"{prefix}.{k}" if prefix else k
        if isinstance(v, dict):
            yield from _flatten(key, v)
        else:
            yield key, v

def build_spark(env_yaml: str,
                spark_common_yaml: str,
                spark_override_yaml: str | None = None,
                app_name: str | None = None) -> SparkSession:
    # env_yaml để mở rộng nếu cần
    _ = _load_yaml(env_yaml)
    sp_common = _load_yaml(spark_common_yaml)
    sp_override = _load_yaml(spark_override_yaml)
    sp_cfg = _deep_merge(sp_common, sp_override)

    spark_keyspace = sp_cfg.get("spark", {})
    app = app_name or spark_keyspace.get("app_name", "VTB-App")
    b = SparkSession.builder.appName(app)

    for key, val in _flatten("spark", spark_keyspace):
        b = b.config(key, str(val))

    return b.getOrCreate()
