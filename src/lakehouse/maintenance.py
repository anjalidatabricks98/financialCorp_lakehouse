"""Delta table maintenance: OPTIMIZE + ZORDER, then VACUUM. Tables are listed in configs/maintenance.yml."""
from lakehouse.config import load_yaml


def run_maintenance(spark, catalog: str) -> None:
    settings = load_yaml("maintenance.yml")
    for item in settings["tables"]:
        table = f"{catalog}.{item['table']}"
        columns = ", ".join(item["zorder"])
        spark.sql(f"OPTIMIZE {table} ZORDER BY ({columns})")
        spark.sql(f"VACUUM {table} RETAIN {settings['retain_hours']} HOURS")
        print(f"done: {table}")
