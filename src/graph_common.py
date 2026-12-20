"""Part 3 - shared settings for the graph scripts: Spark session with GraphFrames, paths, helpers."""
import importlib.util
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
PARQUET_DIR = ROOT / "data" / "parquet"
GRAPH_DIR = ROOT / "part3_graph"
OUT_DIR = ROOT / "output" / "graph"
FIGURES = ROOT / "output" / "figures"
CHECKPOINTS = ROOT / "data" / "checkpoints" / "graph"
PART2_RESULTS = ROOT / "output" / "stream" / "results" 
PART2_TABLE = ROOT / "part2_tables" / "abnormal_windows.csv" 


GRAPHFRAMES_PACKAGE = "io.graphframes:graphframes-spark4_2.13:0.10.1"


def get_graph_spark(app_name: str) -> SparkSession:
    
    package = os.environ.get("GRAPHFRAMES_PACKAGE", GRAPHFRAMES_PACKAGE)
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.session.timeZone", "Europe/Zurich")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if package:
        builder = builder.config("spark.jars.packages", package).config("spark.jars.ivy", str(ROOT / ".ivy2"))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    CHECKPOINTS.mkdir(parents=True, exist_ok=True)
    spark.sparkContext.setCheckpointDir(str(CHECKPOINTS))   
    return spark


def load_part1(module: str):
    """Import a Part 1 script (their names start with a digit) to reuse its settings and queries."""
    path = ROOT / "src" / f"{module}.py"
    spec = importlib.util.spec_from_file_location(f"part1_{module}", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def haversine_km(lat1, lon1, lat2, lon2):
    """Great-circle distance in km between two points, as a Spark column."""
    r = 6371.0
    p1, p2 = F.radians(lat1), F.radians(lat2)
    dphi, dl = F.radians(lat2 - lat1), F.radians(lon2 - lon1)
    a = F.sin(dphi / 2) ** 2 + F.cos(p1) * F.cos(p2) * F.sin(dl / 2) ** 2
    return 2 * r * F.asin(F.sqrt(a))
