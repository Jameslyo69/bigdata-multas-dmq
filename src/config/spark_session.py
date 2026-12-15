"""Configuracion central de Spark y rutas del Data Lake (Proyecto Multas DMQ)."""
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

SEED = 42

# Raiz del repositorio: funciona igual en Colab y en Docker
BASE = Path(__file__).resolve().parents[2]
RAW = str(BASE / "datalake" / "raw")
QUARANTINE = str(BASE / "datalake" / "quarantine")
CURATED = str(BASE / "datalake" / "curated")
STREAM_INPUT = str(BASE / "stream_input")
CHECKPOINTS = str(BASE / "checkpoints")


def en_colab():
    """Devuelve True si el codigo se ejecuta en Google Colab."""
    return "google.colab" in sys.modules or "COLAB_RELEASE_TAG" in os.environ


def crear_spark(app_name="MultasDMQ", memoria=None, particiones=8):
    """Crea la SparkSession del equipo.

    memoria: 4g en Colab y 2g en Docker/local, salvo que se indique otra
             o se defina la variable de entorno SPARK_MEMORIA.
    particiones: particiones usadas en cada shuffle (groupBy, join, etc.).
    """
    if memoria is None:
        memoria = os.environ.get("SPARK_MEMORIA", "4g" if en_colab() else "2g")

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", memoria)
        .config("spark.sql.shuffle.partitions", str(particiones))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone", "America/Guayaquil")
        .config("spark.ui.port", "4040")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def mostrar_config(spark):
    """Imprime la configuracion activa, util como evidencia del informe."""
    print("Entorno      :", "Google Colab" if en_colab() else "Docker / local")
    print("Spark        :", spark.version)
    print("Nucleos      :", spark.sparkContext.defaultParallelism)
    for clave in (
        "spark.driver.memory",
        "spark.sql.shuffle.partitions",
        "spark.sql.adaptive.enabled",
        "spark.sql.parquet.compression.codec",
        "spark.sql.session.timeZone",
    ):
        print(f"{clave:<37}: {spark.conf.get(clave)}")
