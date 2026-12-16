"""
Utilidades compartidas de la parte de Adrián (Optimización física, particionamiento,
checkpointing y benchmark). Pensadas para convivir con el trabajo de los demás:
si existen los módulos de James / Emanuel / Eduardo se usan; si no, hay un respaldo
mínimo para poder ejecutar y probar la parte propia de forma aislada.
"""
import io
import json
import os
import platform
import sys
import time
from contextlib import contextmanager, redirect_stdout
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

SEED = 42

# ----------------------------------------------------------------------------- rutas
def raiz_proyecto() -> Path:
    """Raíz del repo, aunque el notebook se ejecute desde notebooks/."""
    if os.getenv("PROJECT_DIR"):
        return Path(os.environ["PROJECT_DIR"]).resolve()
    try:  # misma raíz que usa la configuración de James (src/config/spark_session.py)
        from src.config.spark_session import BASE as _base_james  # type: ignore
        return Path(_base_james).resolve()
    except ImportError:
        pass
    cwd = Path.cwd().resolve()
    return cwd.parent if cwd.name == "notebooks" else cwd


BASE = raiz_proyecto()
RAW = BASE / "datalake" / "raw" / "multas_quito_batch.parquet"
CURATED = BASE / "datalake" / "curated"
QUARANTINE = BASE / "datalake" / "quarantine"
REALTIME = BASE / "datalake" / "realtime" / "alertas_velocidad"
STREAM_INPUT = BASE / "stream_input"
CKPT_ALERTAS = BASE / "checkpoints" / "alertas_velocidad"
BENCH_DIR = BASE / "docs" / "benchmark"
EVIDENCIA = BASE / "docs" / "evidencia"

for _p in (CURATED, QUARANTINE, REALTIME.parent, STREAM_INPUT, CKPT_ALERTAS.parent, BENCH_DIR, EVIDENCIA):
    _p.mkdir(parents=True, exist_ok=True)

# ----------------------------------------------------------------------------- Spark
def detectar_entorno() -> str:
    """'colab' o 'docker' (local). Permite no tener que configurar ENTORNO a mano."""
    return "colab" if ("google.colab" in sys.modules or "COLAB_RELEASE_TAG" in os.environ) else "docker"


def get_spark(app="DMQ-Multas-Adrian", memoria=None, shuffle_partitions=8):
    """
    Usa crear_spark() de James (src/config/spark_session.py): 4g en Colab y 2g en Docker,
    8 particiones de shuffle. Solo si ese módulo no existe se usa un respaldo equivalente.
    """
    try:
        from src.config.spark_session import crear_spark  # type: ignore
        return crear_spark(app_name=app, memoria=memoria, particiones=shuffle_partitions)
    except ImportError:
        pass
    memoria = memoria or ("4g" if detectar_entorno() == "colab" else "2g")
    spark = (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.driver.memory", memoria)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "America/Guayaquil")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ----------------------------------------------------------------------------- esquema
SCHEMA_STREAM = T.StructType([
    T.StructField("id_multa", T.LongType()),
    T.StructField("placa_hash", T.StringType()),
    T.StructField("fecha_hora", T.TimestampType()),
    T.StructField("sector_vial", T.StringType()),
    T.StructField("tipo_infraccion", T.StringType()),
    T.StructField("velocidad_kmh", T.DoubleType()),
    T.StructField("valor_multa_usd", T.DoubleType()),
    T.StructField("estado_pago", T.StringType()),
])


def get_schema():
    """Esquema canónico de James (src/config/spark_schemas.py -> ESQUEMA_MULTAS)."""
    try:
        from src.config.spark_schemas import ESQUEMA_MULTAS  # type: ignore
        return ESQUEMA_MULTAS
    except ImportError:
        return SCHEMA_STREAM


SECTORES = ["Simón Bolívar", "Ruta Viva", "Mariscal Sucre", "Guayasamín", "10 de Agosto", "Maldonado"]
TIPOS = ["Exceso Velocidad", "Pico y Placa", "Semáforo Rojo", "Estacionamiento Indebido"]


def normalizar_sector(col):
    """'Simón Bolívar' -> 'Simon_Bolivar' (nombres de carpeta limpios para partitionBy)."""
    c = F.translate(col, "áéíóúÁÉÍÓÚñÑ", "aeiouAEIOUnN")
    return F.regexp_replace(c, r"\s+", "_")


# ----------------------------------------------------------------------------- respaldo batch
def generar_batch_respaldo(spark, n_filas, destino=RAW):
    """
    RESPALDO del generador de Emanuel (gen_batch_5m.py). Solo se usa si todavía no
    existe datalake/raw/multas_quito_batch.parquet. Misma idea: spark.range + SEED=42.
    """
    sectores = F.array(*[F.lit(s) for s in SECTORES])
    tipos = F.array(*[F.lit(t) for t in TIPOS])
    estados = F.array(*[F.lit(e) for e in ["Pagada", "Pendiente", "Impugnada", "Anulada"]])
    r = lambda k: F.rand(SEED + k)
    df = (
        spark.range(0, n_filas)
        .withColumn("placa_hash", F.substring(F.sha2(F.concat(F.lit("PCH"), (F.col("id") % 400000).cast("string")), 256), 1, 8))
        .withColumn("fecha_hora", (F.lit("2025-01-01 00:00:00").cast("timestamp").cast("long") + (r(1) * 365 * 86400).cast("long")).cast("timestamp"))
        .withColumn("sector_vial", F.element_at(sectores, (r(2) * 6).cast("int") + 1))
        .withColumn("tipo_infraccion", F.element_at(tipos, (r(3) * 4).cast("int") + 1))
        .withColumn("velocidad_kmh", F.when(r(4) < 0.002, F.lit(250.0) + r(5) * 100).otherwise(F.lit(30.0) + r(6) * 110))
        .withColumn("valor_multa_usd", F.when(r(7) < 0.05, F.lit(None).cast("double")).otherwise(F.round(F.lit(46.0) + r(8) * 414, 2)))
        .withColumn("estado_pago", F.element_at(estados, (r(9) * 4).cast("int") + 1))
        .withColumnRenamed("id", "id_multa")
    )
    # ruido: ~1% de duplicados de id_multa
    dup = df.sample(False, 0.01, SEED)
    df = df.unionByName(dup)
    destino.parent.mkdir(parents=True, exist_ok=True)
    df.write.mode("overwrite").parquet(str(destino))


def generar_raw(spark, n_filas):
    """
    Genera datalake/raw/multas_quito_batch.parquet con el generador oficial de Emanuel
    (src/generators/gen_batch_5m.py). Si ese módulo no existe aún, usa el respaldo propio.
    """
    try:
        from src.generators.gen_batch_5m import generar_multas, escribir_parquet  # type: ignore
    except ImportError:
        return generar_batch_respaldo(spark, n_filas)
    return escribir_parquet(generar_multas(spark, n_filas), str(RAW))


def base_limpia(spark):
    """
    Base limpia oficial: pipeline de Eduardo (src/quality/calidad_batch.py -> limpiar_multas):
    deduplicación, cuarentena IQR (>250 km/h), descarte de anuladas e imputación de montos.
    Si ese módulo no existe aún, se aplica una limpieza equivalente mínima.
    """
    df = spark.read.parquet(str(RAW))
    try:
        from src.quality.calidad_batch import limpiar_multas  # type: ignore
        return limpiar_multas(df, str(QUARANTINE / "lecturas_anomalas"))["df_limpio"]
    except ImportError:
        pass
    return (
        df.dropDuplicates(["id_multa"])
        .filter(F.col("estado_pago") != "Anulada")
        .filter(F.col("velocidad_kmh") <= 250.0)
    )


# ----------------------------------------------------------------------------- medición
class Bench:
    """Cronómetro por etapa: t_gen, t_batch, t_write, t_sql  ->  JSON por entorno."""

    def __init__(self, entorno: str, n_filas: int | None = None):
        self.entorno = entorno
        self.n_filas = n_filas
        self.tiempos = {}

    @contextmanager
    def medir(self, etapa: str):
        t0 = time.perf_counter()
        yield
        self.tiempos[etapa] = round(time.perf_counter() - t0, 3)
        print(f"[bench] {etapa}: {self.tiempos[etapa]} s")

    def guardar(self, spark=None):
        info = {
            "entorno": self.entorno,
            "n_filas": self.n_filas,
            "tiempos_s": self.tiempos,
            "cpu_logicas": os.cpu_count(),
            "so": platform.platform(),
            "python": platform.python_version(),
        }
        if spark is not None:
            info["spark"] = spark.version
            info["driver_memory"] = spark.sparkContext.getConf().get("spark.driver.memory", "default")
            info["shuffle_partitions"] = spark.conf.get("spark.sql.shuffle.partitions")
        try:
            info["ram_total_gb"] = round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1e9, 1)
        except Exception:
            pass
        ruta = BENCH_DIR / f"bench_{self.entorno}.json"
        ruta.write_text(json.dumps(info, indent=2, ensure_ascii=False))
        print("Guardado:", ruta)
        return info


def tabla_benchmark():
    """Une los JSON de cada entorno (colab, docker) en una tabla comparativa."""
    import pandas as pd

    filas = []
    for f in sorted(BENCH_DIR.glob("bench_*.json")):
        d = json.loads(f.read_text())
        filas.append({"Entorno": d["entorno"], "Filas": d.get("n_filas"), "CPU": d.get("cpu_logicas"),
                      "RAM (GB)": d.get("ram_total_gb"), "Driver mem": d.get("driver_memory"), **d["tiempos_s"]})
    return pd.DataFrame(filas)


def capturar_explain(df, modo="formatted", archivo=None):
    """df.explain() imprime por stdout; aquí se captura para guardarlo como evidencia."""
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(modo)
    txt = buf.getvalue()
    if archivo:
        (EVIDENCIA / archivo).write_text(txt)
    return txt


def arbol(ruta, max_archivos=3):
    """Imitación de `tree` para mostrar la jerarquía sector_vial=... en el notebook."""
    ruta = Path(ruta)
    print(ruta.relative_to(BASE) if ruta.is_relative_to(BASE) else ruta)
    for d in sorted(p for p in ruta.iterdir() if p.is_dir() and not p.name.startswith("_")):
        files = sorted(f for f in d.iterdir() if f.is_file() and not f.name.startswith((".", "_")))
        mb = sum(f.stat().st_size for f in files) / 1e6
        print(f"  ├── {d.name}/   ({len(files)} archivo(s), {mb:.1f} MB)")
        for f in files[:max_archivos]:
            print(f"  │     └── {f.name[:60]}")
    for f in sorted(ruta.iterdir()):
        if f.is_file() and not f.name.startswith("."):
            print(f"  └── {f.name}")


def tamano_mb(ruta):
    return round(sum(f.stat().st_size for f in Path(ruta).rglob("*") if f.is_file()) / 1e6, 1)
