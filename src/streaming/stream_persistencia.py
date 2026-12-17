"""
Persistencia continua de alertas en Parquet con checkpoint (Adrián, Semana 11).

Uso normal (con la consulta de Eduardo):
    from src.streaming.stream_persistencia import iniciar_persistencia
    q = iniciar_persistencia(df_alertas)          # df_alertas = salida de stream_alertas.py

Uso aislado (sin el código de Eduardo): leer_alertas_respaldo() construye un Flujo A mínimo.
"""
from pyspark.sql import functions as F

from src.utils.proyecto_utils import CKPT_ALERTAS, REALTIME, STREAM_INPUT, get_schema, normalizar_sector


def leer_alertas_respaldo(spark, umbral=110.0):
    """RESPALDO del Flujo A de Eduardo: readStream + filtro >110 + severidad ALTA/CRITICA."""
    try:  # lectura oficial de James: esquema fijo + maxFilesPerTrigger=1
        from src.config.spark_schemas import leer_stream  # type: ignore
        stream = leer_stream(spark, str(STREAM_INPUT), 1)
    except ImportError:
        stream = (
            spark.readStream.schema(get_schema())      # esquema explícito: nunca inferir en streaming
            .option("maxFilesPerTrigger", 1)
            .json(str(STREAM_INPUT))                   # _tmp_* se ignora (nombre empieza con '_')
        )
    # Mismas categorías que el notebook del ingeniero (nivel_alerta: ALTA / CRITICA).
    # El umbral CRITICA (130 km/h) es provisional: lo define Eduardo.
    return (
        stream.filter(F.col("velocidad_kmh") > umbral)
        .withColumn("nivel_alerta", F.when(F.col("velocidad_kmh") > 130.0, "CRITICA").otherwise("ALTA"))
    )


def iniciar_persistencia(df_alertas, ruta=REALTIME, checkpoint=CKPT_ALERTAS, trigger="2 seconds",
                         particionar=True, nombre="alertas_velocidad"):
    """Sumidero Parquet en modo append, con checkpoint => semántica exactly-once."""
    if particionar:   # mismos nombres de carpeta que datalake/curated (Simon_Bolivar, Ruta_Viva...)
        df_alertas = df_alertas.withColumn("sector_vial", normalizar_sector(F.col("sector_vial")))
    w = (
        df_alertas.writeStream.format("parquet")
        .queryName(nombre)
        .outputMode("append")                          # el sink de archivos solo soporta append
        .option("path", str(ruta))
        .option("checkpointLocation", str(checkpoint))  # offsets + commits (+ state si hay agregaciones)
        .trigger(processingTime=trigger)
    )
    if particionar:
        w = w.partitionBy("sector_vial")
    return w.start()


def auditar_checkpoint(checkpoint=CKPT_ALERTAS, sink=REALTIME):
    """Resumen de metadatos para la revisión: offsets, commits, state y _spark_metadata del sink."""
    from pathlib import Path

    checkpoint, sink = Path(checkpoint), Path(sink)
    out = {}
    for sub in ("metadata", "sources", "offsets", "commits", "state"):
        p = checkpoint / sub
        if p.is_file():
            out[sub] = "archivo"
        elif p.is_dir():
            out[sub] = sorted(x.name for x in p.rglob("*") if x.is_file() and not x.name.startswith("."))[:6] or "(vacío)"
        else:
            out[sub] = "NO EXISTE (normal en consultas sin estado)" if sub == "state" else "NO EXISTE"
    meta = sink / "_spark_metadata"
    out["sink/_spark_metadata"] = len(list(meta.iterdir())) if meta.exists() else 0
    return out
