"""Ventanas temporales con watermark sobre la telemetria en vivo (Aaron, Semana 11).

Flujo B del hito v2-streaming: agrupa las multas que llegan a stream_input/ en
ventanas tumbling de 10 segundos por sector vial, usando fecha_hora como tiempo
del evento, y tolera datos tardios hasta 10 segundos con un watermark.
"""
from pyspark.sql import functions as F

VENTANA = "10 seconds"
WATERMARK = "10 seconds"


def ventanas_por_sector(flujo):
    """Ventanas tumbling de 10 s por sector, con watermark de 10 s sobre fecha_hora."""
    return (
        flujo.withWatermark("fecha_hora", WATERMARK)
        .groupBy(F.window("fecha_hora", VENTANA).alias("ventana"), "sector_vial")
        .agg(
            F.count("*").alias("n_multas"),
            F.round(F.sum("valor_multa_usd"), 2).alias("impacto_usd"),
            F.round(F.avg("valor_multa_usd"), 2).alias("valor_promedio_usd"),
        )
        .select(
            F.col("ventana.start").alias("inicio"),
            F.col("ventana.end").alias("fin"),
            "sector_vial", "n_multas", "impacto_usd", "valor_promedio_usd",
        )
    )


def iniciar_ventanas(df_ventanas, checkpoint, nombre="resumen_ventanas", trigger="2 seconds"):
    """Escribe las ventanas cerradas en una tabla en memoria (modo append).

    En modo append cada ventana sale una sola vez, cuando el watermark la cierra,
    y Spark puede borrar su estado. En modo complete el estado creceria sin limite.
    """
    return (
        df_ventanas.writeStream.format("memory").queryName(nombre)
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=trigger)
        .start()
    )


def resumen_progreso(progreso):
    """Extrae de lastProgress las metricas que pide el plan."""
    if not progreso:
        return None
    estado = (progreso.get("stateOperators") or [{}])[0]
    return {
        "batchId": progreso["batchId"],
        "filas_entrada": progreso["numInputRows"],
        "filas_por_segundo": round(progreso.get("processedRowsPerSecond", 0.0), 1),
        "latencia_ms": progreso["durationMs"].get("triggerExecution"),
        "watermark": progreso.get("eventTime", {}).get("watermark"),
        "filas_en_estado": estado.get("numRowsTotal"),
        "descartadas_por_watermark": estado.get("numRowsDroppedByWatermark"),
    }
