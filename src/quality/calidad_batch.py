"""
Módulo de calidad de datos - Procesamiento Batch.
Proyecto Integrador Big Data - Multas DMQ
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def diagnosticar(df: DataFrame) -> DataFrame:
    """
    Genera indicadores de calidad del dataset de multas.
    """

    return df.agg(
        F.count("*").alias("total_registros"),

        F.countDistinct("id_multa").alias("ids_unicos"),

        F.count_if(
            F.col("valor_multa_usd").isNull()
        ).alias("montos_nulos"),

        F.count_if(
            F.col("velocidad_kmh") > 250
        ).alias("lecturas_anomalas"),

        F.count_if(
            (F.col("estado_pago") == "Anulada") &
            F.col("valor_multa_usd").isNull()
        ).alias("anuladas_sin_valor")
    )


def eliminar_duplicados(df: DataFrame) -> DataFrame:
    """
    Elimina registros duplicados utilizando id_multa
    como identificador único de cada infracción.
    """

    return df.dropDuplicates(["id_multa"])
