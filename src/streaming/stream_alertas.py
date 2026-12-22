"""
Componente de alertas de velocidad - Semana 11.
Responsable: Eduardo Fogacho.

Valida eventos y genera alertas de exceso de velocidad
mediante Spark Structured Streaming.
"""

from pyspark.sql import functions as F

from src.config.spark_schemas import validar_esquema


UMBRAL_ALERTA = 110.0
UMBRAL_CRITICA = 130.0


def validar_eventos(df):
    """Conserva eventos con campos esenciales válidos."""

    validar_esquema(df)

    return df.filter(
        F.col("id_multa").isNotNull()
        & (F.col("id_multa") > 0)
        & F.col("placa_hash").isNotNull()
        & F.col("fecha_hora").isNotNull()
        & F.col("sector_vial").isNotNull()
        & F.col("velocidad_kmh").isNotNull()
        & (~F.isnan(F.col("velocidad_kmh")))
        & F.col("velocidad_kmh").between(0, 250)
    )


def generar_alertas(
    df,
    umbral=UMBRAL_ALERTA,
    umbral_critica=UMBRAL_CRITICA
):
    """Genera y clasifica alertas de exceso de velocidad."""

    if not 0 <= umbral < umbral_critica <= 250:
        raise ValueError("Umbrales de velocidad incorrectos")

    df_validado = validar_eventos(df)

    return (
        df_validado
        .filter(F.col("velocidad_kmh") > umbral)
        .withColumn(
            "nivel_alerta",
            F.when(
                F.col("velocidad_kmh") > umbral_critica,
                F.lit("CRITICA")
            ).otherwise(F.lit("ALTA"))
        )
    )
