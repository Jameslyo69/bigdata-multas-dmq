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


def calcular_iqr(
    df: DataFrame,
    columna: str = "velocidad_kmh"
) -> dict:
    """
    Calcula los cuartiles, el rango intercuartílico
    y los límites estadísticos de una variable numérica.
    """

    cuantiles = df.approxQuantile(
        columna,
        [0.25, 0.75],
        0.001
    )

    if len(cuantiles) != 2:
        raise ValueError("No existen datos suficientes para calcular IQR.")

    q1, q3 = cuantiles

    iqr = q3 - q1

    return {
        "q1": q1,
        "q3": q3,
        "iqr": iqr,
        "limite_inferior": q1 - 1.5 * iqr,
        "limite_superior": q3 + 1.5 * iqr
    }


def detectar_outliers(
    df: DataFrame,
    resultado_iqr: dict,
    columna: str = "velocidad_kmh"
) -> DataFrame:
    """
    Identifica registros fuera de los límites
    estadísticos establecidos mediante IQR.
    """

    return df.filter(
        (F.col(columna) < resultado_iqr["limite_inferior"]) |
        (F.col(columna) > resultado_iqr["limite_superior"])
    )


def separar_cuarentena(
    df: DataFrame,
    umbral: float = 250
) -> tuple[DataFrame, DataFrame]:
    """
    Separa las lecturas anómalas del sensor de los
    registros que continúan en el pipeline de calidad.
    """

    df_cuarentena = df.filter(
        F.col("velocidad_kmh") > umbral
    )

    df_validos = df.filter(
        F.col("velocidad_kmh") <= umbral
    )

    return df_validos, df_cuarentena


def guardar_cuarentena(
    df: DataFrame,
    ruta: str
) -> None:
    """
    Almacena las lecturas anómalas en formato Parquet
    dentro de la capa QUARANTINE del Data Lake.
    """

    df.write.mode("overwrite").parquet(ruta)


def descartar_anuladas(
    df: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """
    Descarta exclusivamente las multas anuladas
    cuyo valor monetario es nulo.
    """

    condicion_descarte = (
        (F.col("estado_pago") == "Anulada") &
        F.col("valor_multa_usd").isNull()
    )

    df_descartados = df.filter(condicion_descarte)
    df_filtrados = df.filter(~condicion_descarte)

    return df_filtrados, df_descartados
