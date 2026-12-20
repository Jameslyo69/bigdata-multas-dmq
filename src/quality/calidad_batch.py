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


def calcular_medianas(df: DataFrame) -> DataFrame:
    """
    Calcula la mediana aproximada del valor monetario
    por tipo de infracción.
    """

    return (
        df.groupBy("tipo_infraccion")
        .agg(
            F.percentile_approx(
                "valor_multa_usd",
                0.5,
                10000
            ).alias("mediana_tipo")
        )
    )


def imputar_montos(df: DataFrame) -> DataFrame:
    """
    Aplica imputación condicional por gravedad
    y mediana por tipo de infracción.
    """

    df_medianas = calcular_medianas(df)

    # Identificar los montos faltantes para auditoría
    df_preparado = df.withColumn(
        "valor_imputado",
        F.col("valor_multa_usd").isNull()
    )

    # Unión optimizada mediante Broadcast Join
    df_preparado = df_preparado.join(
        F.broadcast(df_medianas),
        on="tipo_infraccion",
        how="left"
    )

    # Aplicar imputación condicional
    df_imputado = df_preparado.withColumn(
        "valor_multa_usd",

        # Conservar los montos existentes
        F.when(
            F.col("valor_multa_usd").isNotNull(),
            F.col("valor_multa_usd")
        )

        # Reconstruir el monto según la velocidad
        .when(
            (F.col("tipo_infraccion") == "Exceso Velocidad") &
            F.col("velocidad_kmh").between(90, 140),

            F.round(
                150 + (
                    (F.col("velocidad_kmh") - 90) / 50
                ) * 310,
                2
            )
        )

        # Imputar mediante la mediana por categoría
        .otherwise(
            F.round(F.col("mediana_tipo"), 2)
        )
    )

    return df_imputado.drop("mediana_tipo")


def limpiar_multas(
    df_raw: DataFrame,
    ruta_cuarentena: str,
    umbral: float = 250
) -> dict:
    """
    Ejecuta el pipeline integral de calidad de datos.

    Retorna el DataFrame limpio, los datos de auditoría
    y las métricas del procesamiento.
    """

    from src.config.spark_schemas import (
        ESQUEMA_MULTAS,
        validar_esquema
    )

    # 1. Validar el esquema de entrada
    df_raw = validar_esquema(df_raw)

    # 2. Diagnóstico inicial
    inicial = diagnosticar(df_raw).first().asDict()

    # 3. Deduplicación distribuida
    df_unicos = eliminar_duplicados(df_raw).cache()
    total_unicos = df_unicos.count()

    # 4. Detección estadística de anomalías
    resultado_iqr = calcular_iqr(df_unicos)

    df_outliers = detectar_outliers(
        df_unicos,
        resultado_iqr
    )

    total_outliers = df_outliers.count()

    # 5. Separación y persistencia de cuarentena
    df_validos, df_cuarentena = separar_cuarentena(
        df_unicos,
        umbral
    )

    total_cuarentena = df_cuarentena.count()

    guardar_cuarentena(
        df_cuarentena,
        ruta_cuarentena
    )

    # 6. Descarte inteligente
    df_filtrados, df_descartados = descartar_anuladas(
        df_validos
    )

    total_descartados = df_descartados.count()

    # 7. Imputación condicional
    df_auditoria = imputar_montos(
        df_filtrados
    ).cache()

    total_imputados = df_auditoria.filter(
        F.col("valor_imputado")
    ).count()

    # 8. Recuperar el contrato original
    df_limpio = validar_esquema(
        df_auditoria.select(
            *ESQUEMA_MULTAS.fieldNames()
        )
    )

    # 9. Diagnóstico final
    final = diagnosticar(df_limpio).first().asDict()

    duplicados = (
        inicial["total_registros"] - total_unicos
    )

    # 10. Consolidar indicadores de calidad
    metricas = {
        "total_raw": inicial["total_registros"],
        "total_unicos": total_unicos,
        "duplicados_eliminados": duplicados,
        "total_outliers_iqr": total_outliers,
        "total_cuarentena": total_cuarentena,
        "total_descartados": total_descartados,
        "total_imputados": total_imputados,
        "total_limpios": final["total_registros"],
        "montos_nulos_finales": final["montos_nulos"]
    }

    # 11. Validar la conservación de registros
    assert inicial["total_registros"] == (
        final["total_registros"] +
        duplicados +
        total_cuarentena +
        total_descartados
    )

    # 12. Validar la calidad final
    assert final["total_registros"] == final["ids_unicos"]
    assert final["montos_nulos"] == 0
    assert final["anuladas_sin_valor"] == 0

    assert df_limpio.filter(
        F.col("velocidad_kmh") > umbral
    ).count() == 0

    # Validar la persistencia de cuarentena
    assert df_raw.sparkSession.read.parquet(
        ruta_cuarentena
    ).count() == total_cuarentena

    # Liberar la caché intermedia
    df_unicos.unpersist()

    # 13. Retornar los resultados del pipeline
    return {
        "df_limpio": df_limpio,
        "df_auditoria": df_auditoria,
        "df_cuarentena": df_cuarentena,
        "df_descartados": df_descartados,
        "iqr": resultado_iqr,
        "diagnostico_inicial": inicial,
        "diagnostico_final": final,
        "metricas": metricas
    }
