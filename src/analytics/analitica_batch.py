"""Analitica por lotes de las multas limpias (Aaron, hito v1-batch).

Calcula, por sector vial y tipo de infraccion, cuanto se multo, cuanto se
cobro, el valor promedio y el numero de multas. La misma consulta se resuelve
con la API de DataFrames y con SparkSQL para comprobar que coinciden.

Las multas 'Anulada' se excluyen: no generan ingresos.
  - total_emitido_usd: suma del valor de las multas no anuladas.
  - total_recaudado_usd: suma solo de las multas 'Pagada'.
"""
import io
import statistics
import time
from contextlib import redirect_stdout

from pyspark.sql import functions as F

VISTA = "multas_limpias"


def no_anulada():
    """Condicion: la multa no esta anulada."""
    return F.col("estado_pago") != "Anulada"


def pagada():
    """Condicion: la multa esta pagada."""
    return F.col("estado_pago") == "Pagada"


def indicadores():
    """Las cuatro columnas que se calculan en cada grupo."""
    return [
        F.round(F.sum("valor_multa_usd"), 2).alias("total_emitido_usd"),
        F.round(F.sum(F.when(pagada(), F.col("valor_multa_usd")).otherwise(0)), 2)
        .alias("total_recaudado_usd"),
        F.round(F.avg("valor_multa_usd"), 2).alias("valor_promedio_usd"),
        F.count("*").alias("n_multas"),
    ]


def resumen_dataframe(df, columnas=("sector_vial", "tipo_infraccion")):
    """Agregacion con la API de DataFrames.

    filter es una transformacion narrow; groupBy y orderBy son wide (shuffle).
    """
    return (
        df.filter(no_anulada())
        .groupBy(*columnas)
        .agg(*indicadores())
        .orderBy(F.desc("total_recaudado_usd"))
    )


CONSULTA_SQL = f"""
SELECT sector_vial,
       tipo_infraccion,
       ROUND(SUM(valor_multa_usd), 2) AS total_emitido_usd,
       ROUND(SUM(CASE WHEN estado_pago = 'Pagada' THEN valor_multa_usd ELSE 0 END), 2)
           AS total_recaudado_usd,
       ROUND(AVG(valor_multa_usd), 2) AS valor_promedio_usd,
       COUNT(*) AS n_multas
FROM {VISTA}
WHERE estado_pago <> 'Anulada'
GROUP BY sector_vial, tipo_infraccion
ORDER BY total_recaudado_usd DESC
"""


def resumen_sql(spark, df):
    """La misma agregacion escrita en SparkSQL sobre una vista temporal."""
    df.createOrReplaceTempView(VISTA)
    return spark.sql(CONSULTA_SQL)


def porcentaje_cobro(resumen):
    """Agrega el porcentaje de lo emitido que efectivamente se cobro."""
    return resumen.withColumn(
        "pct_cobrado",
        F.round(100 * F.col("total_recaudado_usd") / F.col("total_emitido_usd"), 1),
    )


def misma_respuesta(df_a, df_b):
    """True si los dos resultados tienen exactamente las mismas filas."""
    return df_a.exceptAll(df_b).count() == 0 and df_b.exceptAll(df_a).count() == 0


def medir(crear_consulta, repeticiones=3):
    """Mide una consulta; devuelve (filas, mediana en segundos, todos los tiempos).

    crear_consulta es una funcion que arma la consulta desde cero. Se arma
    una nueva en cada repeticion porque Spark reutiliza el shuffle de una
    consulta ya ejecutada, y eso falsearia el tiempo. Definir la consulta no
    ejecuta nada (evaluacion perezosa): el tiempo real empieza con collect().
    Devuelve la mediana, para que la primera ejecucion (mas lenta) no domine.
    """
    tiempos = []
    for _ in range(repeticiones):
        consulta = crear_consulta()
        inicio = time.perf_counter()
        filas = consulta.collect()
        tiempos.append(time.perf_counter() - inicio)
    return filas, statistics.median(tiempos), tiempos


def texto_plan(df, modo="formatted"):
    """Devuelve el plan fisico de .explain() como texto, para guardarlo."""
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        df.explain(modo)
    return buffer.getvalue()


def operadores_clave(plan):
    """Resumen del plan: el arbol de operadores y las lineas que muestran
    el filtro empujado a la lectura (narrow) y los shuffles (wide)."""
    arbol = plan.split("\n\n")[0]
    claves = ("PushedFilters", "Arguments: hashpartitioning", "Arguments: rangepartitioning")
    detalles = [linea for linea in plan.splitlines() if linea.startswith(claves)]
    return arbol + "\n\n" + "\n".join(detalles)
