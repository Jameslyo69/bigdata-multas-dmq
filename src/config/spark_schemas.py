"""Esquema canonico de las multas: 8 campos, comun para batch y streaming."""
from pyspark.sql.types import (
    DoubleType, LongType, StringType, StructField, StructType, TimestampType,
)

ESQUEMA_MULTAS = StructType([
    StructField("id_multa", LongType()),
    StructField("placa_hash", StringType()),
    StructField("fecha_hora", TimestampType()),
    StructField("sector_vial", StringType()),
    StructField("tipo_infraccion", StringType()),
    StructField("velocidad_kmh", DoubleType()),
    StructField("valor_multa_usd", DoubleType()),
    StructField("estado_pago", StringType()),
])


def validar_esquema(df):
    """Comprueba nombres y tipos; lanza ValueError si algo no coincide."""
    esperado = {c.name: c.dataType.simpleString() for c in ESQUEMA_MULTAS}
    recibido = dict(df.dtypes)
    errores = [
        f"{campo}: se esperaba {tipo} y llego {recibido.get(campo, 'nada')}"
        for campo, tipo in esperado.items() if recibido.get(campo) != tipo
    ]
    errores += [f"{campo}: campo no previsto" for campo in recibido if campo not in esperado]
    if errores:
        raise ValueError("Esquema incorrecto -> " + "; ".join(errores))
    return df


def leer_stream(spark, ruta, archivos_por_lote=1):
    """Lee los JSON de los fotorradares con el esquema fijo, sin inferirlo."""
    return (
        spark.readStream
        .schema(ESQUEMA_MULTAS)
        .option("maxFilesPerTrigger", archivos_por_lote)
        .json(ruta)
    )
