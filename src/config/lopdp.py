"""Proteccion de datos personales (LOPDP Ecuador): anonimizacion de placas."""
import os
import warnings

from pyspark.sql import functions as F

SAL_DEMO = "dmq-demo-datos-sinteticos"
LONGITUD_HASH = 8


def obtener_sal():
    """Lee la sal desde LOPDP_SALT; si no existe, usa una de demostracion."""
    sal = os.environ.get("LOPDP_SALT")
    if not sal:
        warnings.warn("LOPDP_SALT no definida: se usa la sal de demostracion, "
                      "valida solo para datos sinteticos.")
        sal = SAL_DEMO
    return sal


def hash_placa(columna, sal=None):
    """Expresion Spark: SHA-256 de la placa, truncado a 8 hexadecimales.

    Normaliza antes de calcular: 'pbc-1234' y 'PBC 1234' dan el mismo hash.
    Las placas nulas se mantienen nulas.
    """
    sal = sal or obtener_sal()
    placa = F.regexp_replace(F.upper(F.col(columna)), "[^A-Z0-9]", "")
    return F.substring(F.sha2(F.concat(F.lit(sal), placa), 256), 1, LONGITUD_HASH)


def anonimizar_placas(df, columna="placa", sal=None):
    """Agrega placa_hash y elimina la placa original del DataFrame."""
    return df.withColumn("placa_hash", hash_placa(columna, sal)).drop(columna)
