"""Generador sintetico de multas (hito v1-batch, semana 10).

Crea en datalake/raw una muestra de 100 000 filas y el historico de 5 000 000,
con ruido controlado para probar la limpieza. Los patrones (horas pico, estado
de pago, valores) son supuestos del simulador, no datos reales de Quito.

Uso, desde la raiz del repositorio:
    python -m src.generators.gen_batch_5m
    python -m src.generators.gen_batch_5m --solo-muestra
"""
import argparse
import time

from pyspark.sql import functions as F

from src.config.lopdp import anonimizar_placas
from src.config.spark_schemas import ESQUEMA_MULTAS, validar_esquema
from src.config.spark_session import RAW, SEED, crear_spark, mostrar_config

FILAS_MUESTRA = 100_000
FILAS_BATCH = 5_000_000
RUTA_MUESTRA = f"{RAW}/multas_quito_muestra_100k.parquet"
RUTA_BATCH = f"{RAW}/multas_quito_batch.parquet"
PARTICIONES = 8
N_VEHICULOS = 500_000

# Ruido controlado
PROP_DUPLICADOS = 0.01
PROP_NULOS = 0.05
PROP_FALLO_SENSOR = 0.005
PROP_ANULADA = 0.08

# Anio 2025 completo, en hora de Ecuador
FECHA_INICIO = "2025-01-01 00:00:00"
DIAS = 365
DIA_SEMANA_INICIO = 2  # el 2025-01-01 fue miercoles (lunes = 0)

HORAS_PICO = [6, 7, 8, 9, 16, 17, 18, 19]
PESO_HORA_PICO = 3  # en dia laborable, una hora pico pesa el triple que otra

SECTORES = {
    "Simón Bolívar": 0.26, "Mariscal Sucre": 0.20, "Ruta Viva": 0.18,
    "10 de Agosto": 0.14, "Maldonado": 0.12, "Guayasamín": 0.10,
}

# Pico y Placa solo se sanciona en horas pico de dias laborables
TIPOS_EN_PICO = {
    "Exceso Velocidad": 0.30, "Pico y Placa": 0.35,
    "Semáforo Rojo": 0.20, "Estacionamiento": 0.15,
}
TIPOS_FUERA_DE_PICO = {
    "Exceso Velocidad": 0.50, "Semáforo Rojo": 0.28, "Estacionamiento": 0.22,
}

# tipo: (valor minimo, valor maximo, prob. base de pago, prob. base de impugnacion)
REGLAS_TIPO = {
    "Exceso Velocidad": (150.0, 460.0, 0.55, 0.10),
    "Pico y Placa": (70.0, 200.0, 0.62, 0.05),
    "Semáforo Rojo": (140.0, 300.0, 0.58, 0.08),
    "Estacionamiento": (46.0, 120.0, 0.68, 0.04),
}
ESTADOS = ["Pagada", "Pendiente", "Impugnada", "Anulada"]

# La multa mas cara baja el pago 25 puntos y sube la impugnacion 8
EFECTO_VALOR_PAGO = 0.25
EFECTO_VALOR_IMPUGNA = 0.08


def azar(etiqueta):
    """Numero entre 0 y 1 que depende solo de SEED, la etiqueta y el id.

    F.rand(SEED) cambia con el numero de particiones; este hash no, y por eso
    Colab y Docker generan exactamente las mismas multas.
    """
    modulo = 2**31 - 1
    return F.pmod(F.xxhash64(F.lit(SEED), F.lit(etiqueta), F.col("id")), F.lit(modulo)) / modulo


def elegir(sorteo, pesos):
    """Elige una clave de 'pesos' (valor -> peso) segun el sorteo entre 0 y 1."""
    valores, total, acumulado = list(pesos), sum(pesos.values()), 0
    expresion = F
    for valor in valores[:-1]:
        acumulado += pesos[valor] / total
        expresion = expresion.when(sorteo < acumulado, valor)
    return expresion.otherwise(valores[-1])


def regla(posicion):
    """Devuelve, para cada fila, un dato de REGLAS_TIPO segun su infraccion."""
    expresion = F
    for tipo, datos in REGLAS_TIPO.items():
        expresion = expresion.when(F.col("tipo_infraccion") == tipo, datos[posicion])
    return expresion


def generar_multas(spark, n_filas):
    """Construye las multas en memoria distribuida; no escribe nada."""
    df = spark.range(0, n_filas, 1, PARTICIONES).withColumn("id_multa", F.col("id"))

    # 1. Fecha y hora, con horas pico en dias laborables
    pesos_laborable = {h: PESO_HORA_PICO if h in HORAS_PICO else 1 for h in range(24)}
    pesos_finde = {h: 1 for h in range(24)}
    df = (
        df.withColumn("dia", F.floor(azar("dia") * DIAS))
        .withColumn("laborable", (F.col("dia") + DIA_SEMANA_INICIO) % 7 < 5)
        .withColumn("hora", F.when(F.col("laborable"), elegir(azar("hora"), pesos_laborable))
                    .otherwise(elegir(azar("hora"), pesos_finde)))
        .withColumn("en_pico", F.col("laborable") & F.col("hora").isin(HORAS_PICO))
        .withColumn("fecha_hora", F.timestamp_seconds(
            F.unix_timestamp(F.lit(FECHA_INICIO)) + F.col("dia") * 86400
            + F.col("hora") * 3600 + F.floor(azar("segundo") * 3600)))
    )

    # 2. Sector y tipo de infraccion
    df = (
        df.withColumn("sector_vial", elegir(azar("sector"), SECTORES))
        .withColumn("tipo_infraccion",
                    F.when(F.col("en_pico"), elegir(azar("tipo"), TIPOS_EN_PICO))
                    .otherwise(elegir(azar("tipo"), TIPOS_FUERA_DE_PICO)))
    )

    # 3. Velocidad real: de 90 a 140 km/h en los excesos y de 30 a 90 en el resto
    es_exceso = F.col("tipo_infraccion") == "Exceso Velocidad"
    df = df.withColumn("velocidad_real", F.round(
        F.when(es_exceso, 90 + azar("velocidad") * 50)
        .otherwise(30 + azar("velocidad") * 60), 2))

    # 4. Valor: en los excesos crece con la velocidad; en el resto es aleatorio
    posicion = F.when(es_exceso, (F.col("velocidad_real") - 90) / 50).otherwise(azar("valor"))
    df = df.withColumn("valor_real", F.round(regla(0) + posicion * (regla(1) - regla(0)), 2))

    # 5. Estado de pago: depende del tipo y, de forma moderada, del valor
    carestia = (F.col("valor_real") - 46) / (460 - 46)
    p_impugna = regla(3) + EFECTO_VALOR_IMPUGNA * carestia
    p_paga = regla(2) - EFECTO_VALOR_PAGO * carestia
    df = df.withColumn("sorteo", azar("estado")).withColumn(
        "estado_pago",
        F.when(F.col("sorteo") < PROP_ANULADA, "Anulada")
        .when(F.col("sorteo") < PROP_ANULADA + p_impugna, "Impugnada")
        .when(F.col("sorteo") < PROP_ANULADA + p_impugna + p_paga, "Pagada")
        .otherwise("Pendiente"))

    # 6. Ruido: sensores averiados, valores nulos y multas repetidas
    copias = F.when(azar("duplicado") < PROP_DUPLICADOS, F.array(F.lit(1), F.lit(2)))
    df = (
        df.withColumn("velocidad_kmh",
                      F.when(azar("fallo") < PROP_FALLO_SENSOR,
                             F.round(251 + azar("lectura_falsa") * 149, 2))
                      .otherwise(F.col("velocidad_real")))
        .withColumn("valor_multa_usd", F.when(azar("nulo") >= PROP_NULOS, F.col("valor_real")))
        .withColumn("vehiculo", F.floor(azar("vehiculo") * N_VEHICULOS))
        .withColumn("placa", F.concat(
            F.lit("P"),
            F.char(65 + F.floor(F.col("vehiculo") / 260000)),
            F.char(65 + F.floor(F.col("vehiculo") / 10000) % 26),
            F.format_string("-%04d", F.col("vehiculo") % 10000)))
        .withColumn("copia", F.explode(copias.otherwise(F.array(F.lit(1)))))
    )

    # 7. Proteccion de la placa y esquema comun del equipo
    df = anonimizar_placas(df).select(*ESQUEMA_MULTAS.fieldNames())
    return validar_esquema(df)


def escribir_parquet(df, ruta):
    """Genera y escribe en Parquet; devuelve t_gen en segundos."""
    inicio = time.perf_counter()
    df.write.mode("overwrite").parquet(ruta)
    return time.perf_counter() - inicio


def comprobar(spark, ruta, n_filas):
    """Relee el Parquet escrito e imprime OK o FALLA en cada comprobacion."""
    df = validar_esquema(spark.read.parquet(ruta))
    velocidad, valor = F.col("velocidad_kmh"), F.col("valor_multa_usd")
    otras = [c for c in df.columns if c != "valor_multa_usd"]
    hora_pico = F.hour("fecha_hora").isin(HORAS_PICO) & ~F.dayofweek("fecha_hora").isin(1, 7)

    r = df.agg(
        F.count("*").alias("filas"),
        F.count_distinct("id_multa").alias("ids"),
        F.avg(valor.isNull().cast("int")).alias("nulos"),
        F.sum(F.greatest(*[F.col(c).isNull().cast("int") for c in otras])).alias("otros_nulos"),
        F.min(valor).alias("valor_min"), F.max(valor).alias("valor_max"),
        F.count_if(velocidad > 250).alias("fallos"),
        F.count_if((velocidad < 30) | ((velocidad > 140) & (velocidad <= 250))).alias("fuera"),
        F.count_if((F.col("estado_pago") == "Anulada") & valor.isNull()).alias("anuladas_nulas"),
        F.count_if(~F.col("placa_hash").rlike("^[0-9a-f]{8}$")).alias("hash_malos"),
        F.count_if((F.col("tipo_infraccion") == "Pico y Placa") & ~hora_pico).alias("pico_mal"),
        # como texto: Python mostraria la hora del sistema (UTC en Colab), no la de Ecuador
        F.min("fecha_hora").cast("string").alias("desde"),
        F.max("fecha_hora").cast("string").alias("hasta"),
        F.collect_set("sector_vial").alias("sectores"),
        F.collect_set("tipo_infraccion").alias("tipos"),
        F.collect_set("estado_pago").alias("estados"),
        F.sum(F.xxhash64(*df.columns).cast("decimal(38,0)")).alias("huella"),
    ).first()
    distintas = df.distinct().count()
    q1, q3 = df.approxQuantile("velocidad_kmh", [0.25, 0.75], 0.001)
    limite = q3 + 1.5 * (q3 - q1)

    pruebas = [
        (f"Filas totales: {r.filas:,}", r.filas > n_filas),
        (f"id_multa distintos: {r.ids:,}", r.ids == n_filas),
        (f"Duplicados exactos: {r.filas - r.ids:,}", distintas == r.ids),
        (f"Nulos en valor: {r.nulos:.2%}", abs(r.nulos - PROP_NULOS) < 0.005),
        (f"Nulos en otras columnas: {r.otros_nulos}", r.otros_nulos == 0),
        (f"Valor: {r.valor_min} a {r.valor_max} USD", r.valor_min >= 46 and r.valor_max <= 460),
        (f"Lecturas > 250 km/h: {r.fallos:,}", abs(r.fallos / r.filas - PROP_FALLO_SENSOR) < 0.001),
        (f"Velocidades fuera de rango normal: {r.fuera}", r.fuera == 0),
        (f"Limite superior IQR: {limite:.2f} km/h", 140 < limite < 250),
        (f"Anuladas sin valor: {r.anuladas_nulas:,}", r.anuladas_nulas > 0),
        ("Sectores, tipos y estados validos",
         set(r.sectores) == set(SECTORES) and set(r.tipos) == set(REGLAS_TIPO)
         and set(r.estados) == set(ESTADOS)),
        (f"placa_hash incorrectos: {r.hash_malos}", r.hash_malos == 0),
        (f"Pico y Placa fuera de horario: {r.pico_mal}", r.pico_mal == 0),
    ]
    for texto, correcto in pruebas:
        print(f"[{'OK' if correcto else 'FALLA'}] {texto}")
    print(f"Fechas: {r.desde} a {r.hasta}")
    print(f"Huella (debe ser igual en Colab y Docker): {r.huella}")
    print(f"Pruebas superadas: {sum(ok for _, ok in pruebas)}/{len(pruebas)}")
    return df


def mostrar_patrones(df):
    """Muestra el estado de pago por tipo y las multas por hora."""
    porcentajes = [
        F.round(100 * F.avg((F.col("estado_pago") == e).cast("int")), 1).alias(e) for e in ESTADOS
    ]
    df.groupBy("tipo_infraccion").agg(
        F.count("*").alias("multas"),
        F.round(F.avg("valor_multa_usd"), 2).alias("valor_medio"), *porcentajes,
    ).orderBy("valor_medio").show(truncate=False)
    df.groupBy(F.hour("fecha_hora").alias("hora")).count().orderBy("hora").show(24)


def main():
    parser = argparse.ArgumentParser(description="Genera las multas sinteticas del DMQ.")
    parser.add_argument("--solo-muestra", action="store_true", help="genera solo 100 000 filas")
    solo_muestra = parser.parse_args().solo_muestra

    spark = crear_spark("GeneradorBatch")
    mostrar_config(spark)
    trabajos = [(FILAS_MUESTRA, RUTA_MUESTRA)]
    if not solo_muestra:
        trabajos.append((FILAS_BATCH, RUTA_BATCH))

    for n_filas, ruta in trabajos:
        print(f"\n=== {n_filas:,} filas base -> {ruta} ===")
        t_gen = escribir_parquet(generar_multas(spark, n_filas), ruta)
        df = comprobar(spark, ruta, n_filas)
        print(f"t_gen: {t_gen:.2f} s")
    mostrar_patrones(df)
    spark.stop()


if __name__ == "__main__":
    main()
