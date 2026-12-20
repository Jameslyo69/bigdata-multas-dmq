# Multas Vehiculares de Quito: plataforma Big Data

Procesamiento masivo y monitoreo en tiempo real de multas vehiculares en el
Distrito Metropolitano de Quito (DMQ) con Apache Spark.

- **Institución:** Escuela Politécnica Nacional, Facultad de Ingeniería de Sistemas
- **Asignatura:** Fundamentos de Big Data (IDSD413), GR2CD
- **Docente:** Ing. David Esteban Galarza García

## Alcance

| Hito | Semana | Contenido | Estado |
|---|---|---|---|
| `v1-batch` | 10 | Procesamiento por lotes de más de 5 millones de multas | Publicado |
| `v2-streaming` | 11 | Telemetría de fotorradares con Structured Streaming | En desarrollo |

Los datos son **sintéticos** y se generan con la semilla fija `SEED = 42`.

## Equipo

| Integrante | Responsabilidad |
|---|---|
| James Caiño | Infraestructura, LOPDP, esquemas y Docker |
| Emanuel Encalado | Generador batch, productor en vivo e integración |
| Eduardo Fogacho | Calidad de datos, cuarentena IQR y alertas |
| Aaron Palacios | Transformaciones, SparkSQL y ventanas |
| Adrián Trujillo | Optimización, particionamiento y checkpoints |

Cada integrante trabaja en su propia rama `feature/...` y la integra en `main`
mediante un pull request.

## Flujo por lotes (semana 10)

| Etapa | Módulo | Resultado |
|---|---|---|
| 1. Generación | `src/generators/gen_batch_5m.py` | Multas con ruido controlado en `datalake/raw` |
| 2. Calidad | `src/quality/calidad_batch.py` | Deduplicación, cuarentena IQR, descarte e imputación |
| 3. Analítica | `src/analytics/analitica_batch.py` | Indicadores por sector y tipo con DataFrames y SparkSQL |
| 4. Persistencia | `notebooks/S10_Adrian_Optimizacion_Benchmark.ipynb` | Parquet particionado por `sector_vial` en `datalake/curated` |

El cuaderno `notebooks/Proyecto_Integrador_BigData_DMQ_Eduardo.ipynb` ejecuta las
cuatro etapas de principio a fin.

### Resultados de la corrida integrada

| Indicador | Valor |
|---|---|
| Filas generadas | 5 050 042 |
| Duplicados eliminados | 50 042 |
| Lecturas enviadas a cuarentena | 24 962 |
| Multas anuladas sin valor descartadas | 19 803 |
| Montos imputados | 229 471 |
| Filas limpias | 4 955 235 |
| Grupos analíticos (sector × tipo) | 24 |
| DataFrames y SparkSQL coinciden | Sí |

Los conteos fueron idénticos en Google Colab y en Docker. Los tiempos, en segundos:

| Etapa | Google Colab | Docker local | Docker frente a Colab |
|---|---|---|---|
| Generación (`t_gen`) | 114.2 | 38.5 | 3.0 veces más rápido |
| Calidad (`t_calidad`) | 119.7 | 35.6 | 3.4 veces más rápido |
| Analítica (`t_batch`) | 5.0 | 1.3 | 3.8 veces más rápido |
| Escritura (`t_write`) | 4.3 | 3.9 | Similar |

Durante la corrida en Docker, `docker stats` registró un máximo de 1036 % de CPU
(unos 10 de los 16 núcleos) y 3.19 GiB de memoria, el 79.75 % del límite del
contenedor. El registro completo está en `docs/benchmark/docker_stats_s10.txt`.

## Flujo en tiempo real (semana 11)

| Componente | Módulo | Estado |
|---|---|---|
| Productor de radar en vivo | `src/generators/gen_radar_live.py` | En rama, pendiente de integrar |
| Alertas de más de 110 km/h | `src/streaming/stream_alertas.py` | Pendiente |
| Ventanas de 10 s con watermark | `src/streaming/stream_ventanas.py` | Pendiente |
| Persistencia con checkpoint | `src/streaming/stream_persistencia.py` | Integrado |

## Estructura

| Carpeta | Contenido |
|---|---|
| `datalake/raw` | Datos originales |
| `datalake/quarantine` | Registros anómalos aislados |
| `datalake/curated` | Resultados limpios y particionados |
| `stream_input` | Archivos JSON que llegan en vivo |
| `checkpoints` | Estado de recuperación del streaming |
| `src/config` | Sesión de Spark, esquema y anonimización |
| `src/generators` | Generadores por lotes y en vivo |
| `src/quality` | Limpieza y cuarentena |
| `src/analytics` | Indicadores con DataFrames y SparkSQL |
| `src/streaming` | Consultas en tiempo real |
| `src/utils` | Utilidades de rutas, medición y pruebas |
| `notebooks` | Cuadernos de ejecución y evidencia |
| `docs` | Informe, benchmark y evidencias |

Git conserva las carpetas de datos, pero no su contenido.

## Cómo ejecutarlo

Ambos entornos usan **Spark 4.3.0**.

### Google Colab

    !pip install -q pyspark==4.3.0
    %cd /content
    !rm -rf bigdata-multas-dmq
    !git clone https://github.com/Jameslyo69/bigdata-multas-dmq.git
    %cd bigdata-multas-dmq

Después, abrir y ejecutar el cuaderno integrador.

### Docker

    git clone https://github.com/Jameslyo69/bigdata-multas-dmq.git
    cd bigdata-multas-dmq
    docker compose up -d

- JupyterLab: http://127.0.0.1:8888 (token: `multas-dmq`)
- Spark UI: http://127.0.0.1:4040 (disponible con una sesión de Spark activa)
- Apagar: `docker compose down`

En Docker, agrega esto al inicio del cuaderno:

    import sys
    sys.path.insert(0, "/home/jovyan/work")

### Uso básico

    from src.config.spark_session import crear_spark, mostrar_config
    from src.config.spark_schemas import ESQUEMA_MULTAS, validar_esquema
    from src.config.lopdp import anonimizar_placas

    spark = crear_spark()
    mostrar_config(spark)

## Entornos de ejecución

| Característica | Google Colab | Docker local |
|---|---|---|
| Procesador | Intel Xeon 2.20 GHz | AMD Ryzen 7 7735HS |
| Núcleos visibles para Spark | 2 | 16 |
| RAM disponible en el entorno | 12 GiB | 7.4 GiB (contenedor limitado a 4 GiB) |
| Memoria del driver de Spark | 4 GB | 2 GB |
| Versión de Spark | 4.3.0 | 4.3.0 |

## Protección de datos (LOPDP)

Las placas se reemplazan por `placa_hash`: SHA-256 con sal, truncado a 8
caracteres hexadecimales. El generador aplica esta protección antes de guardar
los datos, de modo que ninguna placa original llega al Data Lake.

- Técnicamente es una **seudonimización**: quien conozca la sal puede recalcular los códigos.
- La sal incluida es pública y solo sirve para datos sintéticos. Con datos reales
  se define la variable de entorno `LOPDP_SALT`, fuera del repositorio.
- Al truncar a 8 caracteres puede haber colisiones poco frecuentes.
