# Multas Vehiculares de Quito: plataforma Big Data

Procesamiento masivo y monitoreo en tiempo real de multas vehiculares en el
Distrito Metropolitano de Quito (DMQ) con Apache Spark.

- **Institución:** Escuela Politécnica Nacional, Facultad de Ingeniería de Sistemas
- **Asignatura:** Fundamentos de Big Data (IDSD413), GR2CD
- **Docente:** Ing. David Esteban Galarza García

## Alcance

| Hito | Semana | Contenido |
|---|---|---|
| `v1-batch` | 10 | Procesamiento por lotes de más de 5 millones de multas |
| `v2-streaming` | 11 | Telemetría de fotorradares con Structured Streaming |

Los datos son **sintéticos** y se generan con la semilla fija `SEED = 42`.

## Equipo

| Integrante | Responsabilidad | Rama |
|---|---|---|
| James Caiño | Infraestructura, LOPDP, esquemas y Docker | `feature/james-infra` |
| Emanuel Encalado | Generador batch y productor en vivo | `feature/emanuel-generator` |
| Eduardo Fogacho | Calidad de datos, cuarentena IQR y alertas | `feature/eduardo-calidad` |
| Aaron Palacios | Transformaciones, SparkSQL y ventanas | `feature/aaron-analitica` |
| Adrián Trujillo | Optimización, particionamiento y checkpoints | `feature/adrian-optimizacion` |

## Estructura

| Carpeta | Contenido |
|---|---|
| `datalake/raw` | Datos originales |
| `datalake/quarantine` | Registros anómalos aislados |
| `datalake/curated` | Resultados limpios y particionados |
| `stream_input` | Archivos JSON que llegan en vivo |
| `checkpoints` | Estado de recuperación del streaming |
| `src/config` | Configuración de Spark y anonimización |
| `src/generators` | Generadores de datos |
| `src/streaming` | Consultas en tiempo real |
| `notebooks` | Cuadernos de ejecución y evidencia |
| `docs` | Informe y documentación |

Git conserva las carpetas de datos, pero no su contenido.

## Cómo ejecutarlo

Ambos entornos usan **Spark 4.3.0**.

### Google Colab

    !pip install -q pyspark==4.3.0
    %cd /content
    !rm -rf bigdata-multas-dmq
    !git clone https://github.com/Jameslyo69/bigdata-multas-dmq.git
    %cd bigdata-multas-dmq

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
caracteres hexadecimales. La placa original se elimina del conjunto de datos.

- Técnicamente es una **seudonimización**: quien conozca la sal puede recalcular los códigos.
- La sal incluida es pública y solo sirve para datos sintéticos. Con datos reales
  se define la variable de entorno `LOPDP_SALT`, fuera del repositorio.
- Al truncar a 8 caracteres puede haber colisiones poco frecuentes.
