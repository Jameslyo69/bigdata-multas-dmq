# Guía de Adrián — integración, ejecución y defensa

## 1. Dónde va cada archivo (rutas relativas a la raíz del repo `bigdata-multas-dmq`)
| Archivo | Semana | Qué hace |
|---|---|---|
| `notebooks/S10_Adrian_Optimizacion_Benchmark.ipynb` | 10 | Fases 3 y 4 del notebook del ingeniero adaptadas: `explain('formatted')`, `partitionBy`, Partition Pruning, benchmark |
| `notebooks/S11_Adrian_Persistencia_Checkpoints.ipynb` | 11 | Fases 4 y 5 del notebook S11 adaptadas + prueba de caída/reinicio |
| `src/streaming/stream_persistencia.py` | 11 | `iniciar_persistencia()`, `auditar_checkpoint()` |
| `src/utils/proyecto_utils.py` | 10-11 | rutas, cronómetro `Bench`, `capturar_explain`, `arbol`, tabla de benchmark |
| `src/utils/productor_minimo.py` | 11 | productor de prueba (se reemplaza por el de Emanuel) |

No hay `__init__.py`: el repo de James tampoco los usa (paquetes de espacio de nombres).

## 2. Qué toma de James (ya verificado contra su repo)
- `src.config.spark_session.crear_spark` → memoria 4g en Colab / 2g en Docker, 8 particiones de shuffle.
- `src.config.spark_schemas.ESQUEMA_MULTAS` y `leer_stream(spark, ruta, 1)`.
- `docker-compose.yml` de James (contenedor `multas-dmq`, token `multas-dmq`, volumen `.:/home/jovyan/work`).
- Spark **4.3.0** en los dos entornos (`!pip install -q pyspark==4.3.0` en Colab).
Si algún módulo no existe, hay un respaldo equivalente; no hace falta tocar nada.

## 3. Integración con el trabajo de Emanuel y Eduardo (ya incluida en el código)
Sus ramas `feature/emanuel-generator` y `feature/eduardo-calidad` ya existen en GitHub (aún no están en `main`).
- **Emanuel** (`src/generators/gen_batch_5m.py`): el notebook lo usa para generar `datalake/raw/multas_quito_batch.parquet` y medir `t_gen`.
- **Eduardo** (`src/quality/calidad_batch.py`, `limpiar_multas`): el notebook lo usa para obtener la base limpia que se persiste en `curated`. Su tiempo se registra aparte como `t_limpieza`; también guarda la cuarentena en `datalake/quarantine/lecturas_anomalas`.
- **Importante:** esos archivos solo existen en sus ramas. Para que tu notebook los use, ellos deben hacer merge a `main` (o tú traerlos con `git merge origin/feature/emanuel-generator origin/feature/eduardo-calidad` en tu rama). Si no están, el notebook usa respaldos propios y funciona igual, pero **los tiempos oficiales deben salir con el código de ellos**.
- **Aaron**: su consulta de ventanas debe usar su propio checkpoint (p. ej. `checkpoints/ventanas_sector/`): **esa** tendrá carpeta `state/`.
- **Informe**: `docs/informe/secciones/07_optimizacion_adrian.tex` espera tu `.explain`, la captura de carpetas y la tabla t_gen/t_batch/t_write/t_sql.

## 4. Subir tu trabajo (necesario también para Colab)
```bash
git checkout -b feature/adrian-optimizacion      # si ya existe: git checkout feature/adrian-optimizacion
# copiar aquí los archivos del zip (respetando carpetas)
git add notebooks/S10_Adrian_* notebooks/S11_Adrian_* src/utils src/streaming docs/Guia_Adrian_Integracion_y_Defensa.md
git commit -m "S10/S11: optimización física, particionamiento, checkpoints y benchmark"
git push -u origin feature/adrian-optimizacion
```
Colab clona **esa rama**, así que hay que hacer `push` antes de abrirlo en Colab.

## 5. Ejecutar
- **Colab**: celda inicial (está también en el notebook):
  `!pip install -q pyspark==4.3.0` · `%cd /content` · `!rm -rf bigdata-multas-dmq` · `!git clone -b feature/adrian-optimizacion https://github.com/Jameslyo69/bigdata-multas-dmq.git` · `%cd bigdata-multas-dmq/notebooks`
- **Docker**: `docker compose up -d` → `http://127.0.0.1:8888` (token `multas-dmq`) → abrir `work/notebooks/...`.
- El entorno (`colab`/`docker`) se detecta solo. Resultado: `docs/benchmark/bench_colab.json` y `bench_docker.json` (hay que **commitearlos**: `docs/` no está en `.gitignore`).
- Para `t_gen` comparable: borrar `datalake/raw/` antes de cada corrida.
- S11, caída real: `docker restart multas-dmq`; luego abrir de nuevo el notebook y ejecutar los imports y desde la sección 3 (saltar la celda de limpieza).

## 6. Verificado / no verificado
- Verificado en un entorno de pruebas con una copia del repo de James y Spark 4.3.0, con **600 mil** filas: S10 completo (paridad SQL = DataFrame, resumen = detalle, pruning 1 de 6 archivos) y S11 completo (reinicio con el mismo checkpoint: 0 duplicados, 0 perdidas, commits contiguos).
- **No verificado**: 5M de filas, Colab real, Docker real, ni con el código real de Emanuel/Eduardo/Aaron (todavía vacío en el repo).

## 7. Preguntas probables de la defensa
**¿Cómo se lee `explain('formatted')`?** De abajo hacia arriba: Scan parquet → Filter/Project (narrow) → HashAggregate parcial → **Exchange** (shuffle) → HashAggregate final → Exchange por rangos + Sort (el `orderBy`).
**¿Por qué dos o tres `Exchange`?** Uno por `dropDuplicates` (hash de `id_multa`), otro por `groupBy`, otro por `orderBy` (rangos).
**¿Por qué filtro antes del `dropDuplicates`?** Un filtro escrito después no cruza el agregado y `PushedFilters` queda vacío. Filtrar antes es válido porque los duplicados son copias idénticas.
**PushedFilters vs PartitionFilters:** *Pushed* = Parquet descarta row groups por estadísticas min/max dentro del archivo; *Partition* = Spark descarta carpetas enteras (`sector_vial=...`).
**¿Por qué `repartition('sector_vial')` antes de `partitionBy`?** Evita decenas de archivos pequeños: 1 por carpeta. Costo: solo 6 tareas escriben.
**¿Cuándo NO usar `partitionBy`?** Con columnas de alta cardinalidad (`placa_hash`): millones de carpetas. Con 6 sectores es ideal (el informe ya lo dice).
**¿Qué garantiza exactly-once?** Fuente repetible (archivos + `offsets/`), `commits/` marca batch terminado y sink idempotente (`_spark_metadata`). Si cae a mitad de batch, se reprocesa y no duplica.
**¿Qué hay en el checkpoint?** `metadata`, `sources/`, `offsets/N` (antes del batch), `commits/N` (después), `state/` (solo con agregaciones/ventanas).
**¿Por qué no hay `state/` en alertas?** Es un filtro sin estado; `state/` aparece en la consulta de ventanas de Aaron.
**Limitación:** trigger de 2 s + `partitionBy` genera muchos archivos diminutos (9–14 por sector en ~1 min). En producción se compacta o se sube el trigger.
**¿Por qué esquema explícito en streaming?** Inferirlo obliga a escanear archivos y puede variar entre batches.

## 8. Checklist de la revisión de 10 min (tu parte)
- [ ] `explain('formatted')`: señalar `Scan parquet` + `PushedFilters`, el filtro y los `Exchange`.
- [ ] `arbol(CURATED/...)` con `sector_vial=Simon_Bolivar/`… y explicar Partition Pruning.
- [ ] Tabla Colab vs Docker (`tabla_benchmark()`).
- [ ] `ls checkpoints/alertas_velocidad/` → `offsets commits sources metadata`; y el checkpoint de Aaron → además `state`.
- [ ] `docker restart multas-dmq` y mostrar `0 duplicados / 0 perdidas`.

## 9. Mapeo con los notebooks del ingeniero
| Notebook del ingeniero | Tu adaptación |
|---|---|
| S10 Fase 3: filtro + `groupBy` + `orderBy` + `explain` | Secciones 1 y 1b |
| S10 Fase 4: `coalesce(1)` del resumen + `partitionBy` del detalle | Sección 3 |
| S10 Fase 5: SparkSQL y resumen de tiempos | Secciones 5 y 6 (el SQL es de Aaron) |
| S11 Fase 4: `writeStream` Parquet + checkpoint | Secciones 1 a 3 |
| S11 Fase 5: auditoría del Parquet y del checkpoint | Sección 5 |
Cambios de dominio: `categoria` → `sector_vial`; `Completado` → registros válidos; `alertas_fraude` → `alertas_velocidad`; `nivel_alerta` = `ALTA`/`CRITICA`; `event_time` → `fecha_hora`.
