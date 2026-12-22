"""Productor concurrente de multas sintéticas para el streaming S11.

Cada archivo contiene registros JSON Lines compatibles con ESQUEMA_MULTAS.
Por defecto se publican 12 archivos de 20 multas, uno cada 2 segundos. Use:

    num_archivos=None 
    
Para continuar indefinidamente hasta llamar a:

    stop().

Ejemplo desde la raíz del repositorio::

    from src.generators.gen_radar_live import ProductorRadar

    productor = ProductorRadar().start()
    # ... ejecutar/observar el pipeline Structured Streaming ...
    productor.stop()
"""

import hashlib
import json
import random
import re
import threading
from datetime import datetime, timedelta
from pathlib import Path

from src.utils.proyecto_utils import SECTORES, STREAM_INPUT


PREFIJO_LOTE = "lote_"
PATRON_LOTE = re.compile(r"^lote_(\d+)\.json$")


class ProductorRadar:
    """Emite multas de exceso de velocidad en archivos JSON.

    Args:
        carpeta: Directorio vigilado por ``spark.readStream``.
        intervalo: Segundos entre publicaciones de archivos.
        multas_por_archivo: Cantidad de multas en cada micro-lote publicado.
        porcentaje_alertas: Probabilidad (0 a 1) de que cada multa supere 110 km/h.
        num_archivos: Cantidad de archivos; ``None`` ejecuta hasta ``stop()``.
        seed: Semilla para reproducir las decisiones aleatorias.
        inicio_lote: Último número de lote usado antes de iniciar. Si es ``None``, continúa tras el
            mayor nombre ``lote_*.json`` que ya exista en la carpeta.
        inicio_id: Último ``id_multa`` usado antes de iniciar. Si es ``None``, continúa tras el mayor
            ``id_multa`` encontrado en archivos existentes.
    """

    def __init__(
        self,
        carpeta=STREAM_INPUT,
        intervalo=2.0,
        multas_por_archivo=20,
        porcentaje_alertas=0.05,
        num_archivos=12,
        seed=42,
        inicio_lote=None,
        inicio_id=None,
    ):
        if intervalo <= 0:
            raise ValueError("intervalo debe ser mayor que 0")
        if multas_por_archivo <= 0:
            raise ValueError("multas_por_archivo debe ser mayor que 0")
        if not 0 <= porcentaje_alertas <= 1:
            raise ValueError("porcentaje_alertas debe estar entre 0 y 1")
        if num_archivos is not None and num_archivos <= 0:
            raise ValueError("num_archivos debe ser mayor que 0 o None")

        self.carpeta = Path(carpeta)
        self.intervalo = float(intervalo)
        self.multas_por_archivo = int(multas_por_archivo)
        self.porcentaje_alertas = float(porcentaje_alertas)
        self.num_archivos = num_archivos
        self.rng = random.Random(seed)
        self._inicio_lote = inicio_lote
        self._inicio_id = inicio_id
        self._stop = threading.Event()
        self._thread = None
        self.error = None
        self.archivos_publicados = 0

    def _siguiente_lote(self):
        if self._inicio_lote is not None:
            return int(self._inicio_lote)
        mayor = 0
        for ruta in self.carpeta.glob(f"{PREFIJO_LOTE}*.json"):
            coincidencia = PATRON_LOTE.match(ruta.name)
            if coincidencia:
                mayor = max(mayor, int(coincidencia.group(1)))
        return mayor

    def _siguiente_id(self):
        if self._inicio_id is not None:
            return int(self._inicio_id)
        mayor = 0
        for ruta in self.carpeta.glob(f"{PREFIJO_LOTE}*.json"):
            if not PATRON_LOTE.match(ruta.name):
                continue
            try:
                with ruta.open("r", encoding="utf-8") as archivo:
                    for linea in archivo:
                        if linea.strip():
                            mayor = max(mayor, int(json.loads(linea)["id_multa"]))
            except (OSError, ValueError, KeyError, json.JSONDecodeError):
                # No impedir el arranque por un archivo ajeno o malformado.
                continue
        return mayor

    def _evento(self, id_multa):
        es_alerta = self.rng.random() < self.porcentaje_alertas
        velocidad = (
            self.rng.uniform(111.0, 160.0)
            if es_alerta
            else self.rng.uniform(30.0, 110.0)
        )
        retraso = self.rng.choice((0, 0, 0, 3, 8, 15, 20))
        fecha_hora = datetime.now() - timedelta(seconds=retraso)
        placa_simulada = f"DMQ-{self.rng.randrange(10**6):06d}"
        placa_hash = hashlib.sha256(placa_simulada.encode("utf-8")).hexdigest()[:8]

        return {
            "id_multa": id_multa,
            "placa_hash": placa_hash,
            "fecha_hora": fecha_hora.isoformat(timespec="milliseconds"),
            "sector_vial": self.rng.choice(SECTORES),
            "tipo_infraccion": "Exceso Velocidad",
            "velocidad_kmh": round(velocidad, 1),
            "valor_multa_usd": round(self.rng.uniform(46.0, 460.0), 2),
            "estado_pago": "Pendiente",
        }

    def _publicar_archivo(self, numero_lote, siguiente_id):
        self.carpeta.mkdir(parents=True, exist_ok=True)
        nombre = f"{PREFIJO_LOTE}{numero_lote:04d}.json"
        temporal = self.carpeta / f"_tmp_{nombre}"
        destino = self.carpeta / nombre
        if destino.exists():
            raise FileExistsError(f"el archivo de salida ya existe: {destino}")

        with temporal.open("w", encoding="utf-8", newline="\n") as archivo:
            for id_multa in range(siguiente_id + 1, siguiente_id + self.multas_por_archivo + 1):
                archivo.write(json.dumps(self._evento(id_multa), ensure_ascii=False) + "\n")

        # El temporal y el destino viven en el mismo directorio/sistema de archivos.
        temporal.replace(destino)
        return siguiente_id + self.multas_por_archivo

    def _ejecutar(self):
        try:
            numero_lote = self._siguiente_lote()
            siguiente_id = self._siguiente_id()
            while not self._stop.is_set():
                if self.num_archivos is not None and self.archivos_publicados >= self.num_archivos:
                    break
                numero_lote += 1
                siguiente_id = self._publicar_archivo(numero_lote, siguiente_id)
                self.archivos_publicados += 1
                if self.num_archivos is not None and self.archivos_publicados >= self.num_archivos:
                    break
                self._stop.wait(self.intervalo)
        except Exception as exc:
            self.error = exc
            self._stop.set()

    def start(self):
        """Inicia el hilo productor y devuelve esta instancia."""
        if self._thread is not None and self._thread.is_alive():
            raise RuntimeError("el productor ya está en ejecución")
        if self._thread is not None:
            raise RuntimeError("esta instancia ya fue iniciada; cree otra para reiniciar")
        self._thread = threading.Thread(target=self._ejecutar, name="productor-radar", daemon=True)
        self._thread.start()
        return self

    def stop(self, timeout=None):
        """Solicita una parada y espera al hilo; se puede llamar antes de terminar."""
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
        if self.error is not None:
            raise RuntimeError("falló el productor de radar") from self.error
