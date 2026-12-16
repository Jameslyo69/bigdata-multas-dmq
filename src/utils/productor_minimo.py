"""
Productor MÍNIMO solo para probar la parte de Adrián si gen_radar_live.py (Emanuel) aún
no está listo. Respeta el mismo contrato: un JSON Lines cada 2 s, escrito como
_tmp_lote_XXX.json y renombrado atómicamente a lote_XXX.json.
"""
import json
import os
import random
import threading
import time
from datetime import datetime, timedelta

from src.utils.proyecto_utils import SECTORES, TIPOS, STREAM_INPUT

class ProductorMinimo:
    def __init__(self, carpeta=STREAM_INPUT, intervalo=2.0, filas_por_lote=20, seed=42, inicio_lote=0, inicio_id=0):
        self.carpeta, self.intervalo, self.n = carpeta, intervalo, filas_por_lote
        self.rng = random.Random(seed)
        self.lote, self.next_id = inicio_lote, inicio_id
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._run, daemon=True)

    def _evento(self):
        self.next_id += 1
        retraso = self.rng.choice([0, 0, 0, 3, 8, 15])          # eventos tardíos (hasta 15 s)
        ts = datetime.now() - timedelta(seconds=retraso)
        rafaga = self.rng.random() < 0.25                        # ráfagas > 110 km/h
        vel = self.rng.uniform(111, 160) if rafaga else self.rng.uniform(30, 105)
        return {"id_multa": self.next_id, "placa_hash": f"{self.rng.getrandbits(32):08x}",
                "fecha_hora": ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3],
                "sector_vial": self.rng.choice(SECTORES), "tipo_infraccion": "Exceso Velocidad",
                "velocidad_kmh": round(vel, 1), "valor_multa_usd": round(self.rng.uniform(46, 460), 2),
                "estado_pago": "Pendiente"}

    def _run(self):
        while not self._stop.is_set():
            self.lote += 1
            tmp = self.carpeta / f"_tmp_lote_{self.lote:04d}.json"
            fin = self.carpeta / f"lote_{self.lote:04d}.json"
            with open(tmp, "w") as f:
                for _ in range(self.n):
                    f.write(json.dumps(self._evento()) + "\n")
            os.rename(tmp, fin)                                   # renombrado atómico
            self._stop.wait(self.intervalo)

    def start(self):
        self._t.start(); return self

    def stop(self):
        self._stop.set(); self._t.join(timeout=5)
