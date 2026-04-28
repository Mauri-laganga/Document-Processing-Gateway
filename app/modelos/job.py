from enum import Enum
from typing import Dict, List, Optional
from datetime import datetime


class Estados(str, Enum):
    PENDIENTE = "pending"
    PROCESANDO = "processing"
    COMPLETADO = "completed"
    FALLIDO = "failed"
    CANCELADO = "cancelled"

class Etapa(str, Enum):
    EXTRACCION = "extraccion"
    ANALISIS = "analisis"
    ENRIQUECIMIENTO = "enriquecimiento"

class Job:
    def __init__(
        self,
        job_id: str,
        nombre_documento: str,
        tipo_documento: str,
        contenido: str,
        pipeline_config: List[Etapa],
    ):
        self.job_id = job_id
        self.nombre_documento = nombre_documento
        self.tipo_documento = tipo_documento
        self.contenido = contenido
        self.pipeline_config = pipeline_config
        self.estado = Estados.PENDIENTE
        self.resultados: Dict[str, str] = {}
        self.etapa_actual: Optional[Etapa] = None
        self.creado_en = datetime.utcnow()
        self.actualizado_en = datetime.utcnow()

    def iniciar(self):
        if self.estado != Estados.PENDIENTE:
            raise ValueError("Solo se puede iniciar un job pendiente")
        self.estado = Estados.PROCESANDO
        self._touch()

    def completar(self):
        if self.estado != Estados.PROCESANDO:
            raise ValueError("Solo se puede completar un job en proceso")
        self.estado = Estados.COMPLETADO
        self._touch()

    def fallar(self):
        if self.estado not in [Estados.PROCESANDO]:
            raise ValueError("Solo se puede fallar un job en proceso")
        self.estado = Estados.FALLIDO
        self._touch()

    def cancelar(self):
        if self.estado in [Estados.COMPLETADO, Estados.FALLIDO]:
            raise ValueError("No se puede cancelar un job finalizado")
        self.estado = Estados.CANCELADO
        self._touch()

    def set_etapa_actual(self, etapa: Etapa):
        self.etapa_actual = etapa
        self._touch()

    def guardar_resultado(self, etapa: Etapa, resultado: str):
        self.resultados[etapa.value] = resultado
        self._touch()

    def _touch(self):
        self.actualizado_en = datetime.utcnow()

    def to_dict(self):
        return {
            "job_id": self.job_id,
            "estado": self.estado.value,
            "etapa_actual": self.etapa_actual.value if self.etapa_actual else None,
            "resultados": self.resultados,
            "creado_en": self.creado_en.isoformat(),
            "actualizado_en": self.actualizado_en.isoformat(),
        }