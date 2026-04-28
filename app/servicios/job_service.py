import uuid
from typing import Dict, List, Optional
from app.modelos.job import Job, Estados, Etapa

class JobService:
    def __init__(self):
        self.jobs: Dict[str, Job] = {}

    def crear_job(
        self,
        nombre_documento: str,
        tipo_documento: str,
        contenido: str,
        pipeline_config: List[str],
    ) -> Job:
        job_id = str(uuid.uuid4())
        
        etapas_validas = [e.value for e in Etapa]
        for etapa_str in pipeline_config:
            if etapa_str not in etapas_validas:
                raise ValueError(
                    f"Etapa '{etapa_str}' no válida. Etapas soportadas: {', '.join(etapas_validas)}"
                )
        etapas = [Etapa(etapa) for etapa in pipeline_config]

        job = Job(
            job_id=job_id,
            nombre_documento=nombre_documento,
            tipo_documento=tipo_documento,
            contenido=contenido,
            pipeline_config=etapas,
        )
        self.jobs[job_id] = job
        return job

    def obtener_job(self, job_id: str) -> Optional[Job]:
        return self.jobs.get(job_id)

    def listar_jobs(self, estado: Optional[str] = None) -> List[Job]:
        if estado:
            return [
                job
                for job in self.jobs.values()
                if job.estado.value == estado
            ]
        return list(self.jobs.values())

    def cancelar_job(self, job_id: str) -> Job:
        job = self.obtener_job(job_id)
        if not job:
            raise ValueError("Job no encontrado")
        job.cancelar()

        return job