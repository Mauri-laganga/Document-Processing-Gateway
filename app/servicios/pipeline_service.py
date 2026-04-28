import asyncio
from typing import Dict
from app.modelos.job import Job, Etapa, Estados
from app.proveedores.extractor import ExtractorFast
from app.proveedores.analizador import Analizador
from app.proveedores.enriquecedor import Enriquecedor
from app.eventos.publisher import EventPublisher


class PipelineService:
    def __init__(self):
        self.etapas_map: Dict[Etapa, object] = {
            Etapa.EXTRACCION: ExtractorFast(),
            Etapa.ANALISIS: Analizador(),
            Etapa.ENRIQUECIMIENTO: Enriquecedor(),
        }
        self.publisher = EventPublisher()

    async def ejecutar_pipeline(self, job: Job):
        if job.estado == Estados.CANCELADO:
            print(f"Job {job.job_id} cancelado, no se ejecuta pipeline")
            return
        try:
            job.iniciar()

            self.publisher.publicar(
                "job.started",
                job.job_id,
                {}
            )
            resultado_actual = job.contenido

            for etapa in job.pipeline_config:
                if job.estado == Estados.CANCELADO:
                    print(f"Job {job.job_id} cancelado durante ejecucion")
                    self.publisher.publicar(
                        "job.cancelled",
                        job.job_id,
                        {}
                    )
                    return

                job.set_etapa_actual(etapa)
                print(f"[{job.job_id}] Iniciando etapa: {etapa.value}")

                self.publisher.publicar(
                    "job.stage_started",
                    job.job_id,
                    {"etapa": etapa.value}
                )
                proveedor = self.etapas_map.get(etapa)

                if not proveedor:
                    raise ValueError(f"Etapa no soportada: {etapa}")
                resultado = await self._ejecutar_con_retry(
                    proveedor.ejecutar,
                    resultado_actual
                )
                job.guardar_resultado(etapa, resultado)

                resultado_actual = resultado
                print(f"[{job.job_id}] Etapa completada: {etapa.value}")

                self.publisher.publicar(
                    "job.stage_completed",
                    job.job_id,
                    {
                        "etapa": etapa.value,
                        "resultado": resultado
                    }
                )
            job.completar()

            self.publisher.publicar(
                "job.completed",
                job.job_id,
                {}
            )
            print(f"[{job.job_id}] Pipeline COMPLETADO")

        except Exception as e:
            job.fallar()
            self.publisher.publicar(
                "job.failed",
                job.job_id,
                {"error": str(e)}
            )
            print(f"[{job.job_id}] ERROR en pipeline: {str(e)}")

    async def _ejecutar_con_retry(self, funcion, input_data, retries=2):
        delay = 0.5

        for intento in range(retries + 1):
            try:
                return await funcion(input_data)
            except Exception as e:
                if intento == retries:
                    raise e
                print(f"Error en intento {intento + 1}: {e}. Reintentando en {delay} segundos...")
                await asyncio.sleep(delay)
                delay *= 2