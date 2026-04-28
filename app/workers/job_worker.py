import asyncio
from app.servicios.pipeline_service import PipelineService
from app.servicios.job_service import JobService


class JobWorker:

    def __init__(self, job_service: JobService):
        self.job_service = job_service
        self.pipeline_service = PipelineService()

    def ejecutar_job_en_background(self, job_id: str):
        asyncio.create_task(self._run(job_id))

    async def _run(self, job_id: str):
        job = self.job_service.obtener_job(job_id)

        if not job:
            print(f"Job {job_id} no encontrado en worker")
            return

        await self.pipeline_service.ejecutar_pipeline(job)