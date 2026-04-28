import pytest
import asyncio
from app.modelos.job import Job, Etapa, Estados
from app.servicios.pipeline_service import PipelineService

@pytest.mark.asyncio
async def test_pipeline_completo():
    job = Job(
        job_id="1",
        nombre_documento="doc",
        tipo_documento="txt",
        contenido="hola mundo",
        pipeline_config=[
            Etapa.EXTRACCION,
            Etapa.ANALISIS,
            Etapa.ENRIQUECIMIENTO
        ]
    )
    pipeline = PipelineService()
    await pipeline.ejecutar_pipeline(job)

    assert job.estado == Estados.COMPLETADO
    assert len(job.resultados) == 3

@pytest.mark.asyncio
async def test_pipeline_cancelado():
    job = Job(
        job_id="2",
        nombre_documento="doc",
        tipo_documento="txt",
        contenido="hola mundo",
        pipeline_config=[Etapa.EXTRACCION, Etapa.ANALISIS]
    )
    pipeline = PipelineService()

    job.cancelar()
    await pipeline.ejecutar_pipeline(job)

    assert job.estado == Estados.CANCELADO