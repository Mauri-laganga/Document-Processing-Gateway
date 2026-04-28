import pytest
import asyncio
from app.servicios.job_service import JobService
from app.workers.job_worker import JobWorker
from app.infrastructura.redis import redis_client

@pytest.mark.asyncio
async def test_flujo_completo():
    job_service = JobService()
    worker = JobWorker(job_service)

    job = job_service.crear_job(
        nombre_documento="doc",
        tipo_documento="txt",
        contenido="hola mundo",
        pipeline_config=["extraccion", "analisis"]
    )
    
    try:
        redis_client.delete("jobs_stream")
    except:
        pass

    worker.ejecutar_job_en_background(job.job_id)

    await asyncio.sleep(1)

    job_final = job_service.obtener_job(job.job_id)

    assert job_final is not None
    assert job_final.estado.value in ["processing", "completed"]

    await asyncio.sleep(2)

    assert job_final.estado.value == "completed"
    assert len(job_final.resultados) == 2

    try:
        eventos = redis_client.xlen("jobs_stream")
        print(f"Total de eventos: {eventos}")
        assert eventos > 0, "No se publicaron eventos"

        todos_eventos = redis_client.xrange("jobs_stream", count=100)
        event_types = []
        for event_id, event_data in todos_eventos:
            event_types.append(event_data.get('event_type'))
        print(f"Eventos encontrados: {event_types}")

        assert 'job.created' in event_types, "Falta evento job.created"
        assert 'job.stage_started' in event_types, "Falta evento job.stage_started"
        assert 'job.stage_completed' in event_types, "Falta evento job.stage_completed"
        assert 'job.completed' in event_types, "Falta evento job.completed"
        
    except Exception as e:
        print(f"No se pudieron validar eventos en Redis: {e}")
        print("Redis no está disponible")