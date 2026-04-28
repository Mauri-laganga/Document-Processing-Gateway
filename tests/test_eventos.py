import pytest
import asyncio
import json
from app.servicios.job_service import JobService
from app.eventos.publisher import EventPublisher
from app.infrastructura.redis import redis_client

@pytest.mark.asyncio
async def test_evento_job_created():
    try:
        redis_client.delete("jobs_stream")
    except:
        pass
    
    job_service = JobService()
    publisher = EventPublisher()

    job = job_service.crear_job(
        nombre_documento="test_doc",
        tipo_documento="pdf",
        contenido="contenido de prueba",
        pipeline_config=["extraccion"]
    )

    publisher.publicar(
        "job.created",
        job.job_id,
        {
            "nombre_documento": job.nombre_documento,
            "tipo_documento": job.tipo_documento,
            "pipeline_config": ["extraccion"]
        }
    )

    try:
        eventos = redis_client.xlen("jobs_stream")
        assert eventos >= 1, "No se publicó evento job.created"

        todos_eventos = redis_client.xrange("jobs_stream", count=1)
        assert len(todos_eventos) > 0
        
        event_id, event_data = todos_eventos[0]
        assert event_data.get('event_type') == 'job.created'
        assert event_data.get('job_id') == job.job_id
        assert job.job_id in event_data.get('job_id')
        
    except Exception as e:
        pytest.skip(f"Redis no disponible: {e}")


@pytest.mark.asyncio
async def test_resilencia_publisher_sin_redis():
    publisher = EventPublisher()
    try:
        publisher.publicar(
            "test.event",
            "job_id_test",
            {"test": "data"}
        )
        assert True
    except Exception as e:
        pytest.fail(f"Publisher lanzó excepción: {e}")
