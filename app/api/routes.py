from fastapi import APIRouter, HTTPException, Query
from typing import Optional
from app.servicios.job_service import JobService
from app.workers.job_worker import JobWorker

router = APIRouter()
job_service = JobService()
worker = JobWorker(job_service)

@router.post("/jobs")
async def crear_job(payload: dict):
    try:
        job = job_service.crear_job(
            nombre_documento=payload["nombre"],
            tipo_documento=payload["tipo"],
            contenido=payload["contenido"],
            pipeline_config=payload["pipeline_config"],
        )

        from app.eventos.publisher import EventPublisher
        publisher = EventPublisher()
        publisher.publicar(
            "job.created",
            job.job_id,
            {
                "nombre_documento": job.nombre_documento,
                "tipo_documento": job.tipo_documento,
                "pipeline_config": [etapa.value for etapa in job.pipeline_config]
            }
        )
        worker.ejecutar_job_en_background(job.job_id)
        return {"job_id": job.job_id}

    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except KeyError as e:
        raise HTTPException(status_code=400, detail=f"Campo requerido faltante: {str(e)}")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/jobs/{job_id}")
async def obtener_job(job_id: str):
    job = job_service.obtener_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job no encontrado")
    return job.to_dict()


@router.get("/jobs")
async def listar_jobs(estado: Optional[str] = Query(None)):
    jobs = job_service.listar_jobs(estado)
    return [job.to_dict() for job in jobs]

@router.post("/jobs/{job_id}/cancel")
async def cancelar_job(job_id: str):
    try:
        job = job_service.cancelar_job(job_id)
        return job.to_dict()
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))