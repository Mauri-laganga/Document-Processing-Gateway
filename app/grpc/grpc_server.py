import grpc
from concurrent import futures
import job_pb2
import job_pb2_grpc
from app.servicios.job_service import JobService

job_service = JobService()

class JobServiceGRPC(job_pb2_grpc.JobServiceServicer):
    def CrearJob(self, request, context):
        job = job_service.crear_job(
            nombre_documento=request.nombre,
            tipo_documento=request.tipo,
            contenido=request.contenido,
            pipeline_config=["extraccion"]
        )
        return job_pb2.JobResponse(job_id=job.job_id)

    def ObtenerJob(self, request, context):
        job = job_service.obtener_job(request.job_id)
        return job_pb2.JobData(
            job_id=job.job_id,
            estado=job.estado.value
        )

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    job_pb2_grpc.add_JobServiceServicer_to_server(JobServiceGRPC(), server)
    server.add_insecure_port('[::]:50051')
    server.start()
    server.wait_for_termination()