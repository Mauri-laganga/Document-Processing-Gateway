import time
from app.infrastructura.redis import redis_client

STREAM_NAME = "jobs_stream"
GROUP_NAME = "jobs_group"
CONSUMER_NAME = "consumer_1"

class EventConsumer:
    def __init__(self):
        self.running = True
        self._crear_grupo()

    def _crear_grupo(self):
        try:
            redis_client.xgroup_create(
                STREAM_NAME,
                GROUP_NAME,
                id="0",
                mkstream=True
            )
        except Exception:
            pass

    def detener(self):
        self.running = False

    def consumir(self):
        print("Consumer escuchando eventos")

        while self.running:
            try:
                mensajes = redis_client.xreadgroup(
                    groupname=GROUP_NAME,
                    consumername=CONSUMER_NAME,
                    streams={STREAM_NAME: ">"},
                    count=10,
                    block=5000
                )

                if not mensajes:
                    continue
                for stream, events in mensajes:
                    for event_id, data in events:
                        try:
                            print(f"[EVENTO] id={event_id} data={data}")
                            self._procesar_evento(data)
                            redis_client.xack(STREAM_NAME, GROUP_NAME, event_id)
                        except Exception as e:
                            print(f"[ERROR] procesando evento {event_id}: {e}")
            except Exception as e:
                print(f"[ERROR] leyendo del stream: {e}")
                time.sleep(1)
        print("Consumer detenido correctamente")

    def _procesar_evento(self, data):
        event_type = data.get('event_type')
        job_id = data.get('job_id')

        if event_type == 'job.created':
            print(f"[DOWNSTREAM] Job {job_id} creado - Registrando en auditoría")
            
        elif event_type == 'job.stage_started':
            payload = data.get('payload', '{}')
            print(f"[DOWNSTREAM] Etapa iniciada para job {job_id} - Notificando stakeholders")
            
        elif event_type == 'job.stage_completed':
            print(f"[DOWNSTREAM] Etapa completada para job {job_id} - Actualizando dashboard")
            
        elif event_type == 'job.completed':
            print(f"[DOWNSTREAM] Job {job_id} completado exitosamente")
            print(f"[DOWNSTREAM] Enviando notificación al cliente y generando reporte")
            
        elif event_type == 'job.failed':
            print(f"[DOWNSTREAM] Job {job_id} falló - Alertando al equipo de soporte")
            
        elif event_type == 'job.cancelled':
            print(f"[DOWNSTREAM] Job {job_id} cancelado - Liberando recursos")
        
        print(f"[DOWNSTREAM] Evento procesado: tipo={event_type} job={job_id}")