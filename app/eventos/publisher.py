import json
from datetime import datetime
from app.infrastructura.redis import redis_client

STREAM_NAME = "jobs_stream"

class EventPublisher:
    def publicar(self, event_type: str, job_id: str, payload: dict):
        evento = {
            "event_type": event_type,
            "job_id": job_id,
            "timestamp": datetime.utcnow().isoformat(),
            "payload": json.dumps(payload),
        }
        
        try:
            redis_client.xadd(STREAM_NAME, evento)
            print(f"EVENTO PUBLICADO: {event_type} - {job_id}")
        except Exception as e:
            print(f"No se pudo publicar evento {event_type} para job {job_id}: {str(e)}")
            print(f"El evento no se persistio, pero el proceso continua sin interrupciones")