# Document Processing Gateway

Microservicio en Python/FastAPI que orquesta el procesamiento asincronico de documentos mediante un pipeline configurable de proveedores externos simulados. El sistema permite crear jobs, consultar su estado, cancelarlos, listarlos y publicar eventos de cada transicion relevante para que servicios downstream puedan reaccionar.

El proyecto fue desarrollado como resolucion a la consigna tecnica orientada a evaluar diseno de APIs, orquestacion asincronica, abstraccion de proveedores, event streaming, manejo de errores y testing, provista por el equipo tecnico de Inceptia Ai.

## Contexto

El gateway recibe documentos con metadata basica y contenido simulado (como string en este caso). 
Cada documento se procesa a traves de hasta tres etapas secuenciales:

- Extraccion: recibe contenido crudo y devuelve texto extraido.
- Analisis: recibe texto extraido y devuelve informacion analizada.
- Enriquecimiento: recibe el resultado del analisis y devuelve metadata enriquecida.

La ejecucion exacta depende del pipeline enviado al crear el job. Por ejemplo, un documento puede ejecutar solo extraccion y analisis, o ejecutar las tres etapas completas. Ademas, cada cambio relevante en el ciclo de vida del job se publica como evento en un stream persistente, con soporte para consumer groups y la confirmacion del procesamiento.

## Resolucion implementada

La solucion esta organizada en capas simples:

- `app/api`: endpoints REST expuestos con FastAPI.
- `app/modelos`: modelo de dominio del job, estados y etapas.
- `app/servicios`: logica de negocio para gestion de jobs y ejecucion del pipeline.
- `app/proveedores`: proveedores externos simulados detras de una abstraccion comun.
- `app/eventos`: publicador y consumidor de eventos usando Redis Streams.
- `app/workers`: ejecucion asincronica del pipeline en segundo plano.
- `app/infrastructura`: configuracion de infraestructura compartida.
- `tests`: pruebas unitarias e integracion del flujo principal.

El foco esta puesto en separar la logica del gateway de los proveedores externos y del mecanismo de streaming, de modo que esas piezas puedan reemplazarse sin cambiar el modelo central del procesamiento.

## API REST

La API expone operaciones para administrar el ciclo de vida del procesamiento.

### Crear un job

`POST /jobs`

Payload:

```json
{
  "nombre": "contrato.txt",
  "tipo": "txt",
  "contenido": "Contenido simulado del documento",
  "pipeline_config": ["extraccion", "analisis", "enriquecimiento"]
}
```

Respuesta:

```json
{
  "job_id": "uuid-del-job"
}
```

Al crear el job se registra en memoria, se publica el evento `job.created` y se dispara la ejecucion asincronica del pipeline.

### Consultar estado de un job

`GET /jobs/{job_id}`

Devuelve el estado actual, la etapa en curso, resultados parciales y timestamps.

### Cancelar un job

`POST /jobs/{job_id}/cancel`

Cancela un job siempre que no haya finalizado. Un job en estado `completed` o `failed` no puede cancelarse.

### Listar jobs

`GET /jobs`

Lista todos los jobs registrados.

`GET /jobs?estado=completed`

Permite filtrar por estado.

## Estados del job

Cada job tiene un ciclo de vida explicito:

- `pending`: creado, pendiente de ejecucion.
- `processing`: pipeline en curso.
- `completed`: pipeline finalizado correctamente.
- `failed`: alguna etapa fallo luego de aplicar la estrategia de retry.
- `cancelled`: job cancelado antes de finalizar.

Las transiciones se validan desde el modelo de dominio para evitar cambios inconsistentes, por ejemplo completar un job que no esta en procesamiento o cancelar un job ya finalizado.

## Pipeline de procesamiento

El pipeline se ejecuta de forma secuencial segun las etapas recibidas en `pipeline_config`.

Etapas soportadas:

- `extraccion`
- `analisis`
- `enriquecimiento`

Ejemplo de pipeline parcial:

```json
{
  "pipeline_config": ["extraccion", "analisis"]
}
```

Ejemplo de pipeline completo:

```json
{
  "pipeline_config": ["extraccion", "analisis", "enriquecimiento"]
}
```

Cada proveedor implementa una interfaz comun definida en `ProveedorBase`, lo que permite intercambiar implementaciones sin modificar la logica central del gateway. Para extraccion existen dos variantes mock, `ExtractorFast` y `ExtractorSlow`, que demuestran la posibilidad de tener proveedores alternativos con distinta latencia.

Las latencias simuladas permiten que el comportamiento asincronico tenga sentido durante las pruebas:

- `ExtractorFast`: aproximadamente 100 ms.
- `ExtractorSlow`: aproximadamente 2 s.
- `Analizador`: aproximadamente 300 ms.
- `Enriquecedor`: aproximadamente 200 ms.

## Event streaming

La solucion utiliza Redis Streams como mecanismo de event streaming. La eleccion se basa en tres capacidades requeridas por la consigna:

- Persistencia de mensajes: los eventos quedan registrados en el stream.
- Consumer groups: multiples consumidores pueden leer el mismo stream de forma coordinada.
- la confirmacion del procesamiento explicito: un evento se confirma con `XACK` solo despues de ser procesado.

Stream utilizado:

```text
jobs_stream
```

Consumer group utilizado:

```text
jobs_group
```

Eventos publicados por el gateway:

- `job.created`: se recibio un documento para procesar.
- `job.started`: comenzo la ejecucion del pipeline.
- `job.stage_started`: comenzo una etapa.
- `job.stage_completed`: finalizo una etapa con resultado parcial.
- `job.completed`: finalizo todo el pipeline.
- `job.failed`: fallo una etapa o el pipeline.
- `job.cancelled`: se cancelo un job durante la ejecucion.

Cada evento incluye al menos:

- `event_type`
- `job_id`
- `timestamp`
- `payload`

El consumidor incluido en `app/eventos/consumer.py` simula un servicio downstream que lee eventos desde el stream usando consumer groups, procesa cada mensaje y confirma su lectura mediante la confirmacion del procesamiento.

## Manejo de errores y resiliencia

La ejecucion de proveedores externos esta protegida con una estrategia simple de retry con backoff exponencial. Si una etapa falla, el gateway reintenta antes de marcar el job como fallido.

La estrategia implementada busca preservar el progreso ya alcanzado:

- Los resultados parciales se guardan etapa por etapa.
- Si una etapa posterior falla, los resultados previos quedan disponibles en el estado del job.
- El job pasa a `failed` cuando se agotan los reintentos.
- La publicacion de eventos no interrumpe el pipeline si Redis no responde.

Esta ultima decision evita que una caida temporal del broker bloquee el procesamiento del documento. 

## Bonus gRPC

El repositorio incluye una definicion inicial de interfaz gRPC en `app/grpc`. La intencion es exponer operaciones equivalentes a la API REST compartiendo la misma capa de servicio para no duplicar logica de negocio.

El foco principal de la entrega esta en la API REST y el pipeline asincronico. La capa gRPC queda como extension opcional.

## Requisitos

- Python 3.10 o superior.
- Redis 7 o compatible.
- Docker y Docker Compose, opcional para levantar infraestructura.

Dependencias principales:

- FastAPI
- Uvicorn
- Redis Python client
- Pydantic
- Pytest
- Pytest Asyncio
- gRPC tooling

## Instalacion local

Crear y activar un entorno virtual:

```bash
python3 -m venv venv
source venv/bin/activate
```

Instalar dependencias:

```bash
pip install -r requirements.txt
```

Levantar Redis local:

```bash
docker compose up redis
```

Ejecutar la API:

```bash
uvicorn app.main:app --reload
```

La API queda disponible en:

```text
http://127.0.0.1:8000
```

La documentacion interactiva de FastAPI queda disponible en:

```text
http://127.0.0.1:8000/docs
```

## Ejecucion con Docker Compose

El proyecto incluye `docker-compose.yml` para levantar Redis, la API y el consumidor de eventos.

```bash
docker compose up --build
```

Servicios esperados:

- API: `http://127.0.0.1:8000`
- Redis: `localhost:6379`
- Consumer de eventos: proceso separado leyendo `jobs_stream`

## Ejemplos de uso

Crear un job:

```bash
curl -X POST http://127.0.0.1:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "nombre": "contrato.txt",
    "tipo": "txt",
    "contenido": "Este es el contenido del documento",
    "pipeline_config": ["extraccion", "analisis", "enriquecimiento"]
  }'
```

Consultar estado:

```bash
curl http://127.0.0.1:8000/jobs/{job_id}
```

Listar jobs:

```bash
curl http://127.0.0.1:8000/jobs
```

Filtrar por estado:

```bash
curl "http://127.0.0.1:8000/jobs?estado=completed"
```

Cancelar un job:

```bash
curl -X POST http://127.0.0.1:8000/jobs/{job_id}/cancel
```

## Pruebas

Para ejecutar la suite completa es obligatorio tener Redis levantado en `localhost:6379`, ya que las pruebas de eventos e integracion validan la publicacion real sobre Redis Streams.

Las pruebas cubren:

- Transiciones de estado del modelo `Job`.
- Validacion de cancelacion.
- Ejecucion del pipeline completo.
- Ejecucion de pipelines parciales.
- Publicacion de eventos.
- Flujo de integracion: creacion de job, procesamiento, eventos y finalizacion.

Levantar Redis antes de correr la suite:

```bash
docker compose up redis
```

Ejecutar toda la suite:

```bash
PYTHONPATH=. pytest -v
```

Ejecutar solo pruebas unitarias del modelo y pipeline:

```bash
PYTHONPATH=. pytest -v tests/test_job.py tests/test_pipeline.py
```

Ejecutar pruebas de eventos e integracion:

```bash
PYTHONPATH=. pytest -v tests/test_eventos.py tests/test_integration.py
```

El uso de `PYTHONPATH=.` asegura que Python resuelva correctamente el paquete `app` desde la raiz del repositorio durante la ejecucion de tests.

## Criterios de cumplimiento

La implementacion cubre los puntos principales de la consigna:

- API REST para crear, consultar, cancelar y listar jobs.
- Ciclo de vida con estados claros.
- Pipeline secuencial configurable.
- Proveedores externos simulados detras de una abstraccion.
- Variantes mock para demostrar reemplazo de proveedores.
- Latencia simulada en los proveedores.
- Publicacion de eventos por transiciones relevantes.
- Event streaming con Redis Streams, consumer groups y la confirmacion del procesamiento.
- Consumer downstream simulado.
- Retry con backoff como estrategia de resiliencia.
- Tests unitarios e integracion.
- Dockerfile y Docker Compose para ejecucion local.

## Consideraciones de diseno

El almacenamiento de jobs se mantiene en memoria para simplificar la prueba tecnica. Esto permite concentrar la implementacion en la orquestacion, el pipeline y el streaming de eventos sin introducir una base de datos adicional.

Para una evolucion productiva, los siguientes pasos recomendables serian:

- Persistir jobs en una base de datos.
- Agregar un outbox transaccional para eventos.
- Configurar Redis completamente por variables de entorno.
- Agregar timeouts explicitos por proveedor.
- Mejorar observabilidad con logs estructurados y metricas.
- Completar la interfaz gRPC como alternativa real a REST.
