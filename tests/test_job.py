from app.modelos.job import Job, Estados, Etapa

def crear_job_base():
    return Job(
        job_id="1",
        nombre_documento="doc",
        tipo_documento="txt",
        contenido="hola",
        pipeline_config=[Etapa.EXTRACCION]
    )

def test_estado_inicial():
    job = crear_job_base()
    assert job.estado == Estados.PENDIENTE

def test_transicion_iniciar():
    job = crear_job_base()
    job.iniciar()
    assert job.estado == Estados.PROCESANDO

def test_transicion_completar():
    job = crear_job_base()
    job.iniciar()
    job.completar()
    assert job.estado == Estados.COMPLETADO

def test_cancelar_job():
    job = crear_job_base()
    job.cancelar()
    assert job.estado == Estados.CANCELADO

def test_no_cancelar_completado():
    job = crear_job_base()
    job.iniciar()
    job.completar()

    try:
        job.cancelar()
        assert False, "Debe lanzar excepcion"
    except ValueError:
        assert True