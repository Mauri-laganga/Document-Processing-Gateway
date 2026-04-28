from fastapi import FastAPI
from app.api.routes import router

app = FastAPI(title="Document Processing Gateway")

app.include_router(router)


@app.on_event("startup")
async def mostrar_documentacion():
    print("Documentacion disponible en: http://127.0.0.1:8000/docs")
