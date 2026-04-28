import asyncio
from app.proveedores.base import ProveedorBase

class Analizador(ProveedorBase):
    async def ejecutar(self, input_data: str) -> str:
        await asyncio.sleep(0.3)
        return f"analisis: {input_data[:20]}"