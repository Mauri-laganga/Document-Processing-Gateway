import asyncio
from app.proveedores.base import ProveedorBase

class ExtractorFast(ProveedorBase):
    async def ejecutar(self, input_data: str) -> str:
        await asyncio.sleep(0.1)
        return f"texto extraido rapido: {input_data}"

class ExtractorSlow(ProveedorBase):
    async def ejecutar(self, input_data: str) -> str:
        await asyncio.sleep(2)
        return f"texto extraido lento: {input_data}"