import asyncio
from app.proveedores.base import ProveedorBase

class Enriquecedor(ProveedorBase):
    async def ejecutar(self, input_data: str) -> str:
        await asyncio.sleep(0.2)
        return f"enriquecido: {input_data[:20]}"