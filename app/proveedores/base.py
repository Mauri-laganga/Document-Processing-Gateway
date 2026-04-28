from abc import ABC, abstractmethod

class ProveedorBase(ABC):
    @abstractmethod
    async def ejecutar(self, input_data: str) -> str:
        pass