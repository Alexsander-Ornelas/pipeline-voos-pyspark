"""Caminhos e constantes do projeto."""
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
DADOS = RAIZ / "dados"

# Padrão do Departamento de Transportes dos EUA: atraso é chegar 15 min ou mais depois.
LIMITE_ATRASO_MIN = 15

# Acima disso é erro de sensor. O dado de origem tem uma leitura de 1.048 mph.
VENTO_MAXIMO_MPH = 150


class Camadas:
    """Pastas de cada camada. Os testes usam uma pasta temporária."""

    def __init__(self, base: Path = DADOS):
        self.origem = base / "origem"
        self.bronze = base / "bronze"
        self.prata = base / "prata"
        self.ouro = base / "ouro"
