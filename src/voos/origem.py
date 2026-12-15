"""Extrai os CSVs do pacote público nycflights13 para a pasta de origem."""
import shutil
import zipfile
from importlib.util import find_spec
from pathlib import Path

ARQUIVOS = ["airlines.csv", "airports.csv", "planes.csv", "weather.csv"]


def extrair(destino: Path) -> None:
    destino.mkdir(parents=True, exist_ok=True)
    pacote = Path(find_spec("nycflights13").origin).parent / "data"
    for nome in ARQUIVOS:
        shutil.copyfile(pacote / nome, destino / nome)
    with zipfile.ZipFile(pacote / "flights.csv.zip") as z:
        interno = next(n for n in z.namelist() if n.endswith("flights.csv") and "__MACOSX" not in n)
        with z.open(interno) as entrada, open(destino / "flights.csv", "wb") as saida:
            shutil.copyfileobj(entrada, saida)
