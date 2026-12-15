"""Executa o pipeline: origem -> bronze -> prata -> ouro.

    python main.py                 ano inteiro
    python main.py --meses 2 3     reprocessa só fevereiro e março
"""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "src"))

from voos import bronze, origem, ouro, prata, qualidade  # noqa: E402
from voos.config import RAIZ, Camadas  # noqa: E402
from voos.sessao import criar_sessao  # noqa: E402


def mostrar_consultas(spark, camadas: Camadas) -> None:
    for pasta in sorted(camadas.ouro.iterdir()):
        spark.read.parquet(str(pasta)).createOrReplaceTempView(pasta.name)
    for bloco in (RAIZ / "sql" / "analises.sql").read_text(encoding="utf-8").split(";"):
        if bloco.strip():
            print("\n" + bloco.strip().splitlines()[0])
            spark.sql(bloco).show(20, truncate=False)


def main() -> int:
    parser = argparse.ArgumentParser(description="Pipeline de voos em PySpark")
    parser.add_argument("--meses", type=int, nargs="+", choices=range(1, 13), default=list(range(1, 13)), metavar="MES")
    meses = sorted(set(parser.parse_args().meses))

    camadas = Camadas()
    spark = criar_sessao()
    inicio = time.perf_counter()
    try:
        origem.extrair(camadas.origem)
        for nome, etapa in (("bronze", bronze), ("prata", prata), ("ouro", ouro)):
            t = time.perf_counter()
            etapa.carregar(spark, camadas, meses)
            print(f"{nome}: {time.perf_counter() - t:.1f}s (meses {meses[0]} a {meses[-1]})")
            if nome != "bronze":
                qualidade.publicar(nome, getattr(qualidade, f"verificar_{nome}")(spark, camadas))
        mostrar_consultas(spark, camadas)
        print(f"Concluído em {time.perf_counter() - inicio:.1f}s")
        return 0
    except qualidade.QualidadeError as erro:
        print(f"\nPipeline interrompido. {erro}", file=sys.stderr)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
