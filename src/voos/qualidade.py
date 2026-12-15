"""Testes de qualidade. Um erro interrompe o pipeline; um aviso só é registrado."""
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Camadas


@dataclass
class Resultado:
    teste: str
    falhas: int
    nivel: str = "erro"

    @property
    def passou(self) -> bool:
        return self.falhas == 0


class QualidadeError(RuntimeError):
    pass


def duplicados(df: DataFrame, colunas: list[str]) -> int:
    return df.groupBy(*colunas).count().where("count > 1").count()


def nulos(df: DataFrame, colunas: list[str]) -> int:
    condicao = " OR ".join(f"{c} IS NULL" for c in colunas)
    return df.where(condicao).count()


def orfaos(fato: DataFrame, chave_fato: str, dimensao: DataFrame, chave_dim: str) -> int:
    d = dimensao.select(F.col(chave_dim).alias("_chave"))
    return fato.join(d, fato[chave_fato] == d["_chave"], "left_anti").count()


def verificar_prata(spark: SparkSession, camadas: Camadas) -> list[Resultado]:
    bronze = spark.read.parquet(str(camadas.bronze / "voos"))
    voos = spark.read.parquet(str(camadas.prata / "voos"))
    quarentena = spark.read.parquet(str(camadas.prata / "voos_quarentena"))
    return [
        Resultado("bronze = prata + quarentena", abs(bronze.count() - voos.count() - quarentena.count())),
        Resultado("voo único por data, companhia, número e origem",
                  duplicados(voos, ["data_voo", "cod_companhia", "numero_voo", "origem"])),
        Resultado("campos obrigatórios preenchidos",
                  nulos(voos, ["data_voo", "cod_companhia", "numero_voo", "origem", "destino", "partida_prevista"])),
        Resultado("distância maior que zero", voos.where("distancia_milhas <= 0 OR distancia_milhas IS NULL").count()),
        Resultado("linhas em quarentena", quarentena.count(), "aviso"),
        Resultado("voos sem matrícula da aeronave", nulos(voos, ["matricula"]), "aviso"),
    ]


def verificar_ouro(spark: SparkSession, camadas: Camadas) -> list[Resultado]:
    ler = lambda nome: spark.read.parquet(str(camadas.ouro / nome))  # noqa: E731
    fato = ler("fato_voos").cache()
    prata = spark.read.parquet(str(camadas.prata / "voos"))
    dimensoes = [
        ("dim_data", "sk_data", ["sk_data"]),
        ("dim_companhia", "sk_companhia", ["sk_companhia"]),
        ("dim_aeroporto", "sk_aeroporto", ["sk_aeroporto_origem", "sk_aeroporto_destino"]),
        ("dim_aeronave", "sk_aeronave", ["sk_aeronave"]),
    ]
    resultados = [Resultado("fato com o mesmo total da prata", abs(fato.count() - prata.count()))]
    for nome, chave_dim, chaves_fato in dimensoes:
        dimensao = ler(nome)
        resultados.append(Resultado(f"{nome}: chave única", duplicados(dimensao, [chave_dim])))
        for chave_fato in chaves_fato:
            resultados.append(Resultado(f"fato.{chave_fato} existe em {nome}", orfaos(fato, chave_fato, dimensao, chave_dim)))

    total_agregado = ler("agg_pontualidade_mensal").agg(F.sum("voos_previstos")).first()[0]
    resultados.append(Resultado("agregado com o mesmo total do fato", abs(fato.count() - total_agregado)))
    resultados.append(Resultado("voos sem leitura de clima", nulos(fato, ["temperatura_c"]), "aviso"))
    fato.unpersist()
    return resultados


def publicar(camada: str, resultados: list[Resultado]) -> None:
    print(f"\nQualidade: {camada}")
    for r in resultados:
        sinal = "ok   " if r.passou else ("AVISO" if r.nivel == "aviso" else "ERRO ")
        print(f"  [{sinal}] {r.teste}" + ("" if r.passou else f": {r.falhas:,}".replace(",", ".")))
    erros = [r.teste for r in resultados if not r.passou and r.nivel == "erro"]
    if erros:
        raise QualidadeError(f"{camada}: " + "; ".join(erros))
