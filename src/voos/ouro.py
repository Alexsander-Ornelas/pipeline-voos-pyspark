"""Ouro: modelo estrela e um agregado mensal, prontos para o Power BI."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import LIMITE_ATRASO_MIN, Camadas

NAO_INFORMADO = "Não informado"
NAO_CADASTRADO = "Não cadastrado"


def chave(*colunas):
    """Chave substituta estável: o mesmo código gera sempre o mesmo número."""
    return F.xxhash64(*[F.coalesce(F.col(c), F.lit(NAO_INFORMADO)) for c in colunas])


def completar_dimensao(dimensao: DataFrame, codigo: str, nome: str, usados: DataFrame) -> DataFrame:
    """Inclui os códigos que aparecem nos voos e faltam no cadastro.

    Sem isso, esses voos sumiriam em um INNER JOIN e os totais não bateriam.
    """
    completa = (
        dimensao.join(usados.select(codigo).distinct(), codigo, "full")
        .withColumn(codigo, F.coalesce(codigo, F.lit(NAO_INFORMADO)))
        .withColumn(
            nome,
            F.when(F.col(codigo) == NAO_INFORMADO, NAO_INFORMADO).otherwise(F.coalesce(nome, F.lit(NAO_CADASTRADO))),
        )
    )
    return completa


def montar_dim_data(spark: SparkSession, voos: DataFrame) -> DataFrame:
    anos = voos.select(F.min(F.year("data_voo")), F.max(F.year("data_voo"))).first()
    dias = F.create_map(
        *[F.lit(v) for par in enumerate(["Dom", "Seg", "Ter", "Qua", "Qui", "Sex", "Sáb"], 1) for v in par]
    )
    return (
        spark.sql(f"SELECT explode(sequence(DATE'{anos[0]}-01-01', DATE'{anos[1]}-12-31')) AS data")
        .withColumn("sk_data", F.date_format("data", "yyyyMMdd").cast("int"))
        .withColumn("ano", F.year("data"))
        .withColumn("trimestre", F.quarter("data"))
        .withColumn("mes", F.month("data"))
        .withColumn("dia_semana", dias[F.dayofweek("data")])
        .withColumn("fim_de_semana", F.dayofweek("data").isin(1, 7))
    )


def montar_fato(voos: DataFrame, clima: DataFrame) -> DataFrame:
    """Um registro por voo previsto. Voos cancelados ficam, com as medidas nulas."""
    v, c = voos.alias("v"), clima.alias("c")
    return v.join(
        c, (F.col("v.origem") == F.col("c.origem")) & (F.col("v.hora_clima_utc") == F.col("c.hora_utc")), "left"
    ).select(
        F.date_format("v.data_voo", "yyyyMMdd").cast("int").alias("sk_data"),
        chave("v.cod_companhia").alias("sk_companhia"),
        chave("v.origem").alias("sk_aeroporto_origem"),
        chave("v.destino").alias("sk_aeroporto_destino"),
        chave("v.matricula").alias("sk_aeronave"),
        "v.numero_voo",
        "v.partida_prevista",
        "v.partida_real",
        "v.situacao",
        "v.atraso_partida_min",
        "v.atraso_chegada_min",
        F.when(F.col("v.situacao") == "Realizado", (F.col("v.atraso_chegada_min") >= LIMITE_ATRASO_MIN).cast("int")).alias(
            "chegou_atrasado"
        ),
        "v.tempo_voo_min",
        "v.distancia_milhas",
        "c.temperatura_c",
        "c.vento_kmh",
        "c.chuva_mm",
        "c.visibilidade_km",
        "v.mes",
    )


def montar_agregado(fato: DataFrame) -> DataFrame:
    realizado = F.col("situacao") == "Realizado"
    return fato.groupBy("mes", "sk_companhia", "sk_aeroporto_origem").agg(
        F.count("*").alias("voos_previstos"),
        F.count(F.when(F.col("situacao") == "Cancelado", 1)).alias("voos_cancelados"),
        F.count(F.when(realizado, 1)).alias("voos_realizados"),
        F.sum("chegou_atrasado").alias("voos_atrasados"),
        F.sum("atraso_chegada_min").alias("soma_atraso_chegada_min"),
    )


def carregar(spark: SparkSession, camadas: Camadas, meses: list[int]) -> None:
    ler = lambda nome: spark.read.parquet(str(camadas.prata / nome))  # noqa: E731
    gravar = lambda df, nome: df.coalesce(1).write.mode("overwrite").parquet(str(camadas.ouro / nome))  # noqa: E731
    voos = ler("voos")

    gravar(montar_dim_data(spark, voos), "dim_data")

    companhias = completar_dimensao(ler("companhias"), "cod_companhia", "companhia", voos)
    gravar(companhias.withColumn("sk_companhia", chave("cod_companhia")), "dim_companhia")

    aeroportos_usados = voos.select(F.col("origem").alias("cod_aeroporto")).union(voos.select("destino"))
    aeroportos = completar_dimensao(ler("aeroportos"), "cod_aeroporto", "aeroporto", aeroportos_usados)
    gravar(aeroportos.withColumn("sk_aeroporto", chave("cod_aeroporto")), "dim_aeroporto")

    aeronaves = completar_dimensao(ler("aeronaves"), "matricula", "modelo", voos)
    gravar(aeronaves.withColumn("sk_aeronave", chave("matricula")), "dim_aeronave")

    (
        montar_fato(voos.where(F.col("mes").isin(meses)), ler("clima"))
        .repartition("mes")
        .write.mode("overwrite")
        .partitionBy("mes")
        .parquet(str(camadas.ouro / "fato_voos"))
    )
    gravar(montar_agregado(spark.read.parquet(str(camadas.ouro / "fato_voos"))), "agg_pontualidade_mensal")
