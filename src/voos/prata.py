"""Prata: tipos corretos, nomes em português, regras de limpeza e quarentena."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from .config import VENTO_MAXIMO_MPH, Camadas

CHAVE_VOO = ["data_voo", "cod_companhia", "numero_voo", "origem"]


def texto(coluna: str):
    """Remove espaços e transforma 'NA' e vazio em nulo."""
    limpo = F.trim(F.col(coluna))
    return F.when(limpo.isin("NA", ""), None).otherwise(limpo)


def numero(coluna: str, tipo: str = "int"):
    # Passa por double porque a origem mistura "15" e "15.0".
    return texto(coluna).cast("double").cast(tipo)


def tratar_voos(bruto: DataFrame) -> DataFrame:
    """Converte os voos e marca, em `motivo_rejeicao`, as linhas que não podem seguir."""
    hhmm = numero("sched_dep_time")
    tipado = bruto.select(
        F.make_date(numero("year"), numero("month"), numero("day")).alias("data_voo"),
        texto("carrier").alias("cod_companhia"),
        numero("flight").alias("numero_voo"),
        texto("tailnum").alias("matricula"),
        texto("origin").alias("origem"),
        texto("dest").alias("destino"),
        hhmm.alias("_hhmm"),
        numero("dep_delay").alias("atraso_partida_min"),
        numero("arr_delay").alias("atraso_chegada_min"),
        numero("air_time").alias("tempo_voo_min"),
        numero("distance").alias("distancia_milhas"),
        F.to_timestamp(texto("time_hour")).alias("hora_clima_utc"),
        F.col("mes"),
    )

    # A hora vem como inteiro HHMM: 517 = 05:17.
    prevista = F.to_timestamp(
        F.concat_ws(" ", F.col("data_voo").cast("string"), F.lpad(F.col("_hhmm").cast("string"), 4, "0")),
        "yyyy-MM-dd HHmm",
    )
    hora_valida = (F.col("_hhmm").between(0, 2359)) & (F.col("_hhmm") % 100 < 60)

    com_regras = (
        tipado.withColumn("partida_prevista", F.when(hora_valida, prevista))
        # Somar o atraso resolve a virada do dia. O campo original usa 2400 para meia-noite.
        .withColumn("partida_real", F.expr("partida_prevista + make_interval(0, 0, 0, 0, 0, atraso_partida_min, 0)"))
        .withColumn(
            "situacao",
            F.when(F.col("atraso_partida_min").isNull(), "Cancelado")
            .when(F.col("atraso_chegada_min").isNull(), "Sem registro de chegada")
            .otherwise("Realizado"),
        )
        .withColumn("_ordem", F.row_number().over(Window.partitionBy(*CHAVE_VOO).orderBy("_hhmm", "destino")))
    )

    return com_regras.withColumn(
        "motivo_rejeicao",
        F.when(F.col("data_voo").isNull(), "data inválida")
        .when(F.col("cod_companhia").isNull() | F.col("numero_voo").isNull(), "voo sem identificação")
        .when(F.col("origem").isNull() | F.col("destino").isNull(), "rota incompleta")
        .when(F.col("origem") == F.col("destino"), "origem igual ao destino")
        .when(~F.coalesce(hora_valida, F.lit(False)), "hora prevista inválida")
        .when(F.col("_ordem") > 1, "voo duplicado"),
    ).drop("_hhmm", "_ordem")


def tratar_clima(bruto: DataFrame) -> DataFrame:
    vento = numero("wind_speed", "double")
    return bruto.select(
        texto("origin").alias("origem"),
        F.to_timestamp(texto("time_hour")).alias("hora_utc"),
        F.round((numero("temp", "double") - 32) * 5 / 9, 1).alias("temperatura_c"),
        F.round(F.when(vento <= VENTO_MAXIMO_MPH, vento) * 1.609344, 1).alias("vento_kmh"),
        F.round(numero("precip", "double") * 25.4, 2).alias("chuva_mm"),
        F.round(numero("visib", "double") * 1.609344, 1).alias("visibilidade_km"),
    ).dropDuplicates(["origem", "hora_utc"])


def tratar_companhias(bruto: DataFrame) -> DataFrame:
    return bruto.select(texto("carrier").alias("cod_companhia"), texto("name").alias("companhia")).dropDuplicates(
        ["cod_companhia"]
    )


def tratar_aeroportos(bruto: DataFrame) -> DataFrame:
    return bruto.select(
        texto("faa").alias("cod_aeroporto"),
        texto("name").alias("aeroporto"),
        numero("lat", "double").alias("latitude"),
        numero("lon", "double").alias("longitude"),
        texto("tzone").alias("fuso"),
    ).dropDuplicates(["cod_aeroporto"])


def tratar_aeronaves(bruto: DataFrame) -> DataFrame:
    return bruto.select(
        texto("tailnum").alias("matricula"),
        numero("year").alias("ano_fabricacao"),
        texto("manufacturer").alias("fabricante"),
        texto("model").alias("modelo"),
        numero("seats").alias("assentos"),
    ).dropDuplicates(["matricula"])


def carregar(spark: SparkSession, camadas: Camadas, meses: list[int]) -> None:
    ler = lambda nome: spark.read.parquet(str(camadas.bronze / nome))  # noqa: E731
    destino = lambda nome: str(camadas.prata / nome)  # noqa: E731

    voos = tratar_voos(ler("voos").where(F.col("mes").isin(meses))).cache()
    aceitos = voos.where(F.col("motivo_rejeicao").isNull()).drop("motivo_rejeicao")
    aceitos.repartition("mes").write.mode("overwrite").partitionBy("mes").parquet(destino("voos"))

    # A quarentena também é regravada por mês. Sem rejeitados, a partição antiga é apagada.
    quarentena = voos.where(F.col("motivo_rejeicao").isNotNull())
    anteriores = _quarentena_de_outros_meses(spark, camadas, meses)
    if anteriores is not None:
        quarentena = quarentena.unionByName(anteriores)
    quarentena.localCheckpoint().coalesce(1).write.mode("overwrite").parquet(destino("voos_quarentena"))
    voos.unpersist()

    tratar_clima(ler("clima")).write.mode("overwrite").parquet(destino("clima"))
    tratar_companhias(ler("companhias")).write.mode("overwrite").parquet(destino("companhias"))
    tratar_aeroportos(ler("aeroportos")).write.mode("overwrite").parquet(destino("aeroportos"))
    tratar_aeronaves(ler("aeronaves")).write.mode("overwrite").parquet(destino("aeronaves"))


def _quarentena_de_outros_meses(spark: SparkSession, camadas: Camadas, meses: list[int]):
    caminho = camadas.prata / "voos_quarentena"
    if not caminho.exists():
        return None
    return spark.read.parquet(str(caminho)).where(~F.col("mes").isin(meses))
