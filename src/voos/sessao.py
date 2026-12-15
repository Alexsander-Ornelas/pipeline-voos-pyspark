"""Criação da sessão Spark."""
from pyspark.sql import SparkSession


def criar_sessao(nome: str = "pipeline-voos") -> SparkSession:
    spark = (
        SparkSession.builder.appName(nome)
        .master("local[*]")
        # Poucos dados: 200 partições (o padrão) criariam muitos arquivos minúsculos.
        .config("spark.sql.shuffle.partitions", "8")
        # Ao gravar um mês, substitui só a partição daquele mês.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
