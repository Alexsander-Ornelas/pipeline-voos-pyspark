"""Bronze: cópia fiel da origem. Tudo em texto, mais a data de carga e o arquivo."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Camadas

TABELAS = {
    "companhias": "airlines.csv",
    "aeroportos": "airports.csv",
    "aeronaves": "planes.csv",
    "clima": "weather.csv",
}


def ler_csv(spark: SparkSession, caminho) -> DataFrame:
    return (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(str(caminho))
        .withColumn("_arquivo", F.lit(caminho.name))
        .withColumn("_carregado_em", F.current_timestamp())
    )


def carregar(spark: SparkSession, camadas: Camadas, meses: list[int]) -> None:
    for tabela, arquivo in TABELAS.items():
        ler_csv(spark, camadas.origem / arquivo).write.mode("overwrite").parquet(str(camadas.bronze / tabela))

    voos = ler_csv(spark, camadas.origem / "flights.csv").withColumn("mes", F.col("month").cast("int"))
    (
        voos.where(F.col("mes").isin(meses))
        .repartition("mes")
        .write.mode("overwrite")
        .partitionBy("mes")
        .parquet(str(camadas.bronze / "voos"))
    )
