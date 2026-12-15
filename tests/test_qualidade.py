import pytest

from voos.qualidade import QualidadeError, Resultado, duplicados, orfaos, publicar


def test_erro_interrompe_e_aviso_nao():
    publicar("teste", [Resultado("aviso", 5, "aviso"), Resultado("ok", 0)])
    with pytest.raises(QualidadeError):
        publicar("teste", [Resultado("falhou", 1)])


def test_encontra_duplicados_e_orfaos(spark):
    df = spark.createDataFrame([(1,), (1,), (2,)], "sk int")
    dim = spark.createDataFrame([(1,)], "id int")
    assert duplicados(df, ["sk"]) == 1
    assert orfaos(df, "sk", dim, "id") == 1
