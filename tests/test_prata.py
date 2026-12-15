import pytest

from voos.prata import tratar_clima, tratar_voos


def tratar(spark, *linhas):
    """Devolve as horas como texto, para o teste não depender do fuso da máquina."""
    voos = tratar_voos(spark.createDataFrame(list(linhas)))
    return voos.withColumns({c: voos[c].cast("string") for c in ("partida_prevista", "partida_real")}).collect()


def test_hora_prevista_no_formato_hhmm(spark, voo):
    linha = tratar(spark, voo())[0]
    assert linha.partida_prevista == "2013-01-01 05:15:00"
    assert linha.partida_real == "2013-01-01 05:17:00"
    assert linha.motivo_rejeicao is None


def test_atraso_que_passa_da_meia_noite_muda_o_dia(spark, voo):
    linha = tratar(spark, voo(sched_dep_time="2350", dep_delay="20"))[0]
    assert linha.partida_real == "2013-01-02 00:10:00"


def test_partida_adiantada(spark, voo):
    assert tratar(spark, voo(sched_dep_time="5", dep_delay="-10"))[0].partida_real == "2012-12-31 23:55:00"


@pytest.mark.parametrize(
    "mudancas, situacao",
    [
        ({}, "Realizado"),
        ({"dep_delay": "NA", "arr_delay": "NA"}, "Cancelado"),
        ({"arr_delay": "NA"}, "Sem registro de chegada"),
    ],
)
def test_situacao(spark, voo, mudancas, situacao):
    assert tratar(spark, voo(**mudancas))[0].situacao == situacao


@pytest.mark.parametrize(
    "mudancas, motivo",
    [
        ({"month": "2", "day": "30"}, "data inválida"),
        ({"flight": "NA"}, "voo sem identificação"),
        ({"dest": ""}, "rota incompleta"),
        ({"dest": "EWR"}, "origem igual ao destino"),
        ({"sched_dep_time": "1275"}, "hora prevista inválida"),
        ({"sched_dep_time": "NA"}, "hora prevista inválida"),
    ],
)
def test_linha_ruim_vai_para_quarentena(spark, voo, mudancas, motivo):
    assert tratar(spark, voo(**mudancas))[0].motivo_rejeicao == motivo


def test_duplicado_mantem_so_um(spark, voo):
    motivos = {linha.motivo_rejeicao for linha in tratar(spark, voo(), voo())}
    assert motivos == {None, "voo duplicado"}


def test_vento_impossivel_vira_nulo(spark):
    base = dict(origin="EWR", temp="50", precip="0.1", visib="10")
    linhas = [
        dict(base, time_hour="2013-01-01T10:00:00Z", wind_speed="1048.36"),
        dict(base, time_hour="2013-01-01T11:00:00Z", wind_speed="10"),
    ]
    com_erro, valida = tratar_clima(spark.createDataFrame(linhas)).orderBy("hora_utc").collect()
    assert com_erro.vento_kmh is None
    assert valida.vento_kmh == 16.1
    assert (valida.temperatura_c, valida.chuva_mm) == (10.0, 2.54)
