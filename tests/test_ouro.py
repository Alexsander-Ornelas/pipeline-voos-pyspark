from voos.ouro import chave, completar_dimensao, montar_agregado, montar_fato
from voos.prata import tratar_voos

CLIMA = "origem string, hora_utc timestamp, temperatura_c double, vento_kmh double, chuva_mm double, visibilidade_km double"


def montar(spark, *linhas):
    return montar_fato(tratar_voos(spark.createDataFrame(list(linhas))), spark.createDataFrame([], CLIMA))


def test_atraso_comeca_em_15_minutos(spark, voo):
    fato = montar(spark, voo(flight="1", arr_delay="14"), voo(flight="2", arr_delay="15"), voo(flight="3", arr_delay="NA"))
    assert {r.numero_voo: r.chegou_atrasado for r in fato.collect()} == {1: 0, 2: 1, 3: None}


def test_voo_sem_clima_continua_no_fato(spark, voo):
    assert montar(spark, voo()).count() == 1


def test_codigo_fora_do_cadastro_entra_na_dimensao(spark):
    cadastro = spark.createDataFrame([("IAH", "Houston")], "cod string, nome string")
    usados = spark.createDataFrame([("IAH",), ("SJU",), (None,)], "cod string")
    completa = completar_dimensao(cadastro, "cod", "nome", usados)
    assert {r.cod: r.nome for r in completa.collect()} == {
        "IAH": "Houston", "SJU": "Não cadastrado", "Não informado": "Não informado",
    }


def test_chave_de_nulo_bate_com_nao_informado(spark):
    df = spark.createDataFrame([(None,), ("Não informado",)], "cod string")
    assert df.select(chave("cod").alias("sk")).distinct().count() == 1


def test_agregado_conta_cancelado_separado(spark, voo):
    fato = montar(spark, voo(flight="1"), voo(flight="2", dep_delay="NA", arr_delay="NA"), voo(flight="3", arr_delay="40"))
    r = montar_agregado(fato).first()
    assert (r.voos_previstos, r.voos_cancelados, r.voos_realizados, r.voos_atrasados) == (3, 1, 2, 1)
