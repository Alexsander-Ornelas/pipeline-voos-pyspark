import pytest

from voos.sessao import criar_sessao


@pytest.fixture(scope="session")
def spark():
    sessao = criar_sessao("testes")
    yield sessao
    sessao.stop()


@pytest.fixture
def voo():
    """Um voo válido, no formato da origem. Cada teste muda só o que precisa."""
    base = dict(
        year="2013", month="1", day="1", sched_dep_time="515", dep_delay="2.0", arr_delay="11.0", carrier="UA",
        flight="1545", tailnum="N14228", origin="EWR", dest="IAH", air_time="227.0", distance="1400",
        time_hour="2013-01-01T10:00:00Z", mes=1,
    )
    return lambda **mudancas: {**base, **mudancas}
