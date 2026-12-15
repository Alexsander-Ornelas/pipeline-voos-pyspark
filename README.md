# Pipeline de voos em PySpark

![testes](https://github.com/Alexsander-Ornelas/pipeline-voos-pyspark/actions/workflows/testes.yml/badge.svg)

Pipeline em camadas (bronze, prata e ouro) que transforma 336.776 voos reais em um modelo estrela pronto para o Power BI, com testes de qualidade em cada etapa e reprocessamento por mês.

**Pergunta de negócio:** quais companhias e horários concentram os atrasos nos aeroportos de Nova York?

## Arquitetura

```mermaid
flowchart LR
    O[CSV<br>voos, clima, aeronaves,<br>aeroportos, companhias] --> B[Bronze<br>cópia fiel, tudo em texto]
    B --> P[Prata<br>tipos, limpeza,<br>regras]
    P --> Q[Quarentena<br>linhas rejeitadas<br>e o motivo]
    P --> U[Ouro<br>modelo estrela]
    U --> BI[Power BI / SQL]
```

## Resultados

Números gerados por `python main.py` com os dados de 2013:

| Indicador | Valor |
|---|---|
| Voos previstos | 336.776 |
| Cancelados | 8.255 (2,45%) |
| Chegadas com 15 min ou mais de atraso | 24,47% |
| Atrasos de manhã, à tarde e à noite | 15,3% · 27,9% · 34,9% |
| Atrasos sem chuva e com chuva | 22,8% · 48,6% |

Voar cedo reduz bastante a chance de atraso. Com chuva na hora da partida, o percentual de atraso é cerca do dobro. Isso mostra associação, não prova que a chuva seja a única causa.

## Problemas encontrados nos dados

| Problema | Decisão |
|---|---|
| Hora gravada como inteiro (`517` = 05:17) e meia-noite como `2400` | A partida real é calculada somando o atraso à hora prevista, o que também resolve a virada do dia |
| Vento de 1.048 mph em uma leitura | Acima de 150 mph vira nulo, e o restante da leitura é mantido |
| 4 destinos fora do cadastro de aeroportos (7.602 voos) | Entram na dimensão como "Não cadastrado", para os voos não sumirem no JOIN |
| 721 aeronaves usadas em voos e fora do cadastro | Mesmo tratamento |
| 2.512 voos sem matrícula e 1.573 sem leitura de clima | Ficam no fato e geram um aviso no relatório de qualidade |

## Modelo estrela

O fato tem **uma linha por voo previsto**, inclusive os cancelados.

```mermaid
erDiagram
    dim_data ||--o{ fato_voos : sk_data
    dim_companhia ||--o{ fato_voos : sk_companhia
    dim_aeroporto ||--o{ fato_voos : sk_aeroporto_origem
    dim_aeroporto ||--o{ fato_voos : sk_aeroporto_destino
    dim_aeronave ||--o{ fato_voos : sk_aeronave
```

Há também `agg_pontualidade_mensal`, por mês, companhia e aeroporto de origem. Ele guarda somas e contagens, não percentuais, porque a média de percentuais daria um resultado errado.

## Como executar

**Pelo navegador, sem instalar nada:** em *Code > Codespaces > Create codespace*, espere a instalação e rode:

```bash
python main.py              # ano inteiro
python main.py --meses 2    # reprocessa só fevereiro
pytest                      # testes unitários
```

**Na sua máquina:** Python 3.11 e Java 17, depois `pip install -r requirements.txt`. No Windows, use o WSL, porque o Spark precisa de componentes extras para gravar arquivos.

## Decisões técnicas

- **Reprocessar é seguro.** Voos são particionados por mês, e cada carga substitui só a partição daquele mês. Rodar duas vezes não duplica dados.
- **Bronze em texto.** Se uma regra mudar, dá para refazer a prata sem buscar a origem de novo.
- **Quarentena em vez de descarte.** Linhas inválidas são guardadas com o motivo. Nesta base nenhuma foi rejeitada, e os testes unitários cobrem as seis regras.
- **Chave substituta por hash.** O mesmo código gera sempre a mesma chave, então reprocessar um mês não quebra os outros.
- **Erro para, aviso registra.** Chave duplicada ou total divergente interrompe o pipeline. Campo opcional vazio só aparece no relatório.

## Limitações

- Os dados são de 2013 e de três aeroportos (EWR, JFK e LGA).
- Roda em uma máquina só. Em Databricks ou Microsoft Fabric, eu trocaria Parquet por tabelas Delta e agendaria a carga em um orquestrador.

## Estrutura

```
main.py              executa o pipeline
src/voos/            bronze, prata, ouro e qualidade
sql/analises.sql     consultas sobre a camada ouro
tests/               testes unitários
```

**Dados:** [nycflights13](https://github.com/machow/nycflights13) (CC0), a partir dos registros públicos do Departamento de Transportes dos EUA.
