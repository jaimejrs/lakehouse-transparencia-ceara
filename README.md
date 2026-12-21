# Lakehouse de transparência pública do Ceará

Integramos dados públicos de contratos, empenhos e ordens bancárias do Ceará em uma base analítica consultável (API pública + PostgreSQL → Bronze HDFS → Silver PySpark/Iceberg → Gold dbt/Trino → ML e painéis).

![CI](https://github.com/jaimejrs/lakehouse-transparencia-ceara/actions/workflows/ci.yml/badge.svg)

## Decisão de engenharia demonstrável

Este projeto foi desenvolvido em equipe. Corrigi a regra de atualização em PySpark e Apache Iceberg ([commit `b6186d9`](https://github.com/jaimejrs/lakehouse-transparencia-ceara/commit/b6186d9be6648b658215d8c8b01616c94b91da54) em [`src/spark_jobs/silver_job.py`](src/spark_jobs/silver_job.py#L225-L241)) para impedir que um lote antigo sobrescrevesse dados mais recentes. Os [testes de reprocessamento](tests/test_silver_job_spark.py#L168-L230) verificam se uma carga repetida mantém a contagem, se o registro de `2026-07-20` sobrevive à chegada de um lote antigo de `2026-07-10` e se um reprocessamento da mesma data (`>=`) atualiza o valor corrigido.

**Métricas de validação vs. testes em CI:**

| Origem | O que mede | Resultado registrado |
|---|---|---|
| Validação do ambiente (`28/07/2026`) | Retrato da camada Silver (4 tabelas) | **2.997.558 linhas** somadas (**216.358 contratos**, 1.376.379 empenhos, 1.399.810 ordens bancárias e 5.011 unidades gestoras) |
| Catálogo dbt ([`documentacao/testes-dbt.md`](documentacao/testes-dbt.md)) | Testes catalogados entre fontes, modelos e regras | **62 testes dbt catalogados** |
| GitHub Actions ([CI](.github/workflows/ci.yml) · [execução de referência](https://github.com/jaimejrs/lakehouse-transparencia-ceara/actions/runs/30700953268)) | Verificação automatizada a cada push/PR | `ruff` (lint/format), testes unitários Python, smoke test do Streamlit, testes Spark+Iceberg (`MERGE INTO`), `dbt parse` e `dbt build` com dados sintéticos mínimos em Trino+Iceberg+HMS efêmeros |

![Arquitetura do lakehouse](imgs/arquitetura-diagrama.svg)

## O que o projeto entrega

- **Ingestão incremental:** contratos da API Ceará Transparente e tabelas de empenhos, ordens bancárias e unidades gestoras de um PostgreSQL de origem, com paginação, processamento em lotes, watermark e validação.
- **Lakehouse Bronze → Silver → Gold:** JSON bruto em HDFS; tabelas Apache Iceberg em HDFS com Hive Metastore; transformação Silver em PySpark com `MERGE INTO` para evitar duplicatas entre cargas; marts dimensionais em dbt e Trino.
- **Consumo analítico:** fatos de contratos, empenhos e ordens bancárias, dimensões de órgão, credor, modalidade e tempo; consultas via Trino; painel Streamlit e monitoramento operacional em Superset.
- **Modelos e relatórios:** Isolation Forest para priorizar contratos atípicos, XGBoost quantílico para prever pagamentos trimestrais e relatório narrativo gerado a partir dos resultados calculados.
- **Operação e qualidade:** quatro DAGs Airflow encadeadas por Dataset, testes dbt, reconciliações, testes Python e integração contínua no GitHub Actions.

## Arquitetura

| Camada | Implementação | Responsabilidade |
|---|---|---|
| Fontes | API REST + PostgreSQL externo | Contratos, empenhos, ordens bancárias e unidades gestoras |
| Bronze | Python + WebHDFS, JSON | Preservar os registros extraídos e validar a entrada |
| Silver | PySpark + Apache Iceberg | Normalizar, tipar e deduplicar por chave de negócio |
| Gold | dbt + Trino + Apache Iceberg | Modelo estrela, histórico de credores com SCD2 e testes |
| ML e auditoria | Iceberg em schemas `ml` e `audit` | Scores, previsões, relatórios, reconciliação e métricas operacionais |
| Consumo | Trino, Streamlit, Superset | SQL, painéis de negócio e observabilidade |

O Airflow executa `bronze_extract → silver_transform → gold_load → ml_inference`. Cada etapa publica um Dataset consumido pela seguinte. O [diagrama técnico](documentacao/diagrama-arquitetura.md) detalha serviços, fluxos e decisões de arquitetura.

## Evidências e limites

Em uma validação registrada em **28/07/2026**, o ambiente do projeto continha, na Silver, **1.376.379 empenhos**, **1.399.810 ordens bancárias**, **216.358 contratos** e **5.011 unidades gestoras**. Esses números são um retrato daquela execução, não uma contagem atual em tempo real. O catálogo de qualidade descreve **62 testes dbt** entre modelos, fontes e regras de negócio; a integração contínua executa também testes Python, Spark e uma integração dbt em ambiente efêmero. Consulte [testes dbt](documentacao/testes-dbt.md) e a [documentação da Gold](documentacao/gold-dbt-trino.md).

A junção direta entre contratos da API e empenhos do PostgreSQL **não é garantida por uma chave única comum**. O projeto usa dimensões confiáveis para análise e trata vínculos entre processos/contratos como enriquecimento sujeito à cobertura documentada no [dicionário de dados](documentacao/dicionario-dados.md). Os scores de anomalia são sinais para investigação, não conclusões de irregularidade.

## Demonstração sem o PostgreSQL de origem (Spark + Iceberg)

É possível validar a normalização e a guarda de reprocessamento do `MERGE INTO` sem subir Airflow, HDFS, Hive Metastore ou o PostgreSQL de origem, reproduzindo exatamente os pré-requisitos do job [`spark-tests`](.github/workflows/ci.yml#L99-L119) da CI (**Java 17**, **Python 3.11** e **PySpark 3.5.3**):

```bash
python3.11 -m venv .venv-spark
source .venv-spark/bin/activate
pip install pandas==2.2.2 python-dotenv==1.0.1 pytest==8.2.2 pyspark==3.5.3
pytest -q tests/test_silver_job_spark.py
```

No Windows sem `HADOOP_HOME`/`winutils.exe`, o mesmo teste pode ser executado em container Linux (com acesso à internet na primeira execução para baixar o runtime Maven do Iceberg):

```bash
docker run --rm -v "$(pwd):/app" -w /app python:3.11-slim-bookworm bash -c \
  "apt-get update -qq && apt-get install -y -qq openjdk-17-jre-headless procps >/dev/null && \
   pip install -q pandas==2.2.2 python-dotenv==1.0.1 pytest==8.2.2 pyspark==3.5.3 && \
   pytest -q tests/test_silver_job_spark.py"
```

Confirme na saída do `pytest` que os testes de integração **executaram e passaram** (`passed`, sem `skipped` por ausência do `pyspark`). A suíte demonstra com Spark local + catálogo Iceberg em disco temporário:

- **Idempotência:** duas cargas idênticas de `unidade_gestora` mantêm exatamente **2 linhas** (`test_reprocessing_same_batch_keeps_row_count_stable`);
- **Proteção contra lote atrasado:** após carregar `2026-07-20` (`NOME NOVO`) e reprocessar `2026-07-10` (`NOME ANTIGO`), o nome de `2026-07-20` é preservado (`test_reprocessing_older_data_extracao_does_not_overwrite_newer_row`);
- **Reprocessamento na mesma data (`>=`):** dois valores divergentes na mesma `data_extracao` (`2026-07-20`) atualizam o registro, refletindo a granularidade diária da partição (`test_same_data_extracao_with_diverging_value_updates_row`).

## Executar localmente (stack completa)

**Pré-requisitos:** Docker Compose, acesso ao PostgreSQL de origem e credenciais adequadas para a fonte. A API de contratos é pública. O relatório narrativo requer `OPENAI_API_KEY`; as outras etapas devem ser configuradas conforme o ambiente. O stack completo usa vários serviços e exige recursos de máquina compatíveis.

```bash
git clone https://github.com/jaimejrs/lakehouse-transparencia-ceara.git
cd lakehouse-transparencia-ceara
cp .env.example .env
# Configure SOURCE_POSTGRES_URL, caminhos de armazenamento e demais valores em .env
docker compose up -d --build
```

Abra o Airflow em `http://localhost:8080`, habilite as DAGs `bronze_extract`, `silver_transform`, `gold_load` e `ml_inference`, e inicie a primeira:

```bash
docker exec datalab_airflow_scheduler airflow dags trigger bronze_extract
```

A interface do HDFS fica em `http://localhost:9870`; o Trino é publicado em `localhost:8085`. O PostgreSQL de **origem** não é provisionado pelo Compose: a variável `SOURCE_POSTGRES_URL` deve apontar para uma fonte acessível. O painel Streamlit e o Superset do ambiente compartilhado estão no [overlay de implantação](deploy/server-lakehouse/README.md), e não sobem automaticamente pelo Compose da raiz. A [configuração de ambiente](.env.example) e o [guia de exploração](documentacao/guia-de-exploracao.md) trazem as demais opções e consultas de exemplo.

Para desenvolver ou validar sem executar o pipeline completo:

```bash
python -m pytest tests/ -v
ruff check .
ruff format --check .
```

Os testes unitários usam mocks para serviços externos; os jobs de integração e o pipeline completo exigem suas respectivas dependências. A configuração de CI está em [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

## Código e documentação

| Diretório | Conteúdo |
|---|---|
| [`dags/`](dags/) | Orquestração Airflow e gatilhos entre camadas |
| [`src/extractors/`](src/extractors/) | Extração da API/PostgreSQL e escrita na Bronze |
| [`src/spark_jobs/`](src/spark_jobs/) | Transformação e carga incremental da Silver |
| [`dbt/`](dbt/) | Staging, dimensões, fatos, snapshot SCD2 e testes |
| [`models/`](models/) | Detecção de anomalias, previsão e relatório |
| [`streamlit/`](streamlit/) | Painel analítico de negócio |
| [`deploy/server-lakehouse/`](deploy/server-lakehouse/) | Serviços e rotinas do ambiente compartilhado |
| [`documentacao/`](documentacao/) | Arquitetura, dicionário, decisões e guias |
| [`tests/`](tests/) | Testes de extração, transformação e modelos |

As [capturas de tela](imgs/) mostram Airflow, HDFS, Trino, MLflow e painéis. A documentação técnica registra as escolhas, limitações e procedimentos de operação.
