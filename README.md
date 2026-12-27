# Pipeline de Dados — Motor de Cálculos e SLA (Arquitetura Medalhão)

![Dashboard Visão Geral](dashboard_.png)

**[Acessar Dashboard no Databricks](https://dbc-a2f0bc87-0e45.cloud.databricks.com/dashboardsv3/01f20166175310df8f3190199f321507/published?o=7474654492166548)**

Projeto de portfólio desenvolvido no **Databricks** aplicando a **Arquitetura Medalhão (Bronze, Prata e Ouro)**, **PySpark**, **Delta Lake** e **Spark SQL**.

O objetivo foi traduzir a lógica analítica de um sistema corporativo legado (originalmente estruturado em Excel VBA + Access) para uma arquitetura moderna, escalável e governada de dados — utilizando **dados 100% sintéticos**.

## Arquitetura do Projeto

`Dados Sintéticos (Python)` → **Bronze** *(Delta Raw)* → **Prata** *(Limpeza, Tipagem, Quarentena e MERGE)* → **Ouro** *(KPIs em Spark SQL)* → **Dashboard**

### Estrutura dos Notebooks
- `00_gerador_dados_ficticios.py`: Gera 4 tabelas sintéticas (`convenios`, `nt_valores_fixos`, `calculos_declaracao` e `calculo_formulas`) com erros propositais (duplicatas, datas em formatos misturados, valores monetários em texto e falhas de execução) e realiza a carga inicial na camada **Bronze**.
- `01_camada_prata.py`: Padronização e limpeza em **PySpark**:
  - Deduplicação de registros;
  - Tratamento de datas heterogêneas com `try_to_date` e `coalesce`;
  - Limpeza de strings monetárias (`R$`, vírgulas) para `DECIMAL(18,2)`;
  - Separação de falhas de execução em tabela de quarentena (`prata.formulas_erros_quarentena`);
  - Carga incremental e **idempotente** com `MERGE INTO` (Delta Lake).
- `02_camada_ouro.sql`: Modelagem analítica em **Spark SQL** gerando tabelas prontas para consumo executivo:
  - `ouro.kpi_mensal_convenios`: Volume de declarações (`NF` vs `FATURA`), % de divergência e taxa de aprovação de critérios.
  - `ouro.sla_por_empresa_categoria`: Prazo médio, mínimo e máximo em dias úteis por empresa e categoria.
  - `ouro.ranking_formulas_reprovadas`: Fórmulas com maior taxa de reprovação e erros de execução (integrando a tabela de quarentena).

## Tecnologias Utilizadas
- **Databricks** (Unity Catalog & AI/BI Dashboards)
- **PySpark** & **Spark SQL**
- **Delta Lake** (`MERGE INTO`)
- **Python**
