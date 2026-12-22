# dara — Data Anomaly Root-cause Agent

> Pare de ler paredes de logs do Kubernetes. Deixe o agente investigar por você.

**dara** é um agente de IA autônomo que investiga falhas em pipelines de dados no **Apache Airflow**, **dbt** e **BigQuery** — e entrega um relatório de análise de causa raiz em segundos.

---

## O problema

Você recebe 8 e-mails como este às 3 da manhã:

```
❌ DAG dag_motorista_tech_tests_dbt falhou na task test_company_driver_block
Try: 3/2
Log: Pod dbt-motorista-tech-... returned a failure.
remote_pod: {'api_version': 'v1', 'kind': 'Pod', 'metadata': {'annotations': ...
[200 linhas de metadados do Kubernetes]
```

Para achar a causa raiz de verdade, você abre o Airflow, lê os logs das tasks, confere a saída dos testes do dbt, consulta o histórico de jobs do BigQuery, rastreia a linhagem — tudo manualmente.

**O dara faz tudo isso por você.**

---

## O que você recebe no lugar

```
🔴 INVESTIGAÇÃO CONCLUÍDA — dag_motorista_tech_tests_dbt

DIAGNÓSTICO
  Task test_company_driver_block falhou (try 3/3) em 2026-04-20 00:47
  Tipo: dbt test — not_null_company_driver_block_id

CAUSA RAIZ (85% de confiança)
  847 linhas com driver_id nulo na tabela raw.events
  → DAG dag_ingest_events também falhou às 23h14 (sem alerta configurado)
  → A ingestão incompleta alimentou o modelo stg_company_drivers com nulos

IMPACTO
  → tabela motorista_tech.company_driver_block_gold desatualizada
  → 2 modelos downstream afetados: fct_driver_blocks, dim_active_drivers

AÇÃO SUGERIDA
  1. Corrigir falha na ingestão (dag_ingest_events, task upload_to_gcs)
  2. Rerodar dag_motorista_tech_tests_dbt após ingestão completa
```

---

## Como funciona

```
Airflow on_failure_callback
         │
         ▼
    dara investigate
         │
    ┌────┴─────────────────────────┐
    │    Claude (loop de tool use)  │
    │  ┌──────────────────────────┐ │
    │  │ get_dag_run_summary      │─┼──► Airflow REST API
    │  │ get_task_log             │─┼──► Airflow REST API
    │  │ get_dbt_model_for_task   │─┼──► manifest.json
    │  │ get_upstream_lineage     │─┼──► manifest.json
    │  │ get_bq_recent_failures   │─┼──► BigQuery INFORMATION_SCHEMA
    │  │ check_table_freshness    │─┼──► BigQuery
    │  └──────────────────────────┘ │
    └────────────────┬──────────────┘
                     │
                     ▼
              Relatório de RCA (terminal / markdown / webhook)
```

O dara executa um **loop ReAct** com o tool use nativo do Claude: coleta evidências dos três sistemas, formula hipóteses e itera até chegar a uma conclusão.

---

## Instalação

```bash
pip install dara-agent
```

Ou com `uv`:

```bash
uv tool install dara-agent
```

---

## Início rápido

### 1. Configurar

```bash
cp .env.example .env
# Preencha ANTHROPIC_API_KEY, AIRFLOW_BASE_URL, BIGQUERY_PROJECT, DBT_MANIFEST_PATH
```

### 2. Verificar a conectividade

```bash
dara check
```

### 3. Investigar uma falha

```bash
dara investigate dag_motorista_tech_tests_dbt
dara investigate dag_motorista_tech_tests_dbt --task test_company_driver_block
dara investigate dag_xyz --context "números 30% abaixo do esperado"
```

### 4. Disparo automático via webhook

Suba o servidor de webhook:

```bash
dara serve --port 9000
```

Configure o `on_failure_callback` na sua DAG do Airflow:

```python
import requests

def notify_dara(context):
    requests.post("http://your-dara-server:9000/airflow/failure", json={
        "dag_id": context["dag"].dag_id,
        "task_id": context["task_instance"].task_id,
        "run_id": context["run_id"],
    })

default_args = {
    "on_failure_callback": notify_dara,
}
```

---

## Stack

| Camada | Tecnologia |
|---|---|
| Cérebro do agente | Claude Sonnet (Anthropic API) |
| Airflow | REST API v1 (Airflow 2.x / 3.x) |
| dbt | manifest.json + run_results.json |
| BigQuery | INFORMATION_SCHEMA + google-cloud-bigquery |
| CLI | Typer + Rich |
| Webhook | FastAPI + uvicorn |

---

## Roadmap

- [ ] Notificação por Slack/e-mail com o relatório
- [ ] Correlação entre várias DAGs (encontrar falhas relacionadas)
- [ ] Suporte à API do dbt Cloud
- [ ] Coletor de logs de pods do Kubernetes (GKE)
- [ ] Criação automática de issue no GitHub para falhas desconhecidas
- [ ] Dashboard web

---

## Contribuindo

PRs são bem-vindos. Para mudanças grandes, abra uma issue antes.

```bash
git clone https://github.com/joaofiorentin1/dara
cd dara
uv sync --extra dev
```

---

## Licença

MIT
