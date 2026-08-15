# Decision Log — Mini Medallion ELT

> Caderno de trade-offs da entrevista com o gestor (Stefanini). Formato: **Contexto → Decisão → Critério**.
> Complete cada entrada baseado no pipeline deste repo. Depois ensaie em voz alta o critério ("depende de X; quando Y escolho A, quando Z escolho B").

## Regra de ouro

Nunca fechar num lado. **Contexto** = o que a fonte/dado exige. **Decisão** = o que escolhi no pipeline. **Critério** = a régua ("sob condição X, A; sob Z, B").

---

## T2 — ELT vs ETL

- **Contexto:** fontes deste repo: 2 CSVs relacionais + 1 JSONL NoSQL. Volume pequeno, mas cresce.
- **Decisão:** ELT — carrego o bruto na Bronze (bronze.py copia fiel) e transformo na Silver (silver.py impõe schema).
- **Critério:** transformo onde há poder de processamento; ETL só se houvesse restrição de mascarar antes de sair da origem (PII na fonte).
- **Prova no repo:** `scripts/bronze.py` (carrega primeiro) → `scripts/silver.py` (transforma depois).

## T4 — Por que Bronze/Silver/Gold (não é dado duplicado?)

- **Contexto:** 1 fonte corrigiu 1 CPF depois da ingestão; 1 ordem chegou com tipo errado.
- **Decisão:** Bronze imutável + manifest sha256 (fidelidade); Silver é onde a correção materializa; Gold é o que o consumo vê.
- **Critério:** custo de espaço/jobs extras compra reprocessamento seguro e rastreabilidade — Bronze = log de fidelidade, não arquivo editável.
- **Prova no repo:** `bronze/manifest.json` (imutável) — reler bronze.py e silver.py mostram a divisão de responsabilidade.

## T6 — Incremental vs full load

- **Contexto:** orders.csv tem `order_date` confiável (watermark ok), mas sources são estáticas por enquanto.
- **Decisão:** full load neste estágio.
- **Critério:** watermark confiável + volume baixo → full é mais simples e seguro; migro pra incremental quando volume estourar a janela.
- **Prova no repo:** (marcar como pendente — você implementa o watermark em silver.py quando quiser evoluir).

## T10 — Gold wide vs Star Schema

- **Contexto:** consumidor aqui é BI/dashboard; futuramente pode haver ML.
- **Decisão:** Star Schema (dim_customer, dim_product, fact_orders).
- **Critério:** BI recorrente → join otimizado e mudança de dimensão não explode tabela; wide table só seria para snapshot único de ML.
- **Prova no repo:** `scripts/gold.py`.

## T3 — Spark SQL vs PySpark (aqui: DuckDB/pandas SQL vs pandas API)

- **Contexto:** transformação da Silver é declarativa (cast, rename, flatten do JSON).
- **Decisão:** apis de dados (pandas) aqui rodeiam quases todas transformações declarativas; em Spark eu deixaria SQL.
- **Critério:** começar pelo mais simples que resolva; subir de linguagem só quando a lógica pedir loops/integração com bibliotecas.

## T12 — NoSQL (Mongo) vs relacional

- **Contexto:** `mongo_events.jsonl` tem documentos com campos variáveis (uns têm browser, outros geo).
- **Decisão:** schema-on-read — preservar documento na Bronze, impor schema na leitura/Silver.
- **Critério:** fonte variada/evoluindo → NoSQL; domínio estruturado com consistência/transações → relacional.
- **Prova no repo:** `silver.py::load_mongo_flat()` (interpreta estrutura na leitura) vs `customers/orders` com colunas fixas.

## T5 — Lakehouse vs Warehouse clássico

- **Contexto:** este repo usa parquet em disco + manifest.
- **Decisão:** parquet (formato open) como "lake" leve.
- **Critério:** melhor dos dois sem duplicar; warehouse clássico só se consumo for 100% BI e volume não justificar complexidade.

---

## A preencher com reflexão própria (escreva 2-3 linhas cada)

### T1 — Batch vs streaming
Contexto: ...
Decisão: ...
Critério: "depende da latência que o negócio tolera: KPI D+1 é batch; fraude precisa near-real-time."

### T7 — Retreino agendado vs por drift (MLOps)
Contexto: ...
Decisão: ...
Critério: agenda é baseline; drift é gatilho; e `--min-f1` antes de promover é o portão.

### T8 — Serving online vs batch
Contexto: ...
Decisão: ...
Critério: o que o negócio aguenta esperar.

### T9 — Cluster fixo vs autoscaling
Contexto: ...
Decisão: ...
Critério: carga estável vs picos; cuidado com cold start e custo fugir.

### T11 — Quando vale reprocessar
Contexto: ...
Decisão: ...
Critério: impacto do erro x custo do reprocessamento.

---

## Extras que o roteiro puxa como follow-up

- **P2 — salting em detalhe:** adicionar sufixo à chave dominante espalha linhas; depois removo o sal e re-agrego. Provei com `scripts/skew_salting.py` (observe o % em um worker antes/depois).
- **P4 — ACID (via time travel no Delta):** aqui o manifest sha256 é o análogo de reprocessar sem quebrar leitura.
- **P6 — exactly-once:** tripé checkpoint + offset + sink atômico (conceitual; não demonstrado no repo).