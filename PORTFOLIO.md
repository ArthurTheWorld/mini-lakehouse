# Pipeline Medallion ELT (Bronze → Silver → Gold) — Portfólio

Pipeline Medallion ELT em Python + pandas, construído como treino para entrevista técnica de Engenharia de Dados (Stefanini — estabilidade, manutenção e evolução de soluções que suportam projetos de IA).

O objetivo não é a ferramenta (pandas aqui, Spark no trabalho) — é fixar o **raciocínio por trás de cada decisão de arquitetura**, porque é isso que um gestor técnico testa numa conversa aprofundada.

---

## 1. O pipeline

```
seed_sources → bronze (fiel + manifest sha256) → silver (schema imposto + CPF→hash) → gold (Star Schema)
```

| Camada | O que faz | Garantia |
|---|---|---|
| **sources/** | dados brutos: 2 fontes relacionais (CSV) + 1 NoSQL (JSONL) | simula sistemas de origem reais |
| **bronze/** | cópia fiel, sem nenhuma transformação, + `manifest.json` (sha256 por arquivo) | imutabilidade e auditabilidade |
| **silver/** | schema imposto, tipos corretos, PII tratada, JSON "achatado" | dado confiável para qualquer consumidor |
| **gold/** | Star Schema (dimensões + fato) | modelo pronto para BI/negócio |

### Como rodar

```bash
pip install pandas pyarrow numpy
python3 scripts/seed_sources.py
python3 scripts/bronze.py
python3 scripts/silver.py
python3 scripts/gold.py
python3 scripts/gen_skew.py
python3 scripts/skew_salting.py
```

Os dados gerados (`sources/`, `bronze/`, `silver/`, `gold/`) são de um run real — os números abaixo são desse run, não estimativas.

---

## 2. Destaques com números reais

- **50000 orders, 1200 customers, 300 products, 20000 eventos NoSQL.**
  Camadas batem sem perda: 1200/1200, 300/300, 50000/50000 do silver ao gold.
- **NoSQL com schema variável** → prova de schema-on-read: na Silver,
  `device` 0% nulo · `browser` 40% nulo · `geo_country` 70% nulo, porque
  cada documento no JSONL tem sua própria forma (uns têm `browser`, outros
  `geo`, outros `dimensions`, outros só o mínimo).
- **LGPD na prática:** `cpf` é removido na Silver; vira `cpf_hash`
  (sha256 com **salt**, truncado). O CPF cru só existe na Bronze — nenhuma
  camada além dela carrega o dado original.
- **Bronze imutável e auditável:** rodar `bronze.py` duas vezes sobre a
  mesma fonte gera `manifest.json` **byte-a-byte idêntico**.
- **Data skew resolvido de verdade:** 400k linhas, 90.5%… **91%** das linhas
  concentradas em 1 worker sem salting → **13%** no worker mais carregado
  com salting de 100 buckets, 8 workers. Esse é o número para o P2 da
  entrevista.

---

## 3. Estrutura

```
mini-lakehouse/
├── sources/                    # dados brutos gerados
│   ├── relational/customers.csv, orders.csv, skew_events.csv
│   └── nosql/mongo_events.jsonl
├── bronze/                     # cópia fiel + manifest.json
├── silver/                     # parquet com schema imposto e PII tratada
├── gold/                       # dim_customer, dim_product, fact_orders
├── scripts/
│   ├── seed_sources.py
│   ├── bronze.py
│   ├── silver.py
│   ├── gold.py
│   ├── gen_skew.py
│   └── skew_salting.py
└── decisions/
    └── DECISIONS.md            # T1-T12, mesmo conteúdo explicado abaixo
```

---

## 4. Os 12 trade-offs (contexto → decisão → critério)

Formato usado em toda entrada: o **critério** é a régua de decisão — não a
resposta memorizada, mas o "depende de X; quando Y escolho A, quando Z
escolho B". É isso que sustenta uma conversa técnica de verdade.

### T1 — Batch × Streaming
- **Contexto:** o pipeline roda em batch; os eventos NoSQL têm `ts` e poderiam virar streaming.
- **Decisão:** batch — consumo é analítico (BI/relatório), sem exigência de latência sub-minuto.
- **Critério:** depende do SLA da decisão de negócio. Ação em segundos/minutos (fraude, IoT, alerta operacional) → streaming. Decisão diária/horária (relatório, BI, treino) → batch, mais barato e simples. Meio-termo: micro-batch.

### T2 — ELT × ETL
- **Contexto:** a Bronze carrega o bruto sem transformar; a transformação só acontece depois, dentro do lake.
- **Decisão:** ELT — carrego primeiro, transformo depois, o bruto sempre disponível.
- **Critério:** depende de onde é mais barato processar e se preciso do bruto para reprocessar. Storage barato + motor forte no destino → ELT (flexível, muda regra sem tocar a fonte). Fonte com restrição de banda/custo, destino fraco → ETL antes de mover.

### T3 — SparkSQL × PySpark (declarativo × imperativo)
- **Contexto:** as transformações (cast, flatten JSON, star schema) poderiam ser SQL declarativo ou API de DataFrame.
- **Decisão:** API de DataFrame (pandas aqui, PySpark no trabalho) porque o schema-on-read com `.get()` variável é mais legível em código imperativo.
- **Critério:** depende de quem mantém e da complexidade. Transformação simples, mantida por analista/BI → SQL e otimizador Catalyst. Lógica com ramificação, testes, CI → API de DataFrame (mais controle e testabilidade).

### T4 — Por que 3 camadas
- **Contexto:** pipeline separa cópia fiel, schema imposto e modelo de negócio.
- **Decisão:** manter 3 camadas explícitas, cada uma com contrato de qualidade diferente.
- **Critério:** isolar responsabilidade e permitir reprocessamento parcial. Bronze = auditoria/fidelidade (reconstruo tudo dela). Silver desacopla "dado limpo" de "modelo de negócio". Gold porque BI não deveria fazer join/cast toda hora. Sem separar, um erro de transformação contamina a única cópia e não dá para saber onde falhou.

### T5 — Lakehouse × Warehouse
- **Contexto:** projeto usa parquet + camadas medallion, sem SGBD relacional por trás.
- **Decisão:** modelo lakehouse, simulando Databricks + Delta + Unity Catalog do trabalho real.
- **Critério:** depende do tipo de dado e do consumidor. Só estruturado + alta concorrência SQL + governança pronta → warehouse. Estruturado + semi-estruturado (JSON) + ML/Spark → lakehouse. Aqui há CSV + JSONL variável, então lakehouse é o ajuste natural.

### T6 — Full Load × Incremental
- **Contexto:** bronze/silver/gold processam tudo a cada execução; `order_date`/`ts` são candidatos a watermark.
- **Decisão:** full load agora — volume (50k/20k) processa em segundos, sem otimizar custo ainda.
- **Critério:** volume × custo × confiabilidade do watermark. Volume pequeno/médio, reprocesso barato → full load (simples, sem risco de updates fora de ordem). Volume grande → incremental por watermark, lidando com late-arriving data e updates/deletes na fonte.

### T7 — Retreino agendado × Drift-triggered
- **Contexto:** modelo de fraude versionado no MLflow, com gate `--min-f1` antes de promover.
- **Decisão:** drift (Evidently) como gatilho principal; agendado como rede de segurança.
- **Critério:** volatilidade da distribuição × custo de modelo defasado. Domínio estável (crédito) → agendado. Volátil (fraude) → drift-triggered com threshold. Nunca promovo sem o gate — retreino ≠ deploy automático.

### T8 — Serving online × batch
- **Contexto:** score de fraude decide aprovar/bloquear no momento; outros scores alimentam relatório.
- **Decisão:** fraude → online (API, latência baixa). Scoring de relatório → batch.
- **Critério:** quando a predição é consumida. No instante da interação → online (infra 24/7, custo fixo). Depois, em lote → batch scoring, mais barato.

### T9 — Cluster fixo × autoscale
- **Contexto:** jobs Spark com carga variável — o cenário de skew simula pico concentrado.
- **Decisão:** autoscale para picos previsíveis/sazonais; fixo para carga estável.
- **Critério:** previsibilidade × volatilidade do volume. Carga constante → fixo (custo previsível). Picos (fim de mês) → autoscale, paga o que usa, em troca de warm-up e tuning de min/max.

### T10 — Gold Wide × Star Schema
- **Contexto:** gold monta `dim_customer` (1200), `dim_product` (300), `fact_orders` (50000).
- **Decisão:** Star Schema — dimensões separadas da fato.
- **Critério:** quem consome. BI/dashboard → Star Schema (join otimizado, dimensão muda sem explodir a fato). Cientista treinando modelo → wide table (snapshot único). Este pipeline serve BI/negócio, então Star Schema; para ML eu derivaria uma wide table da Gold.

### T11 — Quando reprocessar
- **Contexto:** Bronze é log fiel e imutável; correção na fonte só se materializa reprocessando Silver/Gold.
- **Decisão:** reprocesso quando (1) fonte corrige dado histórico, (2) muda regra de negócio/schema na Silver/Gold, (3) acho bug em transformação publicada.
- **Critério:** custo do reprocesso vs. impacto do erro propagado. Erro localizado → reprocesso incremental (só partições afetadas, time travel). Erro estrutural → full, porque a alternativa é erro acumulado. Registro sempre no decision log — linhagem sustenta a auditoria de LGPD.

### T12 — NoSQL × Relacional
- **Contexto:** orders/customers relacionais (schema fixo, chaves bem definidas); mongo_events.jsonl com estrutura variável.
- **Decisão:** relacional para transacional estável; NoSQL (documento) para eventos de forma variável e alto volume de escrita.
- **Critério:** estabilidade do schema × padrão de acesso. Relacionamento forte, integridade referencial, ACID → relacional (schema na gravação). Forma que muda por evento, alto throughput de escrita → NoSQL, schema-on-read (comprovado: `device` 0%/`browser` 40%/`geo` 70% nulos).

---

## 5. Frases-âncora para a entrevista

> "Na Bronze preservo o documento sem perder fidelidade; na Silver imponho schema, cast e validação para o consumo analítico."

> "BI recorrente prefere Star Schema; cientista de dados prefere wide table. É decisão por perfil de consumo, não por gosto."

> "Adiciono sufixo aleatório à chave dominante para espalhar as linhas por partições; agrego com a chave salgada, removo o sal e faço a agregação final. O custo é uma passada extra; troco isso por paralelismo real."

**P1 (imutabilidade):** "e se a fonte corrigir um dado?" → Bronze é log de fidelidade; a correção materializa no reprocessamento Silver/Gold (Delta permite time travel). O sha256 do manifest é o análogo de auditabilidade.

**P2 (skew):** "explica o salting de verdade" → resposta na frase-âncora acima, com o número real: 91% → 13%.

## 6. Números para ter na ponta da língua

- Skew: **91% → 13%** no worker mais carregado, salting com 100 buckets, 8 workers, 400k linhas.
- Camadas: **1200 customers / 300 products / 50000 orders**, contagem idêntica em silver e gold — sem perda entre camadas.
- LGPD: `cpf` removido na Silver, `cpf_hash` (com salt) criado no lugar — 0 linhas com CPF cru fora da Bronze.
- Schema-on-read: `device` 0% · `browser` 40% · `geo_country` 70% nulos na Silver.
- Bronze: manifest.json idêntico em 2 execuções consecutivas sobre a mesma fonte.