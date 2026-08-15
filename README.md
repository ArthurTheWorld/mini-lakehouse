# Mini Medallion ELT

Pipeline local (Python + pandas) que pratica os conceitos e trade-offs para entrevista de Engenharia de Dados. Sem Docker, sem Spark — roda em qualquer lugar.

Foco não é a ferramenta (pandas aqui, Spark no trabalho) — é o **raciocínio por trás de cada decisão de arquitetura**, que é o que um gestor técnico testa numa conversa aprofundada.

## Resultados reais (run verificado)

- **Camadas:** silver e gold batem sem perda — **1200 customers / 300 products / 50000 orders**, contagem idêntica em ambas.
- **LGPD:** `cpf` removido na Silver e vira `cpf_hash` (sha256 **com salt**); 0 linhas com CPF cru fora da Bronze.
- **Schema-on-read:** eventos NoSQL com estrutura variável → na Silver `device` 0% nulo · `browser` 40% nulo · `geo_country` 70% nulo (cada documento JSONL tem uma forma diferente).
- **Bronze imutável:** `manifest.json` sha256 idêntico em 2 execuções sobre a mesma fonte.
- **Data skew (salting):** 400k linhas, 8 workers → **91%** das linhas em 1 worker sem salting → **13%** no worker mais carregado com salting (100 buckets).

## Rodar

```bash
cd mini-lakehouse
.venv/bin/python scripts/seed_sources.py   # gera fontes: 2 CSV + 1 JSONL
.venv/bin/python scripts/bronze.py          # Bronze: cópia fiel + manifest sha256
.venv/bin/python scripts/silver.py          # Silver: schema imposto + PII mascarada (LGPD)
.venv/bin/python scripts/gold.py            # Gold: Star Schema (dim_customer, dim_product, fact_orders)
.venv/bin/python scripts/gen_skew.py        # gera skew_events.csv (90% das linhas em 1 loja)
.venv/bin/python scripts/skew_salting.py    # demonstra skew vs salting
```

## Estrutura

```
sources/            # fontes brutas (relacional CSV + NoSQL JSONL)
bronze/             # dado cru fiel + manifest.json (imutabilidade)
silver/             # schema imposto, cast, minimização/máscara de PII
gold/               # Star Schema pronto para consumo
scripts/
decisions/DECISIONS.md   # o decision log (contexto -> decisao -> criterio)
```

---

# Os 12 trade-offs (contexto → decisão → critério)

Formato usado em toda entrada: o **critério** é a régua de decisão — não a resposta memorizada, mas o *"depende de X; quando Y escolho A, quando Z escolho B"*. É isso que sustenta uma conversa técnica de verdade.

## T1 — Batch × Streaming

- **Contexto:** o pipeline roda em batch; os eventos NoSQL têm `ts` e poderiam virar streaming.
- **Decisão:** batch — consumo é analítico (BI/relatório), sem exigência de latência sub-minuto.
- **Critério:** depende do SLA da decisão de negócio. Ação precisa ocorrer em segundos/minutos (fraude, IoT, alerta operacional) → streaming. Decisão é diária/horária (relatório, BI, treino de modelo) → batch, mais barato e mais simples de operar e debugar. Meio-termo: micro-batch, quando quero a simplicidade do batch com latência menor.

## T2 — ELT × ETL

- **Contexto:** a Bronze carrega o dado bruto sem transformar; a transformação só acontece depois, dentro do próprio lake.
- **Decisão:** ELT — carrego primeiro, transformo depois, com o dado bruto sempre disponível.
- **Critério:** depende de onde é mais barato processar e se preciso do dado bruto disponível para reprocessar. Storage barato + motor forte no destino (Spark/warehouse moderno) → ELT, flexibilidade para mudar regra de negócio e reprocessar sem tocar a fonte. Fonte com restrição de banda/custo de transferência, ou destino sem poder computacional → ETL, transformando antes de mover.

## T3 — SparkSQL × PySpark (declarativo × imperativo)

- **Contexto:** as transformações (cast, flatten do JSON, star schema) poderiam ser SQL declarativo ou API de DataFrame.
- **Decisão:** API de DataFrame (pandas aqui, PySpark no trabalho) porque a lógica tem ramificação condicional (schema-on-read com `.get()` variável) mais legível em código imperativo.
- **Critério:** depende de quem mantém e da complexidade da lógica. Transformação simples, mantida por analista/BI, reaproveitando o otimizador Catalyst → SparkSQL, mais declarativo e portável. Lógica com ramificação, testes unitários, funções reutilizáveis, integração com CI → PySpark/API de DataFrame, mais controle e testabilidade.

## T4 — Por que 3 camadas (Bronze/Silver/Gold)

- **Contexto:** o pipeline separa cópia fiel, schema imposto e modelo de negócio em camadas distintas.
- **Decisão:** manter as 3 camadas explícitas, cada uma com contrato de qualidade diferente.
- **Critério:** depende de isolar responsabilidade e permitir reprocessamento parcial. Bronze existe para auditoria/fidelidade (sempre reconstruo tudo a partir dela). Silver desacopla "dado limpo" de "modelo de negócio" — times diferentes consomem silver para propósitos diferentes. Gold existe porque BI não deveria fazer join/cast toda hora. Sem separar, um erro de transformação contamina a única cópia do dado e não dá para saber onde falhou.

## T5 — Lakehouse × Data Warehouse

- **Contexto:** o projeto usa parquet + camadas medallion, sem SGBD relacional por trás.
- **Decisão:** modelo lakehouse, simulando Databricks + Delta Lake + Unity Catalog do trabalho real.
- **Critério:** depende do tipo de dado e do consumidor. Só dado estruturado, alta concorrência de queries SQL, governança relacional pronta → warehouse (Snowflake, Redshift). Mistura de estruturado + semi-estruturado (JSON) + ML/Spark no meio, formato aberto sem lock-in → lakehouse. Aqui há CSV + JSONL variável, então lakehouse é o ajuste natural.

## T6 — Full Load × Incremental

- **Contexto:** bronze/silver/gold processam o dataset inteiro a cada execução; `order_date`/`ts` são candidatos a watermark.
- **Decisão:** full load agora — volume (50k/20k linhas) processa em segundos, sem necessidade de otimizar custo ainda.
- **Critério:** depende do volume, do custo de reprocessar tudo, e se a fonte permite identificar "o que mudou". Volume pequeno/médio e reprocessamento barato → full load, mais simples, sem risco de perder updates fora de ordem. Volume grande ou custo proibitivo → incremental por watermark, processando só o delta — mas exige lidar com late-arriving data e updates/deletes na fonte.

## T7 — Retreino agendado × Drift-triggered (MLOps)

- **Contexto:** modelo de fraude versionado no MLflow, com gate de CI/CD `--min-f1` antes de promover.
- **Decisão:** retreino disparado por drift (Evidently) como gatilho principal, com retreino agendado como rede de segurança.
- **Critério:** depende de quão volátil é a distribuição dos dados e do custo de operar com modelo defasado. Domínio estável (crédito) → agendado (semanal/mensal) resolve. Domínio volátil (fraude, comportamento de usuário) → monitorar drift (PSI/KS-test) e retreinar sob threshold. Em qualquer caso, nunca promovo sem o gate de qualidade — retreino não é sinônimo de deploy automático.

## T8 — Serving online × batch

- **Contexto:** score de fraude decide aprovar/bloquear no momento da transação; outros scores só alimentam relatório.
- **Decisão:** fraude → online (API, latência baixa). Scoring para relatório mensal → batch.
- **Critério:** depende de quando a predição é consumida. Decisão no instante da interação → serving online (API sempre no ar, latência em ms, custo de infra 24/7). Predição consumida depois, em lote → batch scoring, mais barato, sem infra de baixa latência ligada o tempo todo.

## T9 — Cluster fixo × autoscale

- **Contexto:** jobs Spark com carga variável — o cenário de skew simula pico concentrado numa chave/período.
- **Decisão:** autoscale para jobs com pico previsível/sazonal (batch noturno, fim de mês); fixo para carga estável e constante.
- **Critério:** depende da previsibilidade e volatilidade do volume. Carga constante → cluster fixo, custo previsível, sem overhead de scale-up/down. Carga com picos (campanha, fechamento de mês) → autoscale, paga só o que usa, em troca de warm-up e tuning de min/max workers.

## T10 — Gold Wide × Star Schema

- **Contexto:** gold monta `dim_customer` (1200), `dim_product` (300), `fact_orders` (50000).
- **Decisão:** Star Schema — dimensões separadas da fato.
- **Critério:** depende de quem consome. BI/dashboard recorrente → Star Schema (join otimizado, dimensão muda sem explodir a fato). Cientista de dados treinando modelo → wide table (snapshot único, sem join, mais fácil de vetorizar). Este pipeline serve BI/negócio, então Star Schema é a escolha certa — para alimentar ML eu geraria uma wide table derivada da Gold, não recriaria a modelagem.

## T11 — Quando reprocessar

- **Contexto:** Bronze é log fiel e imutável (verificado: dois runs geram manifest.json idêntico); correção na fonte só se materializa reprocessando Silver/Gold.
- **Decisão:** reprocesso quando (1) a fonte corrige um dado histórico, (2) muda regra de negócio ou schema na Silver/Gold, ou (3) acho bug numa transformação já publicada.
- **Critério:** depende do custo do reprocessamento vs. o impacto do dado errado propagado. Erro localizado (poucas partições/período recente) → reprocessamento incremental, só as partições afetadas (time travel no Delta). Erro estrutural (schema mudou, regra errada atingindo todo o histórico) → reprocessamento full, mesmo custando mais, porque a alternativa é erro acumulado. Registro sempre no decision log — é a linhagem que sustenta a auditoria de LGPD.

## T12 — NoSQL × Relacional

- **Contexto:** customers/orders são relacionais (schema fixo, chaves bem definidas); mongo_events.jsonl tem estrutura variável.
- **Decisão:** relacional para dado transacional com schema estável (orders/customers); NoSQL (documento) para eventos com forma variável e alto volume de escrita.
- **Critério:** depende da estabilidade do schema e do padrão de acesso. Dado com relacionamento forte, integridade referencial, transações ACID → relacional, schema imposto na gravação. Dado com forma que muda por evento, alto throughput de escrita, schema que só importa na hora de ler → NoSQL, schema-on-read (comprovado aqui: `device` 0% / `browser` 40% / `geo_country` 70% nulos porque cada doc tem sua própria forma).

---

# Frases-âncora para a entrevista

> "Na Bronze preservo o documento sem perder fidelidade; na Silver imponho schema, cast e validação para o consumo analítico."

> "BI recorrente prefere Star Schema; cientista de dados prefere wide table. É decisão por perfil de consumo, não por gosto."

> "Adiciono sufixo aleatório à chave dominante para espalhar as linhas por partições; agrego com a chave salgada, removo o sal e faço a agregação final. O custo é uma passada extra; troco isso por paralelismo real."

**Pergunta P1 (imutabilidade):** "e se a fonte corrigir um dado?" → Bronze é log de fidelidade; a correção materializa no reprocessamento Silver/Gold (Delta permite time travel). O sha256 do manifest é o análogo de auditabilidade.

**Pergunta P2 (skew):** "explica o salting de verdade" → resposta na frase-âncora acima, com o número real: **91% → 13%**.

# Números para ter na ponta da língua

- Skew: **91% → 13%** no worker mais carregado, salting com 100 buckets, 8 workers, 400k linhas.
- Camadas: **1200 customers / 300 products / 50000 orders**, contagem idêntica em silver e gold — sem perda entre camadas.
- LGPD: `cpf` removido na Silver, `cpf_hash` (com salt) criado no lugar — 0 linhas com CPF cru fora da Bronze.
- Schema-on-read: `device` 0% · `browser` 40% · `geo_country` 70% nulos na Silver.
- Bronze: manifest.json idêntico em 2 execuções consecutivas sobre a mesma fonte.