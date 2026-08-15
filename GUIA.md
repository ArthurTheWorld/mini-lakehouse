# Guia Autônomo — Mini Medallion ELT (faça você mesmo)

> Projeto construído **por você** para fixar os conceitos e trade-offs do roteiro da entrevista com o gestor. Não leia as soluções antes de tentar — o valor está em **decidir**, não em copiar.
>
> Tempo: ~2 noites (3–4h). Stack: Python + pandas (você já pratica Spark no dia a dia; aqui o foco é o racional, não a ferramenta).
>
> **Regra de ouro da entrevista:** em todo trade-off, mostre o **critério** ("depende de X; quando Y, escolho A; quando Z, escolho B"). Ninguém decora 12 respostas — todo mundo que domina sabe a régua de decisão.

---

## PARTE 0 — Contexto da entrevista (o farol)

Você vai conversar com um gestor técnico da Stefanini (Brasil), vaga de **Engenheiro de Dados — estabilidade, manutenção e evolução de soluções de dados que suportam projetos de IA**. Não tem live coding confirmado, mas ~19% dos processos Stefanini têm teste prático leve (SQL/pseudo-código). Formato: "bate papo" técnico em profundidade.

O gestor testa **profundidade** em 6 blocos + 12 trade-offs. Este projeto treina exatamente isso:

| Bloco do roteiro | O que você precisa conseguir explicar |
|---|---|
| A. Medallion + ELT | Bronze (fiel/imutável) → Silver (limpo/esquema) → Gold (negócio/star schema) |
| B. Airflow vs Databricks Workflows | "cada um no seu papel" — onde mora o controle central |
| C. MongoDB / schema-on-read | relacional impõe schema na gravação; NoSQL interpreta na leitura |
| D. LGPD prática | minimização, finalidade, acesso → linhagem = auditabilidade |
| E. Tuning de Spark | data skew: 45→8 min via salting + reparticionar |
| F. MLOps | MLflow, FastAPI, Evidently, CI/CD com gate `--min-f1` |

Trade-offs que o gestor adora puxar: T1 batch×streaming · T2 ELT×ETL · T3 SparkSQL×PySpark · T4 por que 3 camadas · T5 lakehouse×warehouse · T6 full×incremental · T7 retreino agendado×drift · T8 serving online×batch · T9 cluster fixo×autoscale · T10 gold wide×star · T11 quando reprocessar · T12 NoSQL×relacional.

---

## PARTE 1 — Setup (10 min)

```bash
mkdir mini-lakehouse && cd mini-lakehouse
python3 -m venv .venv
.venv/bin/pip install pandas pyarrow numpy
```

Crie a árvore de pastas:

```
mini-lakehouse/
├── sources/          # dados brutos originais (relacional + noSQL)
├── bronze/           # cópia fiel + manifest (imutável)
├── silver/           # limpo, com schema imposto e PII tratada
├── gold/             # Star Schema
├── scripts/
└── decisions/
```

---

## PARTE 2 — As fontes (seed) — 30 min

Crie `scripts/seed_sources.py` que gera **3 fontes**:

1. **`sources/relational/customers.csv`** (~1200 linhas): `customer_id, name, cpf, email, city, created_at`. O `cpf` é o campo PII para você tratar depois na LGPD.
2. **`sources/relational/orders.csv`** (~50k linhas): `order_id, customer_id, product_id, product_category, qty, unit_price_brl, order_date, status`. Inclua `order_date` — ele será seu candidato a watermark (trade-off T6).
3. **`sources/nosql/mongo_events.jsonl`** (~20k docs): documentos com **estrutura variável** — uns têm `browser`, outros `geo`/`country`, outros `dimensions`. Isso simula MongoDB (schema-on-read). Use `json.dumps` linha a linha.

**Antes de codar, responda em voz alta (é a ideia):** *"por que 3 fontes diferentes?"* → porque você precisa do par relacional×NoSQL para o trade-off T12/C, e de dados com timestamp para o T6.

**Verificação:** rode e confira os 3 arquivos existirem.

---

## PARTE 3 — Bronze: fidelidade e imutabilidade — 30 min

Crie `scripts/bronze.py` que copia **tudo** de `sources/` para `bronze/` **sem nenhuma transformação**, preservando a estrutura. Adicione um `bronze/manifest.json` com o sha256 de cada arquivo.

**Pergunta do gestor (P1):** *"você disse que Bronze é imutável. E se a fonte corrigir um dado?"* → Sua resposta: Bronze é **log de fidelidade**; a correção materializa no reprocessamento Silver/Gold (Delta permite time travel). Aqui o sha256 é o análogo de auditabilidade.

**Verificação:** rode 2× e compare — o manifest deve ser idêntico (ou reproduzível).

---

## PARTE 4 — Silver: schema imposto + LGPD — 45 min

Crie `scripts/silver.py` que lê da Bronze e escreve parquet na Silver:

- **customers.parquet**: converta `created_at` para `datetime`, **remova a coluna `cpf`** e crie `cpf_hash` (hash sha256 truncado). → Isso é LGPD na prática: **minimização** (não leva quem não precisa) + pseudonimização.
- **orders.parquet**: cast de `order_date` para `datetime`, `qty` para `int`.
- **events.parquet** (o NoSQL): **flatten/dedup dos campos variáveis** com `.get()` para campos ausentes (uns têm browser, outros não) → você está **impondo o schema na leitura** (schema-on-read). Campos: `event_id, event_type, product_id, ts, device, browser, geo_country`.
- **Defina o schema** dos 3 parquet (dtypes) explicitamente — é a prova do "Silver impõe schema".

**Frase para decorar:** *"Na Bronze preservo o documento sem perder fidelidade; na Silver imponho schema, cast e validação para o consumo analítico."*

**Verificação:** leia os 3 parquet de volta e imprima `dtypes`.

---

## PARTE 5 — Gold: Star Schema (trade-off T10) — 30 min

Crie `scripts/gold.py` que lê da Silver e monta Star Schema:

- **`dim_customer.parquet`**: `customer_id, name, email, city, created_at`
- **`dim_product.parquet`**: `product_id, product_category` (dedupe)
- **`fact_orders.parquet`**: `order_id, customer_id, product_id, qty, unit_price_brl, order_date, status` + coluna calculada `net_value_brl`.

**Pergunta do gestor (T10):** *"Gold wide ou Star Schema?"* → **Critério:** depende de quem consome. BI/dashboards → Star (join otimizado, dimensão muda sem explodir tabela). Dado para ML → wide table (snapshot único sem join). Seu pipeline escolheu Star — diga *por quê*.

**Frase para decorar:** *"BI recorrente prefere Star Schema; cientista de dados prefere wide table. É decisão por perfil de consumo, não por gosto."*

**Verificação:** imprima `len()` de cada camada (deve bater: 1200 / ~1500 / 50000).

---

## PARTE 6 — Data skew + salting (bloco E / follow-up P2) — 45 min

Esse é o número da sua entrevista (45→8 min). Crie 2 scripts:

1. **`scripts/gen_skew.py`**: gere `sources/relational/skew_events.csv` (~400k linhas) onde **~90% das linhas pertencem a UMA loja** (`LOJA_A`), o resto distribuído em 19 lojas. Isso replica o skew real: *uma chave dominante colapsa tudo numa partição.*

2. **`scripts/skew_salting.py`**: distribua as linhas em **8 workers** por hash da chave e meça:
   - **SEM salting:** quantas linhas caem em cada worker → espere ~1 worker com ~90%.
   - **COM salting:** adicione sufixo à chave (`store + "_" + event_id % 100`), redistribua → espere linhas ~equilibradas.

**Pergunta do gestor (P2):** *"explica o salting de verdade"* → "Adiciono sufixo aleatório à chave dominante para espalhar as linhas por partições; agrego com a chave salgada, removo o sal e faço a agregação final. O custo é uma passada extra; troco isso por paralelismo real."

**Verificação:** a saída deve mostrar o desbalanceamento antes e o equilíbrio depois (ex.: 91% → 13% por worker).

---

## PARTE 7 — O decision log: o coração do projeto — 45 min

Crie `decisions/DECISIONS.md`. **Este arquivo é o que fixa os trade-offs.** Para cada T (T1–T12), escreva no formato fixo:

```
## T{n} — Nome

- **Contexto:** <o que o pipeline/fonte deste projeto exige>
- **Decisão:** <o que você escolheu AQUI>
- **Critério:** <a régua: "depende de X; quando Y escolho A, quando Z escolho B">
```

Há 2 tipos de entradas:

- **Vividas no pipeline** (você sabe por que): T2 (ELT), T4 (3 camadas), T6 (full load agora), T10 (Star), T3 (SQL declarativo vs API), T12 (NoSQL vs relacional), T5 (parquet = lakehouse leve). Escreva do seu jeito.
- **Conceituais** (precisa pesquisar/lembrar e escrever o critério): T1 (batch×streaming), T7 (retreino×drift + gate `--min-f1`), T8 (serving online×batch), T9 (fixo×autoscale), T11 (quando reprocessar).

Depois de escrever: **ensaiar em voz alta, 1 entrada por dia**, falando só o **Critério**. Se não conseguir fechar numa frase sem papel, volta e reescreve.

---

## PARTE 8 — Treino oral (30 min, Dia da entrevista −1)

1. **Frase-âncora (decorar):** *"Meu trabalho é garantir que dados confiáveis cheguem onde precisam — com estabilidade, qualidade e performance — e eu sustento e evoluo pipelines que alimentam IA."*
2. **Caso recomendado (2 min):** conte o pipeline deste repo como seu "Data Warehouse + Medallion" (Bronze→Silver→Gold, NoSQL, LGPD em cpf_hash, skew resolvido com salting) — cobre 5 blocos do roteiro de uma vez.
3. **SQL oral (sem escrever):** schema → JOIN → GROUP BY → window function → caso de skew (use os nomes das suas próprias colunas deste repo).
4. **2 números para ter na ponta da língua:** skew `91% → 13%` por worker · 3 camadas com 1200/1500/50000 registros.

---

## Checklist final

- [ ] seed de 3 fontes (2 relacional + 1 NoSQL com estrutura variável)
- [ ] bronze: cópia fiel + manifest sha256 (rode 2×, compare)
- [ ] silver: schema imposto + `cpf → cpf_hash` (LGPD) + flatten do JSON
- [ ] gold: Star Schema com dim_customer, dim_product, fact_orders
- [ ] skew demonstrado: desbalanceado antes, equilibrado depois
- [ ] DECISIONS.md com 12 entradas no formato Contexto→Decisão→Critério
- [ ] 2 frases decoradas (âncora + T10 star/wide) e caso de 2 min ensaiado em voz alta
- [ ] (opcional) `git init && commit` — vira portfólio pro GitHub

Boa entrevista. O gabarito é decisão + critério, nunca decoreba.