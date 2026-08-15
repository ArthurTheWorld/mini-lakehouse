# Mini Medallion ELT

Pipeline local (Python + pandas) que pratica os conceitos e trade-offs do roteiro da entrevista com gestor (Stefanini Eng. de Dados). Sem Docker, sem Spark — roda em qualquer lugar.

## Resultados reais (run verificado)

- **Camadas:** silver e gold bate sem perda — **1200 customers / 300 products / 50000 orders**, contagem idêntica em ambas.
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

## Mapa conceito -> arquivo (entrevista)

| Conceito | Onde praticar |
|----------|---------------|
| Medallion / ELT (T2, T4) | bronze.py -> silver.py -> gold.py |
| schema-on-read (C, T12) | silver.py::load_mongo_flat() |
| LGPD na prática (D) | silver.py (cpf -> cpf_hash) |
| Star Schema (T10) | gold.py |
| data skew + salting (E, P2) | gen_skew.py + skew_salting.py |
| trade-offs T1-T12 | decisions/DECISIONS.md |

## Decisões (resumo)

- **ELT, não ETL**: bruto fica fiel na Bronze; transformo na Silver.
- **Imutabilidade**: Bronze é log de fidelidade (sha256); correção materializa na Silver.
- **Banco relacional + NoSQL**: schema imposto na gravação vs interpretado na leitura.
- **LGPD**: minimização (drop PII da Gold) + mascaramento por hash na Silver.
- **Star Schema**: BI gastando joins otimizados; wide table só para ML.

Detalhes e os 12 trade-offs no formato contexto/decisão/critério: `decisions/DECISIONS.md`.