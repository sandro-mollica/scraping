# Scraper de catálogo Gap.com — visão geral do pipeline

Extrai o catálogo de produtos do Gap.com (nome + preço) pro
`gap_catalog.csv`. O Gap não tem API pública de produtos e suas páginas de
listagem são uma SPA renderizada em JS com scroll virtualizado, então isso
usa o `StealthyFetcher` do Scrapling (um navegador Chromium headless de
verdade) em vez de requisições HTTP simples.

Todo script abaixo tem um docstring/comentário de cabeçalho detalhado
explicando sua própria mecânica em profundidade — este arquivo é o mapa de
como eles se encaixam e a ordem de rodar. Ele não repete o que já está
documentado em cada script; leia o script em si pro "porquê" por trás de
qualquer passo.

## Ordem de execução

```
01_gap_build_category_list.py  ─┐
                                 ├─▶  gap_category_urls.txt
                                 │
02_gap_scrape_worker.py  ◀──────┘        (invocado N vezes em paralelo, nunca rodado direto)
        ▲
        │ lançado por
        │
03_gap_run_scrape.sh  ───────────────▶  gap_catalog_raw_<shard>.csv  (por worker)
        │                                gap_scrape_progress_<shard>.log (por worker)
        │
        └─▶ chama 04_gap_merge_catalog.py automaticamente quando todos os workers terminam
                    │
                    ▼
             gap_catalog.csv   ◀── o entregável
                    │
        (o 03 então apaga todo gap_catalog_raw_*.csv /
         gap_scrape_progress_*.log / gap_worker_*.stdout.log,
         mas SÓ SE o gap_catalog.csv saiu não-vazio)
```

| # | Script | O que faz | Rode quando... |
|---|--------|-----------|-----------------|
| 1 | `01_gap_build_category_list.py` | Busca o sitemap do Gap, deduplica por id de categoria, escreve `gap_category_urls.txt` | Uma vez, ou sempre que quiser uma lista de categorias atualizada |
| 2 | `02_gap_scrape_worker.py` | Raspa um shard (fatia) de categorias: carrega a página, rola pra hidratar o grid virtualizado, extrai nome+preço | Nunca direto — o passo 3 lança N cópias dele |
| 3 | `03_gap_run_scrape.sh` | Orquestrador: lança N workers paralelos, espera todos, mescla, limpa os intermediários | Este é o comando que você de fato roda |
| 4 | `04_gap_merge_catalog.py` | Deduplica a saída de todos os shards pelo id do produto no `gap_catalog.csv` | Normalmente auto-invocado pelo passo 3; seguro rodar na mão também (ex. pra checar progresso no meio de uma execução) |

## Início rápido

```bash
cd /Users/sandromollica/Developer/Workspaces/Antigravity/scraping

# Passo 1 — só necessário uma vez, ou pra atualizar a lista de categorias
.venv/bin/python 01_gap_build_category_list.py

# Passos 2-4 — o scraping em si (padrão: 8 workers paralelos, ~1-1.5h)
./03_gap_run_scrape.sh 8
```

Saída: `gap_catalog.csv` com as colunas
`pid, name, original_price, current_price, on_sale, category_url, product_url`.

## Retomabilidade

Se o `03_gap_run_scrape.sh` (ou a máquina) for morto no meio da execução,
basta rodar o mesmo comando de novo. Cada worker mantém seu próprio log de
progresso (`gap_scrape_progress_<shard>.log`) e pula qualquer categoria já
marcada `DONE` nele, então nenhum trabalho já concluído é refeito. (Esses
logs — junto com os CSVs brutos e logs de stdout por shard — só existem
enquanto uma execução está em andamento ou incompleta; uma execução
totalmente bem sucedida os apaga e deixa só o `gap_catalog.csv`.)

## Limitações conhecidas

- **Não é 100% de todo SKU.** O grid de categoria do Gap é virtualizado —
  os cards hidratam conforme rolam pra dentro da viewport, e categorias
  muito grandes (200+ produtos) nem sempre hidratam completamente dentro
  do orçamento de scroll limitado do worker. A cobertura na prática ficou
  entre ~50-90% do total reportado pelo site em cada categoria, mas toda
  linha extraída é dado real, direto da página (sem inferência/chute).
- **`gap_category_urls.txt` pode ficar desatualizado.** O Gap
  adiciona/aposenta categorias com o tempo. Rode o
  `01_gap_build_category_list.py` periodicamente se precisar de uma lista
  de categorias atualizada.
- **Mudanças no site quebram os seletores CSS** que o
  `02_gap_scrape_worker.py` usa (`[data-testid="plp_product-card"]`, a
  extração de preço baseada em `aria-label`, etc.) se o Gap redesenhar o
  markup da página de listagem. Se uma execução começar a retornar 0
  produtos em geral, essa é a primeira coisa a checar.
