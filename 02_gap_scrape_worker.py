"""Passo 2 do pipeline de catálogo do Gap.com (veja os scripts numerados
nesta pasta pra sequência completa: 01 gera lista de categorias -> 02 [este
arquivo] faz o scraping, rodado em paralelo pelo 03 -> 04 faz o merge).

Worker: faz o scraping de UM SHARD (uma fatia) das páginas de categoria do
Gap.com — nome + preço do produto — usando o StealthyFetcher do Scrapling
(um navegador Chromium headless de verdade por baixo dos panos, não um
cliente HTTP simples).

Este arquivo é um script síncrono, de thread única. Não tem paralelismo
próprio — só processa suas categorias designadas uma atrás da outra. O
PARALELISMO vem inteiramente de fora: o 03_gap_run_scrape.sh lança várias
cópias deste mesmo script como processos de SO separados (um por
--shard-id), e cada cópia só mexe na sua própria fatia de categorias e nos
seus próprios arquivos de saída, então N cópias rodando ao mesmo tempo
nunca pisam uma na outra. Veja "SHARDING" abaixo pra entender exatamente
como uma cópia decide quais categorias são "suas", e veja o comentário de
cabeçalho do 03_gap_run_scrape.sh pra saber como essas N cópias são
lançadas, aguardadas e mescladas de volta.

POR QUE NAVEGADOR HEADLESS (e não um GET simples)
------------------------------------------------------
As páginas de categoria/listagem do Gap são uma SPA renderizada no cliente
(Next.js). Um GET HTTP simples retorna uma casca de HTML sem nada do grid
de produtos de verdade dentro — o grid é montado por JavaScript no
navegador depois do carregamento. Pior, o grid é *virtualizado*: na
primeira renderização só um lote de "cards" de produto realmente contém
dados; o resto existe como <div>s placeholder vazias que só são
preenchidas com o markup real de nome/preço quando rolam perto da viewport
visível (uma técnica de performance comum pra listas muito longas — não
construir DOM/buscar imagens dos 300 produtos que o usuário ainda não
rolou até). Então extrair dados reais exige: carregar a página num
navegador de verdade, depois rolar, esperando as placeholders hidratarem,
exatamente como um humano rolando a página faria acontecer.

Uso (normalmente invocado pelo 03_gap_run_scrape.sh, mas funciona sozinho
também):
    .venv/bin/python 02_gap_scrape_worker.py --shard-id 0 --num-shards 8

Retomável: toda categoria que este worker termina (com sucesso ou não)
ganha uma linha "DONE <url>" no seu próprio log de progresso. Ao iniciar,
um worker relê esse log e pula tudo que já está marcado como feito, então
rodar o mesmo comando de novo depois de uma queda/kill retoma exatamente
de onde parou, em vez de raspar tudo de novo do zero.
"""

import argparse
import csv
import os
import time
import traceback

from scrapling.fetchers import StealthyFetcher

# Produzido pelo 01_gap_build_category_list.py — rode-o primeiro se este
# arquivo ainda não existir, ou pra atualizá-lo com a lista de categorias
# atual do Gap.
CATEGORY_FILE = "gap_category_urls.txt"
FIELDNAMES = ["pid", "name", "original_price", "current_price", "on_sale", "category_url", "product_url"]


def raw_csv_path(shard_id: int) -> str:
    """Cada shard tem seu próprio arquivo de saída privado —
    gap_catalog_raw_<id>.csv — então N workers escrevendo simultaneamente
    nunca disputam o mesmo handle de arquivo. O 04_gap_merge_catalog.py é
    quem depois relê todos esses arquivos e os combina + deduplica no
    gap_catalog.csv final."""
    return f"gap_catalog_raw_{shard_id}.csv"


def progress_log_path(shard_id: int) -> str:
    """Cada shard também tem seu próprio log privado — que serve tanto de
    rastro de progresso legível por humano QUANTO de checkpoint de
    retomada (veja `done_urls` em main() abaixo)."""
    return f"gap_scrape_progress_{shard_id}.log"


def log(shard_id: int, msg: str):
    """Imprime no stdout (capturado pelo 03_gap_run_scrape.sh em
    gap_worker_<id>.stdout.log) E anexa no log de progresso próprio deste
    shard. O log de progresso é o registro durável — o redirecionamento do
    stdout é só pra acompanhar ao vivo enquanto roda."""
    line = f"[{time.strftime('%H:%M:%S')}] [shard {shard_id}] {msg}"
    print(line, flush=True)
    with open(progress_log_path(shard_id), "a") as f:
        f.write(line + "\n")


def make_scroll_action(state):
    """Constrói o callback `page_action` que o StealthyFetcher roda contra
    o objeto `page` do Playwright, ao vivo, depois do carregamento inicial
    da página.

    Por que um closure e não uma função simples: o StealthyFetcher chama
    `page_action(page)` e usa o VALOR DE RETORNO (a própria page) — não há
    canal pra ele devolver mais nada pra quem chamou. Mas precisamos saber,
    depois, quantas iterações de scroll foram necessárias e quantos cards
    de produto acabaram hidratados (pra linha de log). `state` é um dict
    simples passado pelo chamador (scrape_category, abaixo); o
    scroll_action interno captura essa variável por closure e escreve os
    resultados nela como efeito colateral, pro chamador poder ler
    state["iterations"] / state["last_count"] depois que
    StealthyFetcher.fetch() retorna.

    O laço de detecção de hidratação em si:
      1. Passo pequeno de scroll (1800px) + pausa curta (700ms) — imita um
         usuário rolando, dando à lógica de intersection-observer/
         virtualização da página a chance de notar cards placeholder
         recém-visíveis e começar a buscar o conteúdo deles.
      2. A cada 3ª iteração, pergunta à página viva (via
         eval_on_selector_all do Playwright, ou seja, JS de verdade
         executado no navegador) quantos cards de produto atualmente têm
         um label "Current price" hidratado. Esse é o sinal real de
         hidratação — um card placeholder é uma <div> vazia, então
         simplesmente não vai casar com esse seletor ainda.
      3. Rastreia quantas checagens consecutivas seguidas retornaram a
         MESMA contagem. Quando essa sequência atinge `stable_needed` (4
         checagens = ~12 passos de scroll sem crescimento), assume que
         todo card que ia hidratar nessa profundidade de scroll já
         hidratou, e para — não existe um sinal fixo de "100% carregado"
         pra esperar de outra forma, já que o próprio cabeçalho de
         contagem de resultados do Gap (ex. "212 Results") frequentemente
         excede o que o grid vai hidratar numa única sessão.
      4. `max_iters` (60) é um teto rígido pra uma categoria
         particularmente teimosa não travar o worker pra sempre caso a
         hidratação nunca estabilize por algum motivo.

    Efeito líquido: isso troca completude perfeita (rolar pra sempre até
    literalmente todo SKU de uma categoria com 200+ itens ter hidratado)
    por tempo limitado e previsível por categoria — veja o texto sobre
    paralelismo no 03_gap_run_scrape.sh pra entender por que essa troca é
    o que faz a execução inteira terminar em ~1-1.5h em vez de ~7h.
    """

    def scroll_action(page):
        page.wait_for_timeout(1500)  # deixa a renderização inicial do cliente assentar
        max_iters = 60
        stable_needed = 4
        last_count = -1
        stable_rounds = 0
        i = 0
        for i in range(max_iters):
            page.mouse.wheel(0, 1800)
            page.wait_for_timeout(700)
            if i % 3 == 0:
                try:
                    count = page.eval_on_selector_all(
                        '[data-testid="plp_product-card"] [aria-label^="Current price"]',
                        "els => els.length",
                    )
                except Exception:
                    # Página em meio a navegação/repaint — só reaproveita a
                    # última contagem conhecida em vez de deixar um erro
                    # transitório de eval abortar a categoria inteira.
                    count = last_count
                if count == last_count:
                    stable_rounds += 1
                else:
                    stable_rounds = 0
                last_count = count
                if stable_rounds >= stable_needed:
                    break
        page.wait_for_timeout(1200)  # assentamento final antes de ler o DOM
        state["iterations"] = i + 1
        state["last_count"] = last_count
        return page

    return scroll_action


def scrape_category(url: str):
    """Busca + hidrata via scroll uma página de categoria, depois extrai
    todo card de produto totalmente hidratado do DOM final.

    Retorna (rows, header_text, state):
      rows        - lista de dicts, um por produto hidratado, seguindo
                    FIELDNAMES.
      header_text - a string "<N> Results" do próprio Gap pra essa
                    categoria, usada só na linha de log (deixa ver
                    contagem-hidratada vs. total-reportado-pelo-site, ou
                    seja, quão completa foi a coleta dessa categoria).
      state       - o dict de diagnóstico de scroll do make_scroll_action
                    (iterações rodadas, contagem final de cards
                    hidratados).
    """
    state = {}
    resp = StealthyFetcher.fetch(
        url,
        network_idle=True,  # espera a rajada inicial de atividade de rede se acalmar antes de rodar page_action
        timeout=100000,  # teto generoso por categoria (ms) cobrindo carregamento de página + todo o laço de scroll
        page_action=make_scroll_action(state),
        block_ads=True,  # corta ruído de rede de anúncios/analytics -> network_idle mais rápido e estável
    )
    if resp.status != 200:
        raise RuntimeError(f"HTTP {resp.status}")

    # `resp` aqui é um Selector/Response do Scrapling sobre o DOM FINAL,
    # pós-scroll (não o HTML original enviado pelo servidor) — o
    # StealthyFetcher devolve o conteúdo renderizado da página viva, então
    # tudo que o laço de scroll hidratou está presente pro .css() consultar.
    cards = resp.css('[data-testid="plp_product-card"]')
    rows = []
    for c in cards:
        curr_label = c.css('[aria-label^="Current price"]::attr(aria-label)').get()
        if not curr_label:
            continue  # ainda é uma <div> placeholder vazia -> nada pra extrair, pula
        pid = (c.attrib.get("id") or "").replace("product", "")
        name = c.css(".plp_product-card-name::text").get()
        orig_label = c.css('[aria-label^="Original price"]::attr(aria-label)').get()
        # aria-labels têm o formato 'Original price: $79.95' / 'Current price: $63.00';
        # dividir por "$" e pegar o último pedaço é uma forma barata e
        # robusta de extrair só a string numérica sem precisar de regex.
        orig_price = orig_label.split("$")[-1].strip() if orig_label else ""
        curr_price = curr_label.split("$")[-1].strip()
        # Um card só carrega um label "Original price" quando está de fato
        # com desconto em relação a esse original — itens de preço cheio
        # só expõem "Current price". Então on_sale é simplesmente "achamos
        # um preço original, e ele difere do preço atual".
        on_sale = bool(orig_price and orig_price != curr_price)
        rows.append(
            {
                "pid": pid,
                "name": (name or "").strip(),
                "original_price": orig_price or curr_price,
                "current_price": curr_price,
                "on_sale": on_sale,
                "category_url": url,
                "product_url": f"https://www.gap.com/browse/product.do?pid={pid}" if pid else "",
            }
        )
    header = resp.css('[data-testid="plp-grid-header-items-count"]::text').get()
    return rows, header, state


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--shard-id", type=int, required=True, help="índice (base 0) deste worker")
    parser.add_argument("--num-shards", type=int, required=True, help="número total de workers paralelos")
    parser.add_argument("--category-file", default=CATEGORY_FILE)
    args = parser.parse_args()

    with open(args.category_file) as f:
        all_categories = [line.strip() for line in f if line.strip()]

    # --- O SHARDING DE VERDADE (único lugar onde o trabalho é dividido) ---
    # `i % args.num_shards == args.shard_id` seleciona toda categoria cuja
    # posição na lista completa é congruente com o id deste shard, módulo o
    # total de shards — ou seja, round-robin: o shard 0 pega os índices
    # 0, N, 2N, 3N, ...; o shard 1 pega 1, N+1, 2N+1, ...; e assim por
    # diante. Toda categoria pertence a exatamente um shard, e a fatia de
    # cada shard fica no máximo 1 categoria diferente da fatia de qualquer
    # outro shard (239 categorias / 8 shards = uma mistura de fatias de 29
    # e 30 categorias).
    #
    # Round-robin (em vez de um bloco contíguo, ex. shard 0 = as primeiras
    # 30 linhas do arquivo) importa porque o gap_category_urls.txt está
    # agrupado por departamento, e departamentos variam muito em tamanho de
    # categoria (uma categoria grande de "sapatos" vs. uma coleção sazonal
    # de colab nichada). Uma divisão contígua arrisca um shard pegar uma
    # sequência de categorias incomumente grandes enquanto outro pega uma
    # sequência de categorias minúsculas; intercalar por índice espalha
    # essa variância de tamanho igualmente, então os shards terminam mais
    # ou menos ao mesmo tempo. Isso importa porque o 03_gap_run_scrape.sh
    # não pode fazer o merge até todo shard ter saído — o tempo total de
    # execução é limitado pelo shard mais lento, então shards balanceados =
    # a execução inteira termina mais rápido.
    categories = [u for i, u in enumerate(all_categories) if i % args.num_shards == args.shard_id]

    raw_csv = raw_csv_path(args.shard_id)
    progress_log = progress_log_path(args.shard_id)

    # --- LÓGICA DE RETOMADA ---
    # Lê o PRÓPRIO log de progresso deste shard (nunca o de outro shard —
    # cada worker só olha pra sua própria contabilidade) e coleta toda URL
    # já marcada DONE de uma execução anterior. As URLs de categoria
    # funcionam diretamente como chave de retomada; não precisa de
    # contabilidade separada por id/índice.
    done_urls = set()
    if os.path.exists(progress_log):
        with open(progress_log) as f:
            for line in f:
                if " DONE " in line:
                    done_urls.add(line.strip().split(" DONE ")[-1])

    # Modo append ("a"): numa execução nova o arquivo ainda não existe,
    # então escrevemos o cabeçalho do CSV uma vez; numa execução retomada
    # deliberadamente NÃO reescrevemos o cabeçalho nem truncamos — linhas
    # novas só são anexadas depois do que esse shard já escreveu da vez
    # anterior.
    write_header = not os.path.exists(raw_csv)
    with open(raw_csv, "a", newline="", encoding="utf-8") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=FIELDNAMES)
        if write_header:
            writer.writeheader()

        for idx, url in enumerate(categories, 1):
            if url in done_urls:
                continue  # já tratado numa execução anterior deste shard
            log(args.shard_id, f"[{idx}/{len(categories)}] Fazendo scraping de {url}")
            try:
                t0 = time.time()
                rows, header, state = scrape_category(url)
                elapsed = time.time() - t0
                for row in rows:
                    writer.writerow(row)
                csvfile.flush()  # persiste em disco imediatamente -> um kill logo após essa linha não perde nada dessa categoria
                log(
                    args.shard_id,
                    f"  -> {len(rows)} produtos (site diz '{header}') "
                    f"em {elapsed:.1f}s [{state.get('iterations')} scrolls]",
                )
            except Exception as e:
                log(args.shard_id, f"  !! FALHOU: {e}")
                log(args.shard_id, traceback.format_exc().splitlines()[-1])
            finally:
                # Marcado DONE independente de sucesso ou exceção — uma URL
                # de categoria permanentemente quebrada (link morto,
                # mudança de layout, etc.) deve ser pulada na retomada, não
                # tentada de novo pra sempre. Falhas continuam visíveis no
                # log acima pra acompanhamento manual.
                log(args.shard_id, f"DONE {url}")

    log(args.shard_id, "Shard completo.")


if __name__ == "__main__":
    main()
