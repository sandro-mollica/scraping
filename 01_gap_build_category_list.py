"""Passo 1 do pipeline de catálogo do Gap.com: gera o gap_category_urls.txt.

Busca o sitemap de categorias do próprio Gap (um XML estático simples — não
precisa de navegador para este passo, diferente dos passos de scraping que
vêm depois) e transforma isso numa lista limpa, deduplicada, uma URL por
linha, de páginas de categoria de produto para o 02_gap_scrape_worker.py
percorrer.

POR QUE ISSO EXISTE COMO SCRIPT SEPARADO
------------------------------------------
O sitemap do Gap lista a mesma categoria em múltiplas formas de URL e, para
uma parcela considerável dos ids, múltiplas VEZES:
  - Uma URL "bonita", com caminho legível por humano, ex.:
      https://www.gap.com/browse/men/sweatshirts-and-sweatpants?cid=1066503
  - Uma URL genérica de fallback pra mesma categoria, ex.:
      https://www.gap.com/browse/category.do?cid=1066503
  - Às vezes as duas aparecem como entradas <loc> separadas, às vezes a
    mesma <loc> só se repete.
  - Um punhado de ids só aparece como /browse/info.do?cid=... — essas são
    páginas editoriais/de conteúdo (história da marca, guia de tamanhos,
    etc.), não listagens de produto, e desperdiçariam um ciclo inteiro de
    scraping por zero linhas de resultado.

O sitemap do Gap não distingue categorias de catálogo `browse` de
`browse/gapx` (colabs limitadas), `browse/matching` (conjuntos de família),
`browse/new`, `browse/employee-discount`, etc. — aqui qualquer página
identificada por um `cid` único (o parâmetro de query "category id" interno
do Gap) é tratada como uma categoria, desde que não seja só info.do, já que
páginas de sub-marca tipo `browse/gapx/...` ainda renderizam o mesmo grid
de produtos.

O ID da categoria (`cid`) é o que de fato determina qual grid de produtos a
página mostra — os segmentos de caminho legíveis são só estética. Por isso
este script agrupa cada URL do sitemap pelo seu `cid`, escolhe UMA URL
representante por grupo (preferindo um caminho bonito quando disponível,
já que é o que um humano favoritaria e é igualmente válido de buscar), e
descarta qualquer grupo que só existe como página de conteúdo info.do.

Rode de novo sempre que quiser uma lista de categorias atualizada (o Gap
adiciona/aposenta categorias com o tempo — ex. coleções sazonais) — sempre
sobrescreve o gap_category_urls.txt do zero; não faz merge com um arquivo
anterior.

Uso:
    .venv/bin/python 01_gap_build_category_list.py [--output CAMINHO]
"""

import argparse
import re

from scrapling.fetchers import Fetcher

SITEMAP_URL = "https://www.gap.com/native-category-sitemap.xml"
DEFAULT_OUTPUT = "gap_category_urls.txt"


def fetch_sitemap_locs(sitemap_url: str) -> list[str]:
    resp = Fetcher.get(sitemap_url)
    if resp.status != 200:
        raise RuntimeError(f"Falha ao buscar sitemap {sitemap_url}: HTTP {resp.status}")
    body = resp.body.decode() if isinstance(resp.body, bytes) else resp.body
    # O sitemap é XML simples <urlset><url><loc>...</loc>...</url>...</urlset>;
    # um regex já resolve aqui (não há aninhamento a se preocupar dentro de
    # <loc>) e evita puxar uma dependência de parser XML só por um campo.
    return re.findall(r"<loc>(.*?)</loc>", body)


def dedupe_by_cid(locs: list[str]) -> list[str]:
    by_cid: dict[str, list[str]] = {}
    for loc in locs:
        m = re.search(r"cid=(\d+)", loc)
        if not m:
            continue  # não é uma URL identificada por category-id, pula
        by_cid.setdefault(m.group(1), []).append(loc)

    representative_urls = []
    skipped_info_only = 0
    for cid, urls in by_cid.items():
        pretty = [u for u in urls if "/category.do" not in u and "/info.do" not in u]
        non_info = [u for u in urls if "/info.do" not in u]
        if not non_info:
            skipped_info_only += 1
            continue  # toda URL desse cid é página de conteúdo info.do -> não é categoria de produto
        # Prefere um caminho legível quando existe; senão cai pra qualquer
        # URL não-info disponível (tipicamente /category.do).
        chosen = pretty[0] if pretty else non_info[0]
        # O XML do sitemap escapa "&" como "&amp;" dentro do texto <loc>;
        # desfaz isso pra URL ficar diretamente usável como query string.
        representative_urls.append(chosen.replace("&amp;", "&"))

    print(f"  {len(by_cid)} ids de categoria únicos encontrados no sitemap")
    print(f"  {skipped_info_only} pulados (só páginas de conteúdo info.do, não grids de produto)")
    return representative_urls


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default=DEFAULT_OUTPUT, help=f"onde escrever a lista de URLs (padrão: {DEFAULT_OUTPUT})")
    parser.add_argument("--sitemap-url", default=SITEMAP_URL)
    args = parser.parse_args()

    print(f"Buscando {args.sitemap_url} ...")
    locs = fetch_sitemap_locs(args.sitemap_url)
    print(f"  {len(locs)} entradas <loc> no sitemap")

    urls = dedupe_by_cid(locs)
    urls.sort()  # conteúdo estável e determinístico entre execuções

    with open(args.output, "w", encoding="utf-8") as f:
        for u in urls:
            f.write(u + "\n")

    print(f"Escritas {len(urls)} URLs de categoria em {args.output}")


if __name__ == "__main__":
    main()
