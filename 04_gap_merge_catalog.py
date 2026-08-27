"""Passo 4 (final) do pipeline de catálogo do Gap.com (veja os scripts
numerados nesta pasta pra sequência completa: 01 gera lista de categorias
-> 02 faz o scraping, rodado em paralelo pelo 03 -> 04 [este arquivo] faz
o merge).

Passo de merge: combina a saída bruta de todo shard no gap_catalog.csv
final único, deduplicado pelo id do produto.

Normalmente você não roda isso direto — o 03_gap_run_scrape.sh chama
automaticamente assim que todo worker terminou. Também é seguro rodar na
mão a qualquer momento (ex. pra checar o progresso de um scraping ainda
em andamento, já que só lê os arquivos de shard sem modificá-los ou
apagá-los).

Isso roda DEPOIS que todo worker paralelo (02_gap_scrape_worker.py) já
saiu — o loop `wait` do 03_gap_run_scrape.sh garante essa ordem, então na
hora em que este script começa, nenhum arquivo gap_catalog_raw_*.csv ainda
está sendo escrito. É isso que torna uma leitura-e-merge sequencial simples
segura aqui: não há concorrência nenhuma a considerar neste arquivo, só nos
workers que produziram a entrada dele.

Por que a deduplicação é necessária: o MESMO produto pode legitimamente
aparecer em mais de uma categoria (ex. um moletom listado tanto em
"Men > Hoodies" quanto numa categoria sazonal de "New Arrivals"), então
cada shard pode tê-lo raspado independentemente — possivelmente até dois
shards diferentes, se as categorias desse produto caírem em fatias
diferentes do round-robin. Toda linha carrega o `pid` do produto (o id de
produto do próprio Gap, extraído do atributo DOM `id="product<pid>"` do
card), que é estável em toda categoria em que o produto aparece, então é a
chave natural de deduplicação.

`seen` guarda a PRIMEIRA ocorrência de cada pid encontrada, na ordem dos
arquivos de shard (gap_catalog_raw_0.csv, depois _1.csv, ...) e dentro de
cada arquivo, na ordem de escrita de cima pra baixo. Ocorrências
posteriores do mesmo pid são descartadas silenciosamente — espera-se que
carreguem o mesmo nome/preço de qualquer forma (o produto em si não muda
entre categorias), então qual ocorrência específica "vence" não importa
muito na prática.

Seguro de rodar várias vezes / a qualquer momento: só lê os arquivos de
shard brutos e (re)escreve o gap_catalog.csv; nunca mexe ou apaga os
próprios arquivos de shard (o 03_gap_run_scrape.sh faz essa limpeza
separadamente, e só depois de confirmar que este script produziu um
resultado não-vazio).
"""

import csv
import glob

FIELDNAMES = ["pid", "name", "original_price", "current_price", "on_sale", "category_url", "product_url"]
FINAL_CSV = "gap_catalog.csv"


def main():
    # sorted() -> ordem determinística de processamento dos shards (0, 1,
    # 2, ...) então rodar este script de novo nos mesmos inputs sempre
    # produz um gap_catalog.csv idêntico byte a byte (útil pra comparar
    # execuções).
    shard_files = sorted(glob.glob("gap_catalog_raw_*.csv"))
    if not shard_files:
        print("Nenhum arquivo de shard encontrado (gap_catalog_raw_*.csv). Rode os workers primeiro.")
        return

    seen = {}  # pid -> dict da linha, ordenado por inserção (dicts do Python preservam ordem de inserção)
    total_rows = 0
    for path in shard_files:
        with open(path, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                total_rows += 1
                pid = row.get("pid")
                if pid and pid not in seen:
                    seen[pid] = row
                # senão: ou não tem pid (linha malformada, pula) ou é uma
                # repetição de que já guardamos a primeira cópia -> pula
                # silenciosamente.

    with open(FINAL_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        writer.writeheader()
        for row in seen.values():
            writer.writerow(row)

    print(f"Lidas {total_rows} linhas de {len(shard_files)} arquivo(s) de shard.")
    print(f"Escritos {len(seen)} produtos únicos em {FINAL_CSV}.")


if __name__ == "__main__":
    main()
