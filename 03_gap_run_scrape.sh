#!/usr/bin/env bash
# ============================================================================
# Passo 3 do pipeline de catálogo do Gap.com (veja os scripts numerados
# nesta pasta pra sequência completa: 01 gera lista de categorias -> 02 faz
# o scraping (este arquivo orquestra cópias paralelas dele) -> 04 merge).
#
# Orquestrador do scraping paralelo do catálogo Gap.com.
#
# O QUE ISSO FAZ, DO INÍCIO AO FIM
# ---------------------------------
#   0. Exige que o gap_category_urls.txt já exista — rode o
#      01_gap_build_category_list.py primeiro se não existir (ou pra
#      atualizá-lo).
#   1. Lança N cópias do 02_gap_scrape_worker.py como processos de SO
#      separados, cada uma responsável por uma fatia disjunta das URLs de
#      categoria em gap_category_urls.txt.
#   2. Espera todo processo worker terminar.
#   3. Mescla + deduplica a saída de todos os workers (04_gap_merge_catalog.py)
#      no entregável único: gap_catalog.csv.
#   4. Apaga todo arquivo intermediário (CSVs brutos por shard, logs de
#      progresso por shard, logs de stdout por shard) — SÓ SE o passo de
#      merge deu certo e produziu um catálogo não-vazio. gap_catalog.csv é
#      o único arquivo que deve sobreviver a uma execução completa e bem
#      sucedida.
#
# POR QUE PARALELO, E COMO O PARALELISMO FUNCIONA DE VERDADE
# --------------------------------------------------------------
# O 02_gap_scrape_worker.py é Python síncrono/de thread única: busca uma
# página de categoria, espera ela renderizar e hidratar via scroll, escreve
# as linhas, e passa pra próxima categoria. Fazer as 239 categorias assim,
# uma atrás da outra, dá ~90-125s x 239 ≈ 6-8 horas — porque quase todo esse
# tempo é o worker parado esperando I/O (carregamento de página, network
# idle, timers de scroll), não fazendo computação.
#
# Esse perfil de "principalmente esperando" é exatamente o que torna isso
# embaraçosamente paralelo: N workers esperando N páginas diferentes ao
# mesmo tempo custam pouco mais tempo de relógio do que 1 worker esperando
# 1 página, contanto que a máquina tenha CPU/RAM/rede sobrando pra rodar N
# instâncias headless do Chromium ao mesmo tempo (cada chamada
# StealthyFetcher.fetch() lança sua própria instância de navegador). 8
# workers rodando ao mesmo tempo terminam em mais ou menos 239/8 ≈ 30
# categorias de tempo de relógio cada, em vez de 239.
#
# O paralelismo aqui é em nível de processo de SO, não threads/asyncio do
# Python:
#   - Cada worker é um `python 02_gap_scrape_worker.py --shard-id K ...`
#     lançado como processo próprio via `comando &` (o `&` no final o
#     coloca em background — o bash imediatamente segue em frente pra
#     iniciar o próximo em vez de esperar).
#   - `$!` captura o PID do processo mais recentemente colocado em
#     background; guardamos os N PIDs no array `pids` conforme os
#     lançamos.
#   - `wait "$pid"` bloqueia até esse processo específico terminar e
#     retorna seu código de saída. Fazer um loop de `wait` sobre cada PID
#     guardado é o que faz o orquestrador ficar parado até o ÚLTIMO worker
#     terminar, sem acidentalmente colher um processo que não lançamos
#     (`wait` sem argumento também funcionaria aqui, mas esperar por PIDs
#     nomeados é mais preciso caso este script cresça com outros jobs em
#     background).
#   - Como cada worker é um processo totalmente separado (seu próprio
#     interpretador Python, seu próprio navegador, seu próprio espaço de
#     memória), não há estado compartilhado, nem locks, nem condições de
#     corrida a considerar entre workers — a única coordenação necessária é
#     que eles escrevam em arquivos DIFERENTES.
#
# DIVISÃO DO TRABALHO: POR QUE ROUND-ROBIN, E ONDE ACONTECE
# ----------------------------------------------------------------
# A divisão de fato de "qual categoria vai pra qual shard" NÃO é decidida
# aqui — é decidida dentro do 02_gap_scrape_worker.py:
#     categories = [u for i, u in enumerate(all_categories) if i % num_shards == shard_id]
# ou seja, o shard 0 pega as categorias 0, 8, 16, 24, ...; o shard 1 pega
# 1, 9, 17, ...; e assim por diante. Este script só diz a cada worker qual
# shard ele é (--shard-id) e quantos shards existem no total (--num-shards);
# o worker calcula sua própria fatia a partir disso.
#
# Round-robin (em vez de dividir em blocos contíguos, ex. shard 0 =
# categorias 0-29, shard 1 = 30-59, ...) importa porque o
# gap_category_urls.txt está ordenado departamento por departamento
# (primeiro coisas masculinas, depois femininas, depois infantis, ...), e
# listagens de departamento variam muito em tamanho (uma categoria de
# "sapatos" tem 200+ produtos, uma coleção de colab nichada de temporada
# pode ter 8). Blocos contíguos arriscariam um shard pegar um bloco de
# categorias incomumente grandes enquanto outro pega um bloco de
# categorias minúsculas, desbalanceando os workers feio. Intercalar por
# índice espalha essa variância igualmente entre todo shard, então eles
# terminam mais ou menos ao mesmo tempo — o que importa porque o tempo
# total de execução é limitado pelo shard MAIS LENTO (o orquestrador não
# pode fazer o merge até todo `wait` acima retornar).
#
# POR QUE ESSE ESQUEMA DE UM ARQUIVO POR SHARD (em vez de um CSV compartilhado)
# ----------------------------------------------------------------------------------
# 8 processos independentes escrevendo num único gap_catalog.csv
# compartilhado ao mesmo tempo precisariam de file locking pra evitar
# escritas intercaladas/corrompidas — complexidade extra sem benefício. Em
# vez disso, todo worker tem seu próprio arquivo de saída privado
# (gap_catalog_raw_<shard>.csv) e seu próprio log de progresso privado
# (gap_scrape_progress_<shard>.log), então não há disputa nenhuma entre
# workers. O 04_gap_merge_catalog.py é o único passo que relê os N CSVs
# brutos de volta (depois que todo worker já saiu, então nada ainda está
# sendo escrito) e os deduplica pelo id do produto no gap_catalog.csv final
# único.
#
# RETOMABILIDADE
# -----------------
# O log de progresso de cada worker registra uma linha "DONE <url>" depois
# de cada categoria (sucesso OU falha — uma categoria que falhou também é
# marcada como feita, pra uma URL permanentemente quebrada não tentar de
# novo pra sempre). Ao iniciar, um worker lê o PRÓPRIO log, monta o
# conjunto de URLs já feitas, e as pula. Isso significa: se este script (ou
# a máquina) morrer no meio, ou for morto externamente, simplesmente
# rodar `./03_gap_run_scrape.sh N` de novo com o MESMO N retoma todo shard
# exatamente de onde parou — sem flags, sem contabilidade manual. (Usar um
# N diferente reembaralha qual shard é dono de qual categoria, o que ainda
# funciona, mas torna a contabilidade de "já feito" menos útil já que uma
# categoria feita sob o sharding antigo não vai ser reconhecida como feita
# pelo log do novo shard dela.)
#
# Uso:
#   ./03_gap_run_scrape.sh [num_workers]
#
# Padrão: 8 workers. Estimativa de tempo de relógio: (num_categorias /
# num_workers) categorias por worker x ~90-125s cada. 239 categorias (a
# contagem no momento em que isso foi escrito — rodar o
# 01_gap_build_category_list.py de novo pode mudar esse número) com 8
# workers ≈ 30 categorias/worker ≈ 1-1.5h no total.
# ============================================================================

set -euo pipefail
cd "$(dirname "$0")"

if [[ ! -f gap_category_urls.txt ]]; then
    echo "gap_category_urls.txt não encontrado — rode 01_gap_build_category_list.py primeiro." >&2
    exit 1
fi

NUM_WORKERS="${1:-8}"
NUM_CATEGORIES="$(wc -l < gap_category_urls.txt | tr -d ' ')"

echo "Lançando $NUM_WORKERS workers paralelos sobre $NUM_CATEGORIES categorias..."
echo "Logs: gap_scrape_progress_<shard>.log   CSVs brutos: gap_catalog_raw_<shard>.csv"
echo

# Um slot de array por worker, guardando o PID que o bash atribui a ele ao lançar.
pids=()
for ((shard=0; shard<NUM_WORKERS; shard++)); do
    # `&` coloca este comando em background: o bash o inicia, NÃO espera
    # por ele, e imediatamente segue o loop for pra lançar o próximo shard.
    # Redirecionar stdout+stderr pra um arquivo por shard evita que a saída
    # de console de N processos se intercale num ruído ilegível.
    .venv/bin/python 02_gap_scrape_worker.py --shard-id "$shard" --num-shards "$NUM_WORKERS" \
        > "gap_worker_${shard}.stdout.log" 2>&1 &

    # `$!` = PID do job que acabou de ser colocado em background. Precisa
    # ser capturado imediatamente (antes do próximo `&` sobrescrever) —
    # daí atribuir a uma variável nomeada em vez de reler `$!` depois.
    new_pid=$!
    pids+=("$new_pid")
    echo "  shard $shard iniciado (pid $new_pid)"
done

echo
echo "Esperando todos os workers terminarem..."
fail=0
for pid in "${pids[@]}"; do
    # `wait <pid>` bloqueia o orquestrador aqui até esse processo
    # específico terminar, depois retorna seu status de saída. Fazer esse
    # loop sobre cada PID guardado faz o loop como um todo não seguir em
    # frente até o ÚLTIMO worker (por ordem de término, não de
    # lançamento) ter terminado — ou seja, tempo total de relógio = o
    # shard mais lento, não a soma de todos os shards.
    if ! wait "$pid"; then
        fail=1
    fi
done

echo
if [[ "$fail" -ne 0 ]]; then
    echo "Um ou mais workers saíram com erro — confira gap_worker_*.stdout.log"
    echo "(As categorias deles ainda estão marcadas DONE nos logs de progresso, então"
    echo " rodar de novo não vai tentar de novo; confira os logs manualmente se alguma"
    echo " categoria parecer com poucos resultados.)"
fi

echo "Mesclando resultados dos shards..."
.venv/bin/python 04_gap_merge_catalog.py

echo
# Só faz a limpeza se o merge realmente produziu um catálogo utilizável:
# linha de cabeçalho + pelo menos uma linha de dado. Isso protege contra
# apagar silenciosamente todo CSV bruto de shard (as únicas cópias dos
# dados raspados) se o merge falhar cedo ou rodar contra um conjunto vazio/
# corrompido de arquivos de shard.
if [[ -s gap_catalog.csv ]] && [[ "$(wc -l < gap_catalog.csv)" -gt 1 ]]; then
    echo "Limpando arquivos intermediários (CSVs brutos de shard + logs)..."
    rm -f gap_catalog_raw_*.csv gap_scrape_progress_*.log gap_worker_*.stdout.log
    echo "Pronto. Catálogo final: gap_catalog.csv (arquivos intermediários removidos)"
else
    echo "gap_catalog.csv parece vazio ou ausente — NÃO apagando arquivos intermediários."
    echo "Investigue gap_catalog_raw_*.csv / gap_scrape_progress_*.log antes de tentar de novo."
    exit 1
fi
