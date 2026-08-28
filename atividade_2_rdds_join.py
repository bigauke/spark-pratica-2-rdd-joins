"""
Atividade Prática 2 - RDDs: Parsing de Log, Nível WARN e Join com Produtos
Disciplina: Processamento Big Data com Spark
Programa Prioritário de Pesquisa, Desenvolvimento e Inovação — PPI Softex / SiDi
"""

import os
import re
import sys
from pyspark.sql import SparkSession

def parsear_linha(linha):
    """
    Parseia uma linha do arquivo de log usando Expressão Regular.
    Formato esperado: YYYY-MM-DD HH:MM:SS [LEVEL] EVENTO pedido_id=PED-XXX ...
    Retorna a tupla (timestamp, nivel, evento, pedido_id) ou None se não casar.
    """
    padrao = r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\s+\[(\w+)\]\s+(\w+)\s+pedido_id=(PED-\d+)"
    match = re.search(padrao, linha)
    if match:
        return (match.group(1), match.group(2), match.group(3), match.group(4))
    return None

def main():
    print("=" * 80)
    print("INICIANDO ATIVIDADE PRÁTICA 2 - RDDs: LOG PARSING, REDUCEBYKEY E JOIN")
    print("=" * 80)

    # Inicialização da SparkSession e obtenção do SparkContext (RDD API)
    spark = SparkSession.builder \
        .appName("AtividadePratica2_RDDs") \
        .master("local[*]") \
        .getOrCreate()

    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    dir_dados = os.path.join(os.path.dirname(__file__), "common", "dados")
    path_log = os.path.join(dir_dados, "eventos_pedido.log")
    path_csv = os.path.join(dir_dados, "pedidos_grande.csv")

    # -------------------------------------------------------------------------
    # PASSO 1 — Ler e parsear o log grande (eventos_pedido.log - 800 linhas)
    # -------------------------------------------------------------------------
    print("\n[PASSO 1] Lendo e parseando o log grande com sc.textFile()...")
    # Transformação: textFile()
    rdd_log_bruto = sc.textFile(path_log)
    
    # Transformações: map() e filter()
    rdd_eventos = rdd_log_bruto.map(parsear_linha).filter(lambda x: x is not None)

    # -------------------------------------------------------------------------
    # PASSO 2 — Contar eventos por tipo (log inteiro)
    # -------------------------------------------------------------------------
    print("\n[PASSO 2] Contando eventos por tipo com map() e reduceByKey()...")
    # Transformação: map() e reduceByKey()
    rdd_contagem_eventos = rdd_eventos.map(lambda x: (x[2], 1)).reduceByKey(lambda a, b: a + b)
    
    # Ação: collect()
    contagem_por_tipo = rdd_contagem_eventos.collect()
    
    print("\n--- CONTAGEM DE EVENTOS POR TIPO (LOG INTEIRO) ---")
    print(f"{'TIPO DE EVENTO':<25} | {'QUANTIDADE':<10}")
    print("-" * 40)
    for evento, qtd in sorted(contagem_por_tipo, key=lambda item: item[1], reverse=True):
        print(f"{evento:<25} | {qtd:<10}")

    # -------------------------------------------------------------------------
    # PASSO 3 — Filtrar o nível WARN (ESTOQUE_INSUFICIENTE e CANCELADO)
    # -------------------------------------------------------------------------
    print("\n[PASSO 3] Filtrando apenas o nível WARN...")
    # Transformações: filter() e map() para (pedido_id, evento)
    rdd_warnings = rdd_eventos \
        .filter(lambda x: x[1] == "WARN") \
        .map(lambda x: (x[3], x[2]))

    # Ação: count() para checagem
    total_warnings = rdd_warnings.count()
    print(f"-> Total de registros no nível WARN: {total_warnings}")

    # -------------------------------------------------------------------------
    # PASSO 4 — Join com produtos (pedidos_grande.csv)
    # -------------------------------------------------------------------------
    print("\n[PASSO 4] Cruzando os warnings com pedidos_grande.csv...")
    
    # Transformações: textFile(), filter() e map() para extrair (pedido_id, produto_id)
    rdd_csv_bruto = sc.textFile(path_csv)
    rdd_pedidos = rdd_csv_bruto \
        .filter(lambda line: not line.startswith("pedido_id")) \
        .map(lambda line: line.split(",")) \
        .map(lambda cols: (cols[0].strip(), cols[1].strip())) # (pedido_id, produto_id)

    # Transformação: join() entre RDD (pedido_id -> evento) e (pedido_id -> produto_id)
    # Resultado de join(): (pedido_id, (evento, produto_id))
    rdd_join_warnings_pedidos = rdd_warnings.join(rdd_pedidos)

    # Transformação: map() para (produto_id, 1) e reduceByKey() para contar por produto_id
    rdd_warnings_por_produto = rdd_join_warnings_pedidos \
        .map(lambda x: (x[1][1], 1)) \
        .reduceByKey(lambda a, b: a + b)

    # Ação: collect() para trazer os resultados agregados ao Driver
    lista_warnings_produto = rdd_warnings_por_produto.collect()
    lista_ordenada = sorted(lista_warnings_produto, key=lambda x: x[1], reverse=True)

    print("\n--- CONTAGEM DE WARNINGS POR PRODUTO_ID ---")
    print(f"{'PRODUTO ID':<15} | {'TOTAL DE WARNINGS':<20}")
    print("-" * 40)
    for prod_id, qtd in lista_ordenada:
        print(f"{prod_id:<15} | {qtd:<20}")

    # Destaque do produto mais problemático
    produto_campeao = lista_ordenada[0] if lista_ordenada else ("NENHUM", 0)
    print("\n" + "*" * 80)
    print(f"🔥 PRODUTO MAIS PROBLEMÁTICO (MAIOR ACÚMULO DE WARNINGS): {produto_campeao[0]} ({produto_campeao[1]} warnings)")
    print("*" * 80)

    # -------------------------------------------------------------------------
    # FRASE DE ENTREGA: CLASSIFICAÇÃO DE TRANSFORMAÇÕES X AÇÕES NO CÓDIGO
    # -------------------------------------------------------------------------
    print("\n" + "=" * 80)
    print("EVIDÊNCIA E CLASSIFICAÇÃO DE TRANSFORMAÇÕES X AÇÕES (ATIVIDADE 2):")
    print("=" * 80)
    frase_classificacao = (
        "No meu código, as chamadas .textFile(), .map(), .filter(), .reduceByKey() e .join() "
        "são TRANSFORMAÇÕES (lazy, constroem o plano de execução no RDD sem processar os dados); "
        "enquanto as chamadas .collect() e .count() são AÇÕES (eager, que disparam efetivamente "
        "a execução dos Jobs/Stages do Spark no cluster)."
    )
    print(frase_classificacao)
    print("=" * 80)

    spark.stop()
    print("\nSparkSession finalizada com sucesso.")

if __name__ == "__main__":
    main()
