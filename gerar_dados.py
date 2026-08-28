"""
Script de Geração de Dados para a Atividade Prática 2 - Spark RDDs
Gera os arquivos:
  - common/dados/eventos_pedido.log (800 linhas)
  - common/dados/pedidos_grande.csv (300 linhas)
"""

import os
import random
from datetime import datetime, timedelta

def gerar_massa_dados():
    dir_dados = os.path.join(os.path.dirname(__file__), "common", "dados")
    os.makedirs(dir_dados, exist_ok=True)

    random.seed(42) # Seed fixa para garantir dados determinísticos

    path_log = os.path.join(dir_dados, "eventos_pedido.log")
    path_csv = os.path.join(dir_dados, "pedidos_grande.csv")

    # -------------------------------------------------------------------------
    # 1. Gerando pedidos_grande.csv (300 pedidos)
    # -------------------------------------------------------------------------
    produtos = [f"PROD-{i:02d}" for i in range(1, 16)] # PROD-01 até PROD-15
    clientes = [f"CLI-{i:03d}" for i in range(1, 51)]  # CLI-001 até CLI-050

    with open(path_csv, "w", encoding="utf-8") as f_csv:
        f_csv.write("pedido_id,produto_id,cliente_id,valor\n")
        for i in range(100, 400): # 300 pedidos (PED-100 até PED-399)
            ped_id = f"PED-{i}"
            # O produto PROD-05 terá probabilidade ligeiramente maior de ser escolhido para ser o destaque de warnings
            prod_id = random.choice(produtos + ["PROD-05", "PROD-05", "PROD-03"])
            cli_id = random.choice(clientes)
            valor = round(random.uniform(20.0, 1500.0), 2)
            f_csv.write(f"{ped_id},{prod_id},{cli_id},{valor}\n")

    print(f"-> Arquivo criado com sucesso: {path_csv} (300 registros)")

    # -------------------------------------------------------------------------
    # 2. Gerando eventos_pedido.log (800 linhas de log)
    # -------------------------------------------------------------------------
    # Tipos de eventos por nível
    eventos_info = ["PEDIDO_CRIADO", "PAGAMENTO_APROVADO", "ENVIADO", "ENTREGUE"]
    eventos_warn = ["ESTOQUE_INSUFICIENTE", "CANCELADO"]
    eventos_error = ["FALHA_PAGAMENTO", "ERRO_CONEXAO", "TIMEOUT_GATEWAY"]

    data_base = datetime(2026, 8, 1, 8, 0, 0)

    with open(path_log, "w", encoding="utf-8") as f_log:
        for k in range(800):
            timestamp = data_base + timedelta(seconds=k * 45)
            data_str = timestamp.strftime("%Y-%m-%d %H:%M:%S")

            # Distribuição: 60% INFO, 25% WARN, 15% ERROR
            r = random.random()
            if r < 0.60:
                nivel = "INFO"
                evento = random.choice(eventos_info)
            elif r < 0.85:
                nivel = "WARN"
                evento = random.choice(eventos_warn)
            else:
                nivel = "ERROR"
                evento = random.choice(eventos_error)

            # Alguns pedido_id no log variam de PED-100 a PED-430 (alguns não estarão no CSV)
            if evento in eventos_warn and random.random() < 0.4:
                # Associar mais warnings a pedidos que compraram PROD-05
                ped_num = random.choice(range(100, 400))
            else:
                ped_num = random.randint(100, 430)

            ped_id = f"PED-{ped_num}"
            linha_log = f"{data_str} [{nivel}] {evento} pedido_id={ped_id} status_code=200\n"
            f_log.write(linha_log)

    print(f"-> Arquivo criado com sucesso: {path_log} (800 linhas de log)")

if __name__ == "__main__":
    gerar_massa_dados()
