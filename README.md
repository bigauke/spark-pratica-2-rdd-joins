# 🚀 spark-pratica-2-rdd-joins

**Atividade Prática 2: RDDs — Log Maior, Nível WARN e Join com Produtos**

**Disciplina**: Processamento Big Data com Spark  
**Programa**: Residência Tecnológica em Inteligência Artificial — PPI Softex / SiDi  

---

## 📌 Objetivos
- Processar o log completo de 800 linhas (`common/dados/eventos_pedido.log`) usando RDDs e Regex.
- Realizar a contagem total de cada tipo de evento com `map` + `reduceByKey`.
- Filtrar exclusivamente o nível **WARN** (`ESTOQUE_INSUFICIENTE` e `CANCELADO`).
- Cruzar (fazer `join()`) os registros de warnings por `pedido_id` com os produtos em `common/dados/pedidos_grande.csv` (`pedido_id` -> `produto_id`).
- Agregar com `reduceByKey` para contar quantos warnings cada `produto_id` acumulou e destacar o produto mais problemático.

---

## 🛠️ Estrutura da Prática
```
praticas/pratica_2/
├── common/
│   └── dados/
│       ├── eventos_pedido.log       # Arquivo de log (800 registros)
│       └── pedidos_grande.csv       # Tabela de pedidos (300 registros)
├── gerar_dados.py                   # Script gerador da massa de dados
├── atividade_2_rdds_join.py         # Script PySpark RDD principal
├── Dockerfile                       # Container Docker com Python 3.10 e PySpark 3.5.1
├── docker-compose.yml               # Orquestração do contêiner Docker
└── README.md                        # Relatório da atividade e evidências
```

---

## 🚀 Como Executar com Docker Local

Na pasta `praticas/pratica_2/`, execute:

```bash
docker compose up --build
```

---

## 📝 Relatório de Entrega / Frase de Evidência

> **Classificação de Transformações x Ações**:
> *"No meu código, as chamadas `.textFile()`, `.map()`, `.filter()`, `.reduceByKey()` e `.join()` são **TRANSFORMAÇÕES** (lazy, constroem o plano de execução no RDD sem processar os dados); enquanto as chamadas `.collect()` e `.count()` são **AÇÕES** (eager, que disparam efetivamente a execução dos Jobs/Stages do Spark no cluster)."*

---

## 💡 Observações Técnicas Importantes
- **Inner Join do Spark RDD**: Alguns `pedido_id` presentes no log não possuem correspondente em `pedidos_grande.csv`. O método `.join()` de RDD realiza um *inner join* nativo e simplesmente ignora chaves sem correspondência, operando exatamente como esperado.
