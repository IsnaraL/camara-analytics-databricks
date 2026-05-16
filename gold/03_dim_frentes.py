# Databricks notebook source
# DBTITLE 1,Importar funções para manipulação de dados
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Executar script utilitário de auditoria
# MAGIC %run fast_track/utils/auditoria

# COMMAND ----------

# DBTITLE 1,Inicializar auditoria
criar_tabela_auditoria()

codigo_auditoria = iniciar_auditoria(
    nome_tabela="gold.dim_frentes"
)

# COMMAND ----------

# DBTITLE 1,Criar dimensão
from pyspark.sql.functions import *

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

df_frentes = spark.table("silver.frentes_detalhes")

df_dim_frente = df_frentes.filter(
    (col("ativo") == True) &
    (col("registro_valido") == True)
).select(
    col("id_frente"),
    col("titulo_frente"),
    col("id_legislatura"),
    col("situacao_frente"),
    col("id_coordenador"),
    col("nome_coordenador"),
    col("sigla_partido_coordenador"),
    col("sigla_uf_coordenador"),
    lit(codigo_auditoria).alias("codigo_auditoria")
).dropDuplicates([
    "id_frente"
])

df_dim_frente.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.dim_frente")

print("gold.dim_frente criada com sucesso")

# COMMAND ----------

finalizar_execucao(codigo_auditoria, "SUCESSO")
print(f"Dados salvos com sucesso na tabela gold.dim_eventos")