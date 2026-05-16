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
    nome_tabela="gold.dim_orgao"
)

# COMMAND ----------

# DBTITLE 1,Criar dimensão
from pyspark.sql.functions import col, lit

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

df_eventos = spark.table("silver.eventos")

df_dim_orgao = df_eventos.filter(
    (col("registro_valido") == True)
).select(
    col("id_orgao"),
    col("sigla_orgao"),
    col("nome_orgao"),
    col("apelido_orgao"),
    col("tipo_orgao"),
    lit(codigo_auditoria).alias("codigo_auditoria")
).dropDuplicates(["id_orgao"])

df_dim_orgao.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.dim_orgao")

# COMMAND ----------

finalizar_execucao(codigo_auditoria, "SUCESSO")
print(f"Dados salvos com sucesso na tabela gold.dim_orgao")