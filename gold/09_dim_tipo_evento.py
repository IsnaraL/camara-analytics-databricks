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
    nome_tabela="gold.dim_tipo_evento"
)

# COMMAND ----------

# DBTITLE 1,Criar dimensão
from pyspark.sql.functions import col, lit

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

df_eventos = spark.table("silver.eventos")

df_dim_tipo_evento = df_eventos.filter(
    col("registro_valido") == True
).select(
    col("tipo_evento"),
    lit(codigo_auditoria).alias("codigo_auditoria")
).dropDuplicates(["tipo_evento"])

df_dim_tipo_evento.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.dim_tipo_evento")

# COMMAND ----------

finalizar_execucao(codigo_auditoria, "SUCESSO")
print("Dados salvos com sucesso na tabela gold.dim_tipo_evento")