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
    nome_tabela="gold.fato_votacoes"
)

# COMMAND ----------

# DBTITLE 1,Criar fato
from pyspark.sql.functions import col, lit

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

df_votos = spark.table("silver.votacoes_votos")

df_fato_votacoes = df_votos.filter(
    (col("ativo") == True) &
    (col("registro_valido") == True)
).select(
    col("id_voto"),
    col("id_votacao"),
    col("id_deputado"),
    col("voto_deputado"),
    lit(codigo_auditoria).alias("codigo_auditoria")
).dropDuplicates(["id_voto"])

df_fato_votacoes.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.fato_votacoes")

# COMMAND ----------

finalizar_execucao(codigo_auditoria, "SUCESSO")
print(f"Dados salvos com sucesso na tabela gold.fato_votacoes")