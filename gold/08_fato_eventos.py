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
    nome_tabela="gold.fato_eventos"
)

# COMMAND ----------

# DBTITLE 1,Criar dimensão
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

df_eventos = spark.table("silver.eventos")

df_dim_eventos = df_eventos.filter(
    (col("ativo") == True) &
    (col("registro_valido") == True)
).select(
    col("id_evento"),
    col("tipo_evento"),
    col("descricao_evento"),
    col("situacao_evento"),
    col("data_hora_inicio_evento"),
    col("data_hora_fim_evento"),
    col("id_orgao"),
    lit(codigo_auditoria).alias("codigo_auditoria")
).dropDuplicates(["id_evento"])

df_dim_eventos.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.fato_eventos")

# COMMAND ----------

finalizar_execucao(codigo_auditoria, "SUCESSO")
print(f"Dados salvos com sucesso na tabela gold.fato_eventos")