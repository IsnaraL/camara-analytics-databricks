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
    nome_tabela="gold.dim_partidos"
)

# COMMAND ----------

# DBTITLE 1,Criar dimensão
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

df_deputados = spark.table("silver.deputados")

df_dim_partido = df_deputados.filter(
    (col("ativo") == True) &
    (col("registro_valido") == True) &
    (col("sigla_partido").isNotNull())
).select(
    col("sigla_partido"),
    lit(codigo_auditoria).alias("codigo_auditoria")
).dropDuplicates(["sigla_partido"])


df_dim_partido.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.dim_partidos")

# COMMAND ----------

finalizar_execucao(codigo_auditoria, "SUCESSO")
print(f"Dados salvos com sucesso na tabela gold.dim_partidos")