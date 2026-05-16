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
    nome_tabela="gold.dim_categoria_despesa"
)

# COMMAND ----------

# DBTITLE 1,Criar dimensão
from pyspark.sql.functions import *

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

df_despesas = spark.table("silver.despesas")

df_dim_categoria_despesa = df_despesas.filter(
    (col("ativo") == True) &
    (col("registro_valido") == True)
).select(
    col("tipo_despesa").alias("id_categoria_despesa"),
    col("tipo_despesa"),
    col("tipo_documento"),
    lit(codigo_auditoria).alias("codigo_auditoria")
).dropDuplicates([
    "id_categoria_despesa"
])

df_dim_categoria_despesa.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.dim_categoria_despesa")

print("gold.dim_categoria_despesa criada com sucesso")

# COMMAND ----------

finalizar_execucao(codigo_auditoria, "SUCESSO")
print(f"Dados salvos com sucesso na tabela gold.dim_categoria_despesa")