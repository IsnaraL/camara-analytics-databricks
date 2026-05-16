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
    nome_tabela="gold.fato_despesas"
)

# COMMAND ----------

# DBTITLE 1,Criar dimensão
from pyspark.sql.functions import *

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

df_despesas = spark.table("silver.despesas")

df_fato_despesas = df_despesas.filter(
    (col("ativo") == True) &
    (col("registro_valido") == True)
).select(
    col("hash_despesa").alias("id_despesa"),
    col("id_deputado"),
    col("documento_fornecedor").alias("id_fornecedor"),
    col("tipo_despesa").alias("id_categoria_despesa"),
    col("ano_despesa").alias("ano"),
    col("mes_despesa").alias("mes"),
    col("data_documento"),
    col("numero_documento"),
    col("valor_documento"),
    col("valor_glosa"),
    col("valor_liquido"),
    lit(codigo_auditoria).alias("codigo_auditoria")
).dropDuplicates([
    "id_despesa"
])

df_fato_despesas.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.fato_despesas")

print("gold.fato_despesas criada com sucesso")

# COMMAND ----------

finalizar_execucao(codigo_auditoria, "SUCESSO")
print(f"Dados salvos com sucesso na tabela gold.fato_despesas")