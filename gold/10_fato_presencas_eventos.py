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
    nome_tabela="gold.fato_presencas_eventos"
)

# COMMAND ----------

# DBTITLE 1,Criar dimensão
from pyspark.sql.functions import col, lit, to_date, date_format

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

df_eventos_deputados = spark.table("silver.eventos_deputados")
df_eventos = spark.table("silver.eventos")

df_fato_presencas_eventos = df_eventos_deputados.alias("ed").join(
    df_eventos.alias("e"),
    col("ed.id_evento") == col("e.id_evento"),
    "inner"
).select(
    col("ed.id_evento"),
    col("ed.id_deputado"),
    date_format(to_date(col("e.data_hora_inicio_evento")), "yyyyMMdd").cast("int").alias("id_data_evento"),
    col("e.tipo_evento"),
    lit(True).alias("presente"),
    col("ed.codigo_auditoria")
).filter(
    (col("ed.registro_valido") == True) &
    (col("ed.ativo") == True) &
    (col("e.registro_valido") == True) &
    (col("e.ativo") == True)
).dropDuplicates([
    "id_evento",
    "id_deputado"
])

df_fato_presencas_eventos.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.fato_presencas_eventos")

# COMMAND ----------

finalizar_execucao(codigo_auditoria, "SUCESSO")
print(f"Dados salvos com sucesso na tabela gold.fato_presencas_eventos")