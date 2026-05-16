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
    nome_tabela="gold.fato_frentes_deputados"
)

# COMMAND ----------

# DBTITLE 1,Criar fato
from pyspark.sql.functions import col

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

df_frentes_membros = spark.table("silver.frentes_membros")
df_frentes = spark.table("silver.frentes")

df_fato_frentes_deputados = df_frentes_membros.alias("fm").join(
    df_frentes.alias("fr"),
    col("fm.id_frente") == col("fr.id_frente"),
    "left"
).filter(
    (col("fm.ativo") == True) &
    (col("fm.registro_valido") == True) &
    (col("fr.registro_valido") == True)
).select(
    col("fm.id_frente"),
    col("fr.titulo_frente"),
    col("fr.id_legislatura"),
    col("fm.id_deputado"),
    col("fm.nome_membro").alias("nome_deputado"),
    col("fm.sigla_partido"),
    col("fm.sigla_uf"),
    col("fm.codigo_auditoria")
).dropDuplicates(["id_frente", "id_deputado"])

df_fato_frentes_deputados.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.fato_frentes_deputados")

# COMMAND ----------

finalizar_execucao(codigo_auditoria, "SUCESSO")
print(f"Dados salvos com sucesso na tabela gold.fato_frentes_deputados")