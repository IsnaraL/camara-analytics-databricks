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
    nome_tabela="gold.dim_deputados"
)

# COMMAND ----------

# DBTITLE 1,Criar dimensão
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

df_deputados = spark.table("silver.deputados")
df_detalhes = spark.table("silver.deputados_detalhes")

window = Window.partitionBy("id_deputado") \
    .orderBy(col("data_ingestao").desc())

df_detalhes = df_detalhes.withColumn(
    "rn",
    row_number().over(window)
).filter(
    col("rn") == 1
).drop("rn")

df_dim_deputado = df_deputados.alias("dep").join(
    df_detalhes.alias("det"),
    col("dep.id_deputado") == col("det.id_deputado"),
    "left"
)

df_dim_deputado = df_dim_deputado.filter(
    (col("dep.ativo") == True) &
    (col("dep.registro_valido") == True)
).select(
    col("dep.id_deputado"),
    col("dep.nome_deputado"),
    col("dep.sigla_partido"),
    col("dep.sigla_uf"),
    col("dep.id_legislatura"),
    col("det.nome_civil_deputado"),
    col("det.cpf_deputado"),
    col("det.sexo_deputado"),
    col("det.escolaridade_deputado"),
    col("det.data_nascimento"),
    col("det.data_falecimento"),
    col("det.municipio_nascimento"),
    col("det.uf_nascimento"),
    lit(codigo_auditoria).alias("codigo_auditoria")
).dropDuplicates(["id_deputado"])


df_dim_deputado.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("gold.dim_deputados")


# COMMAND ----------

finalizar_execucao(codigo_auditoria, "SUCESSO")
print(f"Dados salvos com sucesso na tabela gold.dim_deputados")