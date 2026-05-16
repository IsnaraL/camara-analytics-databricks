# Databricks notebook source
from pyspark.sql.functions import *

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
df_bronze = spark.table("bronze.feriados")

df_feriados = df_bronze.select(

    to_date(col("date"))
        .alias("data_feriado"),

    trim(col("name"))
        .alias("nome_feriado"),

    initcap(trim(col("type")))
        .alias("tipo_feriado"),

    col("ano_referencia")
        .cast("int")
        .alias("ano_referencia"),

    col("data_ingestao")
        .cast("timestamp")
        .alias("data_ingestao_utc"),

    from_utc_timestamp(
        col("data_ingestao"),
        "America/Sao_Paulo"
    ).alias("data_ingestao_brasilia")
)

df_feriados = df_feriados.dropDuplicates()

df_feriados.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver.feriados")

print("Tabela silver.feriados criada com sucesso")