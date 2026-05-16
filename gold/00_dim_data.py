# Databricks notebook source
# DBTITLE 1,Importar funções para manipulação de dados
from pyspark.sql.functions import *

# COMMAND ----------

# DBTITLE 1,Criar calendário detalhado com atributos
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

data_inicio = add_months(current_date(), -120)
data_fim = add_months(current_date(), 120)

df_calendario = spark.range(1).select(
    explode(
        sequence(
            data_inicio,
            data_fim,
            expr("interval 1 day")
        )
    ).alias("data")
)

df_calendario = df_calendario.select(
    col("data"),

    date_format(col("data"), "dd-MM-yyyy")
        .alias("data_formatada"),

    year(col("data"))
        .alias("ano"),

    quarter(col("data"))
        .alias("trimestre"),

    month(col("data"))
        .alias("mes"),

    when(month(col("data")) == 1, "Janeiro")
    .when(month(col("data")) == 2, "Fevereiro")
    .when(month(col("data")) == 3, "Março")
    .when(month(col("data")) == 4, "Abril")
    .when(month(col("data")) == 5, "Maio")
    .when(month(col("data")) == 6, "Junho")
    .when(month(col("data")) == 7, "Julho")
    .when(month(col("data")) == 8, "Agosto")
    .when(month(col("data")) == 9, "Setembro")
    .when(month(col("data")) == 10, "Outubro")
    .when(month(col("data")) == 11, "Novembro")
    .otherwise("Dezembro")
        .alias("nome_mes"),

    date_format(col("data"), "yyyy-MM")
        .alias("mes_ano"),

    weekofyear(col("data"))
        .alias("semana_ano"),

    dayofmonth(col("data"))
        .alias("dia"),

    when(dayofweek(col("data")) == 1, "Domingo")
    .when(dayofweek(col("data")) == 2, "Segunda")
    .when(dayofweek(col("data")) == 3, "Terça")
    .when(dayofweek(col("data")) == 4, "Quarta")
    .when(dayofweek(col("data")) == 5, "Quinta")
    .when(dayofweek(col("data")) == 6, "Sexta")
    .otherwise("Sábado")
        .alias("nome_dia_semana"),

    when(dayofweek(col("data")).isin(1, 7), True)
    .otherwise(False)
        .alias("fim_semana")
)

# COMMAND ----------

# DBTITLE 1,Integrar feriados ao calendário
df_feriados = spark.table("silver.feriados").select(
    col("data_feriado"),
    col("nome_feriado"),
    col("tipo_feriado")
)

df_calendario = df_calendario.join(
    df_feriados,
    df_calendario["data"] == df_feriados["data_feriado"],
    "left"
)

df_calendario = df_calendario.select(
    col("data"),
    col("data_formatada"),
    col("ano"),
    col("trimestre"),
    col("mes"),
    col("nome_mes"),
    col("mes_ano"),
    col("semana_ano"),
    col("dia"),
    col("nome_dia_semana"),
    col("fim_semana"),

    when(col("data_feriado").isNotNull(), True)
    .otherwise(False)
        .alias("feriado"),

    col("nome_feriado"),
    col("tipo_feriado")
)

if spark.catalog.tableExists("gold.dim_data"):

    df_existente = spark.table("gold.dim_data") \
        .select("data")

    df_calendario = df_calendario.join(
        df_existente,
        on="data",
        how="left_anti"
    )

# COMMAND ----------

df_calendario.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable("gold.dim_data")

print("gold.dim_data atualizada com sucesso")