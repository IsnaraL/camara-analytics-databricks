# Databricks notebook source
from pyspark.sql.functions import col, trim, lower, upper, initcap, when, lit,concat_ws, length, regexp_replace

# COMMAND ----------

# MAGIC %run fast_track/silver/00_funcoes_tratamento_camara

# COMMAND ----------

# MAGIC %run fast_track/utils/auditoria

# COMMAND ----------

api = {
    "tabela_origem": "bronze.deputados",
    "tabela_destino": "silver.deputados",
    "chave": "id_deputado",
    "campos_hash": [
        "id_deputado",
        "nome_deputado",
        "sigla_partido",
        "sigla_uf",
        "id_legislatura",
        "email_deputado"
    ]
}

# COMMAND ----------

criar_tabela_auditoria()

codigo_auditoria = iniciar_auditoria(
    nome_tabela=api["tabela_destino"]
)


# COMMAND ----------

status_execucao = None
mensagem_execucao = None

try:

    df_bronze = spark.table(api["tabela_origem"])

    df_deputados = df_bronze.select(
        col("id").cast("long").alias("id_deputado"),
        padronizar_nome(col("nome")).alias("nome_deputado"),
        upper(trim(col("siglaPartido"))).alias("sigla_partido"),
        upper(trim(col("siglaUf"))).alias("sigla_uf"),
        col("idLegislatura").cast("long").alias("id_legislatura"),
        lower(trim(col("email"))).alias("email_deputado"),
        col("data_ingestao").cast("timestamp").alias("data_ingestao")
    )

    df_deputados = df_deputados \
        .withColumn("nome_deputado", validar_vazio(col("nome_deputado"))) \
        .withColumn("sigla_partido", validar_vazio(col("sigla_partido"))) \
        .withColumn("sigla_uf", validar_vazio(col("sigla_uf"))) \
        .withColumn("email_deputado", validar_vazio(col("email_deputado")))

    ufs_validas = [
        "AC","AL","AP","AM","BA","CE","DF","ES","GO",
        "MA","MT","MS","MG","PA","PB","PR","PE","PI",
        "RJ","RN","RS","RO","RR","SC","SP","SE","TO"
    ]

    df_deputados = df_deputados.withColumn(
        "mensagem_validacao",
        concat_ws(
            " | ",
            when(col("id_deputado").isNull(), lit("id_deputado_nulo")),
            when(col("nome_deputado").isNull(), lit("nome_deputado_nulo")),
            when(
                col("nome_deputado").isNotNull() &
                (length(col("nome_deputado")) < 3),
                lit("nome_deputado_invalido")
            ),
            when(col("sigla_partido").isNull(), lit("sigla_partido_nula")),
            when(
                col("sigla_partido").isNotNull() &
                (length(col("sigla_partido")) < 2),
                lit("sigla_partido_invalida")
            ),
            when(col("sigla_uf").isNull(), lit("sigla_uf_nula")),
            when(
                col("sigla_uf").isNotNull() &
                ~col("sigla_uf").isin(ufs_validas),
                lit("sigla_uf_invalida")
            ),
            when(col("id_legislatura").isNull(), lit("id_legislatura_nula")),
            when(
                col("email_deputado").isNotNull() &
                ~validar_email(col("email_deputado")),
                lit("email_deputado_invalido")
            ),
            when(col("data_ingestao").isNull(), lit("data_ingestao_nula"))
        )
    )

    df_deputados = df_deputados.withColumn(
        "registro_valido",
        when(col("mensagem_validacao") == "", lit(True)).otherwise(lit(False))
    )

    df_deputados = df_deputados.dropDuplicates([
        "id_deputado",
        "nome_deputado",
        "sigla_partido",
        "sigla_uf",
        "id_legislatura",
        "email_deputado",
        "data_ingestao"
    ])

    processar_scd2(
        api=api,
        df_tratado=df_deputados,
        codigo_auditoria=codigo_auditoria
    )

    status_execucao = "SUCESSO"
    mensagem_execucao = f"{api['tabela_destino']} OK"

except Exception as e:

    status_execucao = "ERRO"
    mensagem_execucao = f"{api['tabela_destino']} ERRO: {e}"

    raise

finally:

    finalizar_execucao(
        codigo_auditoria,
        status_execucao,
        mensagem_execucao
    )

    print(mensagem_execucao)