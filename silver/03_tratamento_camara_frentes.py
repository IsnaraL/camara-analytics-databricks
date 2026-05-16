# Databricks notebook source
from pyspark.sql.functions import col, trim, lower, upper, initcap, when, lit,concat_ws, length, regexp_replace, to_date

# COMMAND ----------

# MAGIC %run fast_track/silver/00_funcoes_tratamento_camara

# COMMAND ----------

# MAGIC %run fast_track/utils/auditoria

# COMMAND ----------

api = {
    "tabela_origem": "bronze.frentes",
    "tabela_destino": "silver.frentes",
    "chave": "id_frente",
    "campos_hash": [
        "id_frente",
        "titulo_frente",
        "id_legislatura",
        "uri_frente"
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

    df_frentes = df_bronze.select(
        col("id").cast("long").alias("id_frente"),
        trim(col("titulo")).alias("titulo_frente"),
        col("idLegislatura").cast("long").alias("id_legislatura"),
        trim(col("uri")).alias("uri_frente"),
        col("data_ingestao").cast("timestamp").alias("data_ingestao")
    )

    df_frentes = df_frentes \
        .withColumn("titulo_frente", validar_vazio(col("titulo_frente"))) \
        .withColumn("uri_frente", validar_vazio(col("uri_frente")))

    df_frentes = df_frentes.withColumn(
        "mensagem_validacao",
        concat_ws(
            " | ",
            when(col("id_frente").isNull(), lit("id_frente_nulo")),
            when(col("titulo_frente").isNull(), lit("titulo_frente_nulo")),
            when(
                col("titulo_frente").isNotNull() &
                (length(col("titulo_frente")) < 5),
                lit("titulo_frente_invalido")
            ),
            when(col("id_legislatura").isNull(), lit("id_legislatura_nula")),
            when(col("uri_frente").isNull(), lit("uri_frente_nula")),
            when(
                col("uri_frente").isNotNull() &
                ~col("uri_frente").startswith("http"),
                lit("uri_frente_invalida")
            ),
            when(col("data_ingestao").isNull(), lit("data_ingestao_nula"))
        )
    )

    df_frentes = df_frentes.withColumn(
        "registro_valido",
        when(col("mensagem_validacao") == "", lit(True)).otherwise(lit(False))
    )

    df_frentes = df_frentes.dropDuplicates([
        "id_frente",
        "titulo_frente",
        "id_legislatura",
        "uri_frente",
        "data_ingestao"
    ])

    processar_scd2(
        api=api,
        df_tratado=df_frentes,
        codigo_auditoria=codigo_auditoria
    )

    status_execucao = "SUCESSO"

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