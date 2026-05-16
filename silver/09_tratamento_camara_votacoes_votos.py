# Databricks notebook source
from pyspark.sql.functions import col, trim, lower, upper, initcap, when, lit,concat_ws, length, regexp_replace, to_date,to_timestamp,to_time, get_json_object

# COMMAND ----------

# MAGIC %run fast_track/silver/00_funcoes_tratamento_camara

# COMMAND ----------

# MAGIC %run fast_track/utils/auditoria

# COMMAND ----------

api = {
    "tabela_origem": "bronze.votacoes_votos",
    "tabela_destino": "silver.votacoes_votos",
    "chave": "id_voto",
    "campos_hash": [
        "id_voto",
        "id_votacao",
        "id_deputado",
        "voto_deputado"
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

    df_votos = df_bronze.select(

        trim(col("id_origem"))
            .alias("id_votacao"),

        get_json_object(col("deputado_"), "$.id")
            .cast("long")
            .alias("id_deputado"),

        upper(trim(col("tipoVoto")))
            .alias("voto_deputado"),

        col("data_ingestao")
            .cast("timestamp")
            .alias("data_ingestao"),

        trim(col("fonte"))
            .alias("fonte"),

        lit(codigo_auditoria)
            .alias("codigo_auditoria")
    )

    df_votos = df_votos.withColumn(
        "id_voto",
        concat_ws(
            "-",
            col("id_votacao"),
            col("id_deputado").cast("string")
        )
    )

    df_votos = df_votos \
        .withColumn("id_votacao", validar_vazio(col("id_votacao"))) \
        .withColumn("voto_deputado", validar_vazio(col("voto_deputado")))

    df_votos = df_votos.withColumn(
        "mensagem_validacao",
        concat_ws(
            " | ",
            when(col("id_voto").isNull(), lit("id_voto_nulo")),
            when(col("id_votacao").isNull(), lit("id_votacao_nula")),
            when(col("id_deputado").isNull(), lit("id_deputado_nulo")),
            when(col("voto_deputado").isNull(), lit("voto_deputado_nulo")),
            when(col("data_ingestao").isNull(), lit("data_ingestao_nula"))
        )
    )

    df_votos = df_votos.withColumn(
        "registro_valido",
        when(col("mensagem_validacao") == "", lit(True)).otherwise(lit(False))
    )

    df_votos = df_votos.dropDuplicates([
        "id_voto",
        "id_votacao",
        "id_deputado",
        "voto_deputado",
        "data_ingestao"
    ])

    processar_scd2(
        api=api,
        df_tratado=df_votos,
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