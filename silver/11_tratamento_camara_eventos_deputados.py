# Databricks notebook source
from pyspark.sql.functions import col, trim, lower, upper, initcap, when, lit,concat_ws, length, regexp_replace, to_date,to_timestamp

# COMMAND ----------

# MAGIC %run fast_track/silver/00_funcoes_tratamento_camara

# COMMAND ----------

# MAGIC %run fast_track/utils/auditoria

# COMMAND ----------

api = {
    "tabela_origem": "bronze.eventos_detalhes",
    "tabela_destino": "silver.eventos_detalhes",
    "chave": "id_evento",
    "campos_hash": [
        "id_evento",
        "tipo_evento",
        "descricao_evento",
        "situacao_evento",
        "data_hora_inicio_evento",
        "data_hora_fim_evento"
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

    df_eventos = df_bronze.select(

        col("id")
            .cast("long")
            .alias("id_evento"),

        trim(col("descricaoTipo"))
            .alias("tipo_evento"),

        trim(col("descricao"))
            .alias("descricao_evento"),

        upper(trim(col("situacao")))
            .alias("situacao_evento"),

        validar_timestamp(
            col("dataHoraInicio")
        ).alias("data_hora_inicio_evento"),

        validar_timestamp(
            col("dataHoraFim")
        ).alias("data_hora_fim_evento"),

        col("data_ingestao")
            .cast("timestamp")
            .alias("data_ingestao"),

        trim(col("fonte"))
            .alias("fonte"),

        trim(col("codigo_auditoria"))
            .alias("codigo_auditoria")
    )

    df_eventos = df_eventos \
        .withColumn("tipo_evento", validar_vazio(col("tipo_evento"))) \
        .withColumn("descricao_evento", validar_vazio(col("descricao_evento"))) \
        .withColumn("situacao_evento", validar_vazio(col("situacao_evento")))

    df_eventos = df_eventos.withColumn(
        "mensagem_validacao",
        concat_ws(
            " | ",
            when(col("id_evento").isNull(), lit("id_evento_nulo")),
            when(col("tipo_evento").isNull(), lit("tipo_evento_nulo")),
            when(col("descricao_evento").isNull(), lit("descricao_evento_nula")),
            when(col("situacao_evento").isNull(), lit("situacao_evento_nula")),
            when(col("data_hora_inicio_evento").isNull(), lit("data_hora_inicio_evento_nula")),
            when(
                col("data_hora_fim_evento").isNotNull() &
                col("data_hora_inicio_evento").isNotNull() &
                (col("data_hora_fim_evento") < col("data_hora_inicio_evento")),
                lit("data_hora_fim_evento_menor_que_inicio")
            ),
            when(col("data_ingestao").isNull(), lit("data_ingestao_nula"))
        )
    )

    df_eventos = df_eventos.withColumn(
        "registro_valido",
        when(
            col("mensagem_validacao") == "",
            lit(True)
        ).otherwise(lit(False))
    )

    df_eventos = df_eventos.dropDuplicates([
        "id_evento",
        "tipo_evento",
        "descricao_evento",
        "situacao_evento",
        "data_hora_inicio_evento",
        "data_hora_fim_evento",
        "data_ingestao"
    ])

    processar_scd2(
        api=api,
        df_tratado=df_eventos,
        codigo_auditoria=codigo_auditoria
    )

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