# Databricks notebook source
from pyspark.sql.functions import col, trim, lower, upper, initcap, when, lit,concat_ws, length, regexp_replace, to_date,to_timestamp

# COMMAND ----------

# MAGIC %run fast_track/silver/00_funcoes_tratamento_camara

# COMMAND ----------

# MAGIC %run fast_track/utils/auditoria

# COMMAND ----------

api = {
    "tabela_origem": "bronze.votacoes",
    "tabela_destino": "silver.votacoes",
    "chave": "id_votacao",
    "campos_hash": [
        "id_votacao",
        "data_votacao",
        "data_hora_registro",
        "sigla_orgao",
        "descricao_votacao",
        "resultado_votacao"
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

    df_votacoes = df_bronze.select(

        trim(col("id"))
            .alias("id_votacao"),

        trim(col("data"))
            .alias("data_votacao"),

        validar_timestamp(
            col("dataHoraRegistro")
        ).alias("data_hora_registro"),

        trim(col("siglaOrgao"))
            .alias("sigla_orgao"),

        trim(col("descricao"))
            .alias("descricao_votacao"),

        trim(col("aprovacao"))
            .alias("resultado_votacao"),

        col("data_ingestao")
            .cast("timestamp")
            .alias("data_ingestao"),

        trim(col("fonte"))
            .alias("fonte"),

        trim(col("codigo_auditoria"))
            .alias("codigo_auditoria")
    )

    df_votacoes = df_votacoes \
        .withColumn("id_votacao", validar_vazio(col("id_votacao"))) \
        .withColumn("data_votacao", validar_vazio(col("data_votacao"))) \
        .withColumn("sigla_orgao", validar_vazio(col("sigla_orgao"))) \
        .withColumn("descricao_votacao", validar_vazio(col("descricao_votacao"))) \
        .withColumn("resultado_votacao", validar_vazio(col("resultado_votacao")))

    df_votacoes = df_votacoes.withColumn(
        "mensagem_validacao",
        concat_ws(
            " | ",
            when(col("id_votacao").isNull(), lit("id_votacao_nula")),
            when(col("data_votacao").isNull(), lit("data_votacao_nula")),
            when(col("data_hora_registro").isNull(), lit("data_hora_registro_nula")),
            when(col("sigla_orgao").isNull(), lit("sigla_orgao_nula")),
            when(col("descricao_votacao").isNull(), lit("descricao_votacao_nula")),
            when(col("resultado_votacao").isNull(), lit("resultado_votacao_nulo")),
            when(col("data_ingestao").isNull(), lit("data_ingestao_nula"))
        )
    )

    df_votacoes = df_votacoes.withColumn(
        "registro_valido",
        when(col("mensagem_validacao") == "", lit(True)).otherwise(lit(False))
    )

    df_votacoes = df_votacoes.dropDuplicates([
        "id_votacao",
        "data_votacao",
        "data_hora_registro",
        "sigla_orgao",
        "descricao_votacao",
        "resultado_votacao",
        "data_ingestao"
    ])

    processar_scd2(
        api=api,
        df_tratado=df_votacoes,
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