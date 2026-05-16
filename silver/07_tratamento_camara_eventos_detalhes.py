# Databricks notebook source
from pyspark.sql.functions import col, trim, lower, upper, initcap, when, lit,concat_ws, length, regexp_replace, to_date,to_timestamp

# COMMAND ----------

# MAGIC %run fast_track/silver/00_funcoes_tratamento_camara

# COMMAND ----------

# MAGIC %run fast_track/utils/auditoria

# COMMAND ----------

api = {
    "tabela_origem": "bronze.eventos_deputados",
    "tabela_destino": "silver.eventos_deputados",
    "chave": "id_evento",
    "campos_hash": [
        "id_evento",
        "id_deputado",
        "id_legislatura",
        "nome_deputado",
        "sigla_partido",
        "sigla_uf",
        "email_deputado",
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

    df_eventos_deputados = df_bronze.select(

        col("id_origem")
            .cast("long")
            .alias("id_evento"),

        col("id")
            .cast("long")
            .alias("id_deputado"),

        col("idLegislatura")
            .cast("long")
            .alias("id_legislatura"),

        trim(col("nome"))
            .alias("nome_deputado"),

        upper(trim(col("siglaPartido")))
            .alias("sigla_partido"),

        upper(trim(col("siglaUf")))
            .alias("sigla_uf"),

        trim(col("email"))
            .alias("email_deputado"),

        col("data_ingestao")
            .cast("timestamp")
            .alias("data_ingestao"),

        trim(col("fonte"))
            .alias("fonte"),

        trim(col("codigo_auditoria"))
            .alias("codigo_auditoria")
    )

    df_eventos_deputados = df_eventos_deputados \
        .withColumn("nome_deputado", validar_vazio(col("nome_deputado"))) \
        .withColumn("sigla_partido", validar_vazio(col("sigla_partido"))) \
        .withColumn("sigla_uf", validar_vazio(col("sigla_uf"))) \
        .withColumn("email_deputado", validar_vazio(col("email_deputado"))) \

    df_eventos_deputados = df_eventos_deputados.withColumn(
        "mensagem_validacao",
        concat_ws(
            " | ",
            when(col("id_evento").isNull(), lit("id_evento_nulo")),
            when(col("id_deputado").isNull(), lit("id_deputado_nulo")),
            when(col("id_legislatura").isNull(), lit("id_legislatura_nula")),
            when(col("nome_deputado").isNull(), lit("nome_deputado_nulo")),
            when(col("sigla_partido").isNull(), lit("sigla_partido_nula")),
            when(col("sigla_uf").isNull(), lit("sigla_uf_nula")),
            when(col("data_ingestao").isNull(), lit("data_ingestao_nula"))
        )
    )

    df_eventos_deputados = df_eventos_deputados.withColumn(
        "registro_valido",
        when(
            col("mensagem_validacao") == "",
            lit(True)
        ).otherwise(lit(False))
    )

    df_eventos_deputados = df_eventos_deputados.dropDuplicates([
        "id_evento",
        "id_deputado",
        "id_legislatura",
        "data_ingestao"
    ])

    processar_scd2(
        api=api,
        df_tratado=df_eventos_deputados,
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