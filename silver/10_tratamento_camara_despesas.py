# Databricks notebook source
from pyspark.sql.functions import col, trim, lower, upper, initcap, when, lit,concat_ws, length, regexp_replace, sha2

# COMMAND ----------

# MAGIC %run fast_track/silver/00_funcoes_tratamento_camara

# COMMAND ----------

# MAGIC %run fast_track/utils/auditoria

# COMMAND ----------

api = {
    "tabela_origem": "bronze.despesas",
    "tabela_destino": "silver.despesas",
    "chave": "hash_despesa",
    "campos_hash": [
        "id_deputado",
        "ano_despesa",
        "mes_despesa",
        "tipo_despesa",
        "codigo_documento",
        "codigo_lote",
        "tipo_documento",
        "codigo_tipo_documento",
        "data_documento",
        "numero_documento",
        "numero_ressarcimento",
        "parcela",
        "valor_documento",
        "valor_glosa",
        "valor_liquido",
        "nome_fornecedor",
        "documento_fornecedor",
        "url_documento"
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

    df_despesas = df_bronze.select(

        col("id_origem").cast("long").alias("id_deputado"),

        col("ano").cast("int").alias("ano_despesa"),
        col("mes").cast("int").alias("mes_despesa"),

        trim(col("tipoDespesa")).alias("tipo_despesa"),

        trim(col("codDocumento")).alias("codigo_documento"),
        trim(col("codLote")).alias("codigo_lote"),
        trim(col("codTipoDocumento")).alias("codigo_tipo_documento"),

        trim(col("tipoDocumento")).alias("tipo_documento"),

        to_date(col("dataDocumento")).alias("data_documento"),

        trim(col("numDocumento")).alias("numero_documento"),
        trim(col("numRessarcimento")).alias("numero_ressarcimento"),

        col("parcela").cast("int").alias("parcela"),

        col("valorDocumento").cast("double").alias("valor_documento"),
        col("valorGlosa").cast("double").alias("valor_glosa"),
        col("valorLiquido").cast("double").alias("valor_liquido"),

        trim(col("nomeFornecedor")).alias("nome_fornecedor"),
        trim(col("cnpjCpfFornecedor")).alias("documento_fornecedor"),

        trim(col("urlDocumento")).alias("url_documento"),

        col("data_ingestao").cast("timestamp").alias("data_ingestao"),

        trim(col("fonte")).alias("fonte"),
        trim(col("codigo_auditoria")).alias("codigo_auditoria")
    )

    df_despesas = df_despesas \
        .withColumn("tipo_despesa", validar_vazio(col("tipo_despesa"))) \
        .withColumn("codigo_documento", validar_vazio(col("codigo_documento"))) \
        .withColumn("codigo_lote", validar_vazio(col("codigo_lote"))) \
        .withColumn("codigo_tipo_documento", validar_vazio(col("codigo_tipo_documento"))) \
        .withColumn("tipo_documento", validar_vazio(col("tipo_documento"))) \
        .withColumn("numero_documento", validar_vazio(col("numero_documento"))) \
        .withColumn("numero_ressarcimento", validar_vazio(col("numero_ressarcimento"))) \
        .withColumn("nome_fornecedor", validar_vazio(col("nome_fornecedor"))) \
        .withColumn("documento_fornecedor", validar_vazio(col("documento_fornecedor"))) \
        .withColumn("url_documento", validar_vazio(col("url_documento")))

    df_despesas = df_despesas.withColumn(
        "hash_despesa",
        sha2(
            concat_ws(
                "||",
                col("id_deputado").cast("string"),
                col("codigo_documento"),
                col("numero_documento"),
                col("data_documento").cast("string"),
                col("valor_liquido").cast("string")
            ),
            256
        )
    )

    df_despesas = df_despesas.withColumn(
        "mensagem_validacao",
        concat_ws(
            " | ",
            when(col("hash_despesa").isNull(), lit("hash_despesa_nula")),
            when(col("id_deputado").isNull(), lit("id_deputado_nulo")),
            when(col("ano_despesa").isNull(), lit("ano_despesa_nulo")),
            when(col("mes_despesa").isNull(), lit("mes_despesa_nulo")),
            when(col("tipo_despesa").isNull(), lit("tipo_despesa_nula")),
            when(col("valor_liquido").isNull(), lit("valor_liquido_nulo")),
            when(col("data_ingestao").isNull(), lit("data_ingestao_nula"))
        )
    )

    df_despesas = df_despesas.withColumn(
        "registro_valido",
        when(col("mensagem_validacao") == "", lit(True)).otherwise(lit(False))
    )

    df_despesas = df_despesas.dropDuplicates([
        "hash_despesa",
        "data_ingestao"
    ])

    processar_scd2(
        api=api,
        df_tratado=df_despesas,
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