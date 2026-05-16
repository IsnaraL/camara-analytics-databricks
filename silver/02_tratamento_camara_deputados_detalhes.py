# Databricks notebook source
from pyspark.sql.functions import col, trim, lower, upper, initcap, when, lit,concat_ws, length, regexp_replace, to_date

# COMMAND ----------

# MAGIC %run fast_track/silver/00_funcoes_tratamento_camara

# COMMAND ----------

# MAGIC %run fast_track/utils/auditoria

# COMMAND ----------

api = {
    "tabela_origem": "bronze.deputados_detalhes",
    "tabela_destino": "silver.deputados_detalhes",
    "chave": "id_deputado",
    "campos_hash": [
        "id_deputado",
        "nome_civil_deputado",
        "cpf_deputado",
        "sexo_deputado",
        "uf_nascimento",
        "municipio_nascimento",
        "data_nascimento",
        "data_falecimento",
        "escolaridade_deputado"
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

    df_deputados_detalhes = df_bronze.select(
        col("id").cast("long").alias("id_deputado"),
        padronizar_nome(col("nomeCivil")).alias("nome_civil_deputado"),
        regexp_replace(trim(col("cpf")),"[^0-9]","").alias("cpf_deputado"),
        upper(trim(col("sexo"))).alias("sexo_deputado"),
        upper(trim(col("ufNascimento"))).alias("uf_nascimento"),
        padronizar_nome(col("municipioNascimento")).alias("municipio_nascimento"),
        validar_data(col("dataNascimento")).alias("data_nascimento"),
        validar_data(col("dataFalecimento")).alias("data_falecimento"),
        padronizar_nome(col("escolaridade")).alias("escolaridade_deputado"),
        col("data_ingestao").cast("timestamp").alias("data_ingestao")
    )

    df_deputados_detalhes = df_deputados_detalhes \
        .withColumn("nome_civil_deputado", validar_vazio(col("nome_civil_deputado"))) \
        .withColumn("cpf_deputado", validar_vazio(col("cpf_deputado"))) \
        .withColumn("sexo_deputado", validar_vazio(col("sexo_deputado"))) \
        .withColumn("uf_nascimento", validar_vazio(col("uf_nascimento"))) \
        .withColumn("municipio_nascimento", validar_vazio(col("municipio_nascimento"))) \
        .withColumn("escolaridade_deputado", validar_vazio(col("escolaridade_deputado")))

    ufs_validas = [
        "AC","AL","AP","AM","BA","CE","DF","ES","GO",
        "MA","MT","MS","MG","PA","PB","PR","PE","PI",
        "RJ","RN","RS","RO","RR","SC","SP","SE","TO"
    ]

    sexos_validos = ["M", "F"]

    df_deputados_detalhes = df_deputados_detalhes.withColumn(
        "mensagem_validacao",
        concat_ws(
            " | ",
            when(col("id_deputado").isNull(), lit("id_deputado_nulo")),
            when(col("nome_civil_deputado").isNull(), lit("nome_civil_deputado_nulo")),
            when(
                col("nome_civil_deputado").isNotNull() &
                (length(col("nome_civil_deputado")) < 3),
                lit("nome_civil_deputado_invalido")
            ),
            when(col("cpf_deputado").isNull(), lit("cpf_deputado_nulo")),
            when(
                col("cpf_deputado").isNotNull() &
                (length(col("cpf_deputado")) != 11),
                lit("cpf_deputado_invalido")
            ),
            when(col("sexo_deputado").isNull(), lit("sexo_deputado_nulo")),
            when(
                col("sexo_deputado").isNotNull() &
                ~col("sexo_deputado").isin(sexos_validos),
                lit("sexo_deputado_invalido")
            ),
            when(
                col("uf_nascimento").isNotNull() &
                ~col("uf_nascimento").isin(ufs_validas),
                lit("uf_nascimento_invalida")
            ),
            when(col("data_nascimento").isNull(), lit("data_nascimento_nula")),
            when(
                col("data_falecimento").isNotNull() &
                (col("data_falecimento") < col("data_nascimento")),
                lit("data_falecimento_menor_que_nascimento")
            ),
            when(col("data_ingestao").isNull(), lit("data_ingestao_nula"))
        )
    )

    df_deputados_detalhes = df_deputados_detalhes.withColumn(
        "registro_valido",
        when(col("mensagem_validacao") == "", lit(True)).otherwise(lit(False))
    )

    df_deputados_detalhes = df_deputados_detalhes.dropDuplicates([
        "id_deputado",
        "nome_civil_deputado",
        "cpf_deputado",
        "sexo_deputado",
        "uf_nascimento",
        "municipio_nascimento",
        "data_nascimento",
        "data_falecimento",
        "escolaridade_deputado",
        "data_ingestao"
    ])

    processar_scd2(
        api=api,
        df_tratado=df_deputados_detalhes,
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