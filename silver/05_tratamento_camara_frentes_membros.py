# Databricks notebook source
# DBTITLE 1,Importação das funções
from pyspark.sql.functions import col, trim, lower, upper, initcap, when, lit,concat_ws, length, regexp_replace, to_date

# COMMAND ----------

# DBTITLE 1,Execução das funções de tratamento da camara
# MAGIC %run fast_track/silver/00_funcoes_tratamento_camara

# COMMAND ----------

# DBTITLE 1,Execução do script utilitário de auditoria
# MAGIC %run fast_track/utils/auditoria

# COMMAND ----------

# DBTITLE 1,Configuração de parâmetros
api = {
    "tabela_origem": "bronze.frentes_membros",
    "tabela_destino": "silver.frentes_membros",
    "chave": "id_frente_membro",
    "campos_hash": [
        "id_frente",
        "id_deputado",
        "id_legislatura",
        "titulo_membro",
        "nome_membro",
        "sigla_partido",
        "sigla_uf",
        "email"
    ]
}

# COMMAND ----------

# DBTITLE 1,Inicialização auditoria
criar_tabela_auditoria()

codigo_auditoria = iniciar_auditoria(
    nome_tabela=api["tabela_destino"]
)


# COMMAND ----------

# DBTITLE 1,Tratamento e validação dos dados
status_execucao = None
mensagem_execucao = None

try:

    df_bronze = spark.table(api["tabela_origem"])

    df_membros = df_bronze.select(

        expr("try_cast(id_origem as bigint)")
            .alias("id_frente"),

        expr("try_cast(id as bigint)")
            .alias("id_deputado"),

        expr("try_cast(idLegislatura as bigint)")
            .alias("id_legislatura"),

        trim(col("titulo"))
            .alias("titulo_membro"),

        padronizar_nome(
            col("nome")
        ).alias("nome_membro"),

        upper(trim(col("siglaPartido")))
            .alias("sigla_partido"),

        upper(trim(col("siglaUf")))
            .alias("sigla_uf"),

        trim(col("email"))
            .alias("email"),

        col("data_ingestao")
            .cast("timestamp")
            .alias("data_ingestao"),

        trim(col("fonte"))
            .alias("fonte"),

        trim(col("api_fonte"))
            .alias("api_fonte"),

        trim(col("codigo_auditoria"))
            .alias("codigo_auditoria")
    )

    df_membros = df_membros \
        .withColumn("titulo_membro", validar_vazio(col("titulo_membro"))) \
        .withColumn("nome_membro", validar_vazio(col("nome_membro"))) \
        .withColumn("sigla_partido", validar_vazio(col("sigla_partido"))) \
        .withColumn("sigla_uf", validar_vazio(col("sigla_uf"))) \
        .withColumn("email", validar_vazio(col("email"))) \
        .withColumn("api_fonte", validar_vazio(col("api_fonte")))

    df_membros = df_membros.withColumn(
        "id_frente_membro",
        concat_ws(
            "_",
            col("id_frente").cast("string"),
            col("id_deputado").cast("string")
        )
    ) 

    df_membros = df_membros.withColumn(
        "mensagem_validacao",
        concat_ws(
            " | ",
            when(col("id_frente").isNull(), lit("id_frente_nulo")),
            when(col("id_deputado").isNull(), lit("id_deputado_nulo")),
            when(col("id_legislatura").isNull(), lit("id_legislatura_nula")),
            when(col("nome_membro").isNull(), lit("nome_membro_nulo")),
            when(col("sigla_partido").isNull(), lit("sigla_partido_nula")),
            when(col("sigla_uf").isNull(), lit("sigla_uf_nula")),
            when(col("data_ingestao").isNull(), lit("data_ingestao_nula"))
        )
    )

    df_membros = df_membros.withColumn(
        "registro_valido",
        when(col("mensagem_validacao") == "", lit(True)).otherwise(lit(False))
    )

    df_membros = df_membros.dropDuplicates([
        "id_frente",
        "id_deputado",
        "id_legislatura",
        "titulo_membro",
        "nome_membro",
        "sigla_partido",
        "sigla_uf",
        "email",
        "api_fonte",
        "data_ingestao"
    ])

    processar_scd2(
        api=api,
        df_tratado=df_membros,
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