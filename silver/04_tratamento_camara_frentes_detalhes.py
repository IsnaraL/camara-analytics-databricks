# Databricks notebook source
# DBTITLE 1,Importação das funções
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# DBTITLE 1,Execução das funções de tratamento da camara
# MAGIC %run fast_track/silver/00_funcoes_tratamento_camara

# COMMAND ----------

# DBTITLE 1,Execução do script utilitário de auditoria
# MAGIC %run fast_track/utils/auditoria

# COMMAND ----------

# DBTITLE 1,Configuração de parâmetros
api = {
    "nome": "frentes_detalhes",
    "camada": "silver",
    "tabela_origem": "bronze.frentes_detalhes",
    "tabela_destino": "silver.frentes_detalhes",
    "chave": "id_frente",
    "campos_hash": [
        "titulo_frente",
        "id_legislatura",
        "situacao_frente",
        "telefone_frente",
        "email_frente",
        "id_coordenador",
        "nome_coordenador",
        "sigla_partido_coordenador",
        "sigla_uf_coordenador"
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

    schema_coordenador = StructType([
        StructField("id", LongType(), True),
        StructField("nome", StringType(), True),
        StructField("siglaPartido", StringType(), True),
        StructField("siglaUf", StringType(), True)
    ])

    df_bronze = df_bronze.withColumn(
        "coordenador_struct",
        from_json(
            col("coordenador"),
            schema_coordenador
        )
    )

    df_frentes = df_bronze.select(
        col("id")
            .cast("long")
            .alias("id_frente"),
        trim(col("titulo"))
            .alias("titulo_frente"),

        col("idLegislatura")
            .cast("long")
            .alias("id_legislatura"),

        upper(trim(col("situacao")))
            .alias("situacao_frente"),

        trim(col("telefone"))
            .alias("telefone_frente"),

        lower(trim(col("email")))
            .alias("email_frente"),

        trim(col("api_fonte"))
            .alias("api_fonte"),

        col("coordenador_struct.id")
            .cast("long")
            .alias("id_coordenador"),

        padronizar_nome(
            col("coordenador_struct.nome")
        ).alias("nome_coordenador"),

        upper(trim(
            col("coordenador_struct.siglaPartido")
        )).alias("sigla_partido_coordenador"),

        upper(trim(
            col("coordenador_struct.siglaUf")
        )).alias("sigla_uf_coordenador"),

        col("data_ingestao")
            .cast("timestamp")
            .alias("data_ingestao"),

        trim(col("fonte"))
            .alias("fonte"),

        trim(col("codigo_auditoria"))
            .alias("codigo_auditoria")
    )

    df_frentes = df_frentes \
        .withColumn("titulo_frente", validar_vazio(col("titulo_frente"))) \
        .withColumn("situacao_frente", validar_vazio(col("situacao_frente"))) \
        .withColumn("telefone_frente", validar_vazio(col("telefone_frente"))) \
        .withColumn("email_frente", validar_vazio(col("email_frente"))) \
        .withColumn("api_fonte", validar_vazio(col("api_fonte"))) \
        .withColumn("nome_coordenador", validar_vazio(col("nome_coordenador"))) \
        .withColumn("sigla_partido_coordenador", validar_vazio(col("sigla_partido_coordenador"))) \
        .withColumn("sigla_uf_coordenador", validar_vazio(col("sigla_uf_coordenador")))

    ufs_validas = [
        "AC", "AL", "AP", "AM", "BA", "CE", "DF",
        "ES", "GO", "MA", "MT", "MS", "MG", "PA",
        "PB", "PR", "PE", "PI", "RJ", "RN", "RS",
        "RO", "RR", "SC", "SP", "SE", "TO"
    ]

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
            when(col("situacao_frente").isNull(), lit("situacao_frente_nula")),
            when(col("nome_coordenador").isNull(), lit("nome_coordenador_nulo")),
            when(
                col("sigla_uf_coordenador").isNotNull() &
                ~col("sigla_uf_coordenador").isin(ufs_validas),
                lit("sigla_uf_coordenador_invalida")
            ),
            when(
                col("email_frente").isNotNull() &
                ~validar_email(col("email_frente")),
                lit("email_frente_invalido")
            ),
            when(col("data_ingestao").isNull(), lit("data_ingestao_nula"))
        )
    )

    df_frentes = df_frentes.withColumn(
        "registro_valido",
        when(
            col("mensagem_validacao") == "",
            lit(True)
        ).otherwise(lit(False))
    )

    df_frentes = df_frentes.dropDuplicates([
        "id_frente",
        "titulo_frente",
        "id_legislatura",
        "situacao_frente",
        "telefone_frente",
        "email_frente",
        "id_coordenador",
        "nome_coordenador",
        "sigla_partido_coordenador",
        "sigla_uf_coordenador",
        "api_fonte",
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

    mensagem_execucao = (
        f"{api['tabela_destino']} ERRO: {e}"
    )

    raise

finally:

    finalizar_execucao(
        codigo_auditoria,
        status_execucao,
        mensagem_execucao
    )

    if mensagem_execucao:
        print(mensagem_execucao)
    else:
        print(
            f"{api['tabela_destino']} processada com sucesso"
        )