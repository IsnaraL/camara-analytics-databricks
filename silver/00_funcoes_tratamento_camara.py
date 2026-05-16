# Databricks notebook source
# DBTITLE 1,Importando funções básicas do PySpark
from pyspark.sql.functions import col, trim, lit, when, sha2, concat_ws, max as spark_max, to_date

# COMMAND ----------

# DBTITLE 1,Função para padronizar nomes de colunas Nome
def padronizar_nome(coluna):
    return initcap(lower(trim(coluna)))

# COMMAND ----------

# DBTITLE 1,Função para substituir strings vazias por nulo
def validar_vazio(coluna):
    return when(
        trim(coluna) == "",
        lit(None)
    ).otherwise(coluna)

# COMMAND ----------

# DBTITLE 1,Função para validar formato de email com regex
def validar_email(coluna):
    return coluna.rlike(
        "^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$"
    )

# COMMAND ----------

# DBTITLE 1,Função para converter strings vazias em datas nulas
def validar_data(coluna):
    return to_date(
        when(
            trim(coluna).isin(
                "",
                "0000-00-00",
                "0000-00-00T00:00:00"
            ),
            lit(None)
        ).otherwise(
            trim(coluna)
        )
    )

# COMMAND ----------

def validar_timestamp(coluna):
    return to_timestamp(
        when(
            trim(coluna).isin(
                "",
                "0000-00-00",
                "0000-00-00T00:00:00"
            ),
            lit(None)
        ).otherwise(
            trim(coluna)
        )
    )

# COMMAND ----------

# DBTITLE 1,Função para gerar hash único de registros
def gerar_hash_registro(df, campos_hash):
    return df.withColumn(
        "hash_registro",
        sha2(
            concat_ws(
                "||",
                *[col(campo).cast("string") for campo in campos_hash]
            ),
            256
        )
    )

# COMMAND ----------

# DBTITLE 1,Adicionar colunas para controle de versão SCD2
def adicionar_colunas_scd2(df, codigo_auditoria):
    return df \
        .withColumn("data_inicio", col("data_ingestao")) \
        .withColumn("data_fim", lit(None).cast("timestamp")) \
        .withColumn("ativo", lit(True)) \
        .withColumn("codigo_auditoria", lit(codigo_auditoria))

# COMMAND ----------

# DBTITLE 1,Função para processar incrementos e aplicar SCD2
def processar_scd2(api, df_tratado, codigo_auditoria):
    tabela_destino = api["tabela_destino"]
    chave = api["chave"]
    campos_hash = api["campos_hash"]

    spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

    df_tratado = gerar_hash_registro(df_tratado, campos_hash)

    if spark.catalog.tableExists(tabela_destino):

        ultima_data_processada = spark.table(tabela_destino) \
            .agg(spark_max("data_inicio").alias("ultima_data")) \
            .collect()[0]["ultima_data"]

        if ultima_data_processada is not None:
            df_para_processar = df_tratado.filter(
                (col("registro_valido") == True) &
                (col("data_ingestao") > lit(ultima_data_processada))
            )
        else:
            df_para_processar = df_tratado.filter(
                col("registro_valido") == True
            )

    else:
        df_para_processar = df_tratado.filter(
            col("registro_valido") == True
        )

    if df_para_processar.count() == 0:
        print(f"Nenhum registro novo para processar em {tabela_destino}")
        return

    datas_ingestao = [
        row["data_ingestao"]
        for row in df_para_processar
            .select("data_ingestao")
            .distinct()
            .orderBy("data_ingestao")
            .collect()
    ]

    nome_view = tabela_destino.replace(".", "_") + "_mudancas"

    for data in datas_ingestao:

        df_carga = df_para_processar \
            .filter(col("data_ingestao") == lit(data)) \
            .dropDuplicates([chave])

        df_carga = adicionar_colunas_scd2(
            df_carga,
            codigo_auditoria
        )

        if not spark.catalog.tableExists(tabela_destino):

            df_carga.write \
                .format("delta") \
                .mode("overwrite") \
                .saveAsTable(tabela_destino)

        else:

            df_hist_ativo = spark.table(tabela_destino) \
                .filter(col("ativo") == True)

            df_mudancas = df_carga.alias("novo") \
                .join(
                    df_hist_ativo.alias("hist"),
                    col(f"novo.{chave}") == col(f"hist.{chave}"),
                    "left"
                ) \
                .filter(
                    col(f"hist.{chave}").isNull() |
                    (col("novo.hash_registro") != col("hist.hash_registro"))
                ) \
                .select("novo.*")

            if df_mudancas.count() == 0:
                print(f"Sem mudanças para {tabela_destino} na carga {data}")
                continue

            df_mudancas.createOrReplaceTempView(nome_view)

            spark.sql(f"""
                MERGE INTO {tabela_destino} AS hist
                USING {nome_view} AS novo
                ON hist.{chave} = novo.{chave}
                AND hist.ativo = true

                WHEN MATCHED THEN UPDATE SET
                    hist.ativo = false,
                    hist.data_fim = novo.data_inicio
            """)

            df_mudancas.write \
                .format("delta") \
                .mode("append") \
                .saveAsTable(tabela_destino)

    print(f"Tabela {tabela_destino} processada com sucesso")