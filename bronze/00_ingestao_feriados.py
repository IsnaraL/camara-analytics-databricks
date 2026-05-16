# Databricks notebook source
import requests
from datetime import datetime
from pyspark.sql.functions import *

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")

ano_atual = datetime.now().year

anos = list(range(
    ano_atual - 10,
    ano_atual + 11
))

feriados = []

anos_existentes = []

if spark.catalog.tableExists("bronze.feriados"):

    anos_existentes = [
        row["ano_referencia"]
        for row in spark.table("bronze.feriados")
            .select("ano_referencia")
            .distinct()
            .collect()
    ]

def obter_feriados(ano):

    url = f"https://brasilapi.com.br/api/feriados/v1/{ano}"

    try:
        response = requests.get(url, timeout=60)

        if response.status_code != 200:
            print(f"Erro ao buscar feriados {ano}")
            return []

        dados = response.json()
        print(f"Feriados carregados {ano}: {len(dados)}")

        return dados

    except Exception as e:
        print(f"Erro no ano {ano}: {e}")
        return []

for ano in anos:

    if ano in anos_existentes:
        print(f"Ano já carregado: {ano}")
        continue

    dados = obter_feriados(ano)

    for item in dados:
        item["ano_referencia"] = ano
        item["api_fonte"] = f"https://brasilapi.com.br/api/feriados/v1/{ano}"
        feriados.append(item)

if len(feriados) > 0:

    df_feriados = spark.createDataFrame(feriados)

    df_feriados = df_feriados \
        .withColumn(
            "data_ingestao",
            from_utc_timestamp(
                current_timestamp(),
                "America/Sao_Paulo"
            )
        ) \
        .withColumn(
            "fonte",
            lit("brasil_api")
        )

    df_feriados.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable("bronze.feriados")

    print("Tabela bronze.feriados atualizada com sucesso")

else:
    print("Nenhum novo ano para carregar")