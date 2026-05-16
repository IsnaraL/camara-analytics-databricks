# Databricks notebook source
import requests
import json
import uuid
import time
from pyspark.sql.functions import lit, current_timestamp, col

# COMMAND ----------

# DBTITLE 1,obter_dados_paginados
def obter_dados_paginados(url):
    results = []

    while url:
        response = requests.get(url)
        response.raise_for_status()

        res = response.json()
        results.extend(res.get("dados", []))

        next_link = [
            link.get("href")
            for link in res.get("links", [])
            if link.get("rel") == "next"
        ]

        url = next_link[0] if next_link else None

    return results

# COMMAND ----------

def obter_dado_unico(url):

    headers = {
        "Accept": "application/json"
    }
        
    response = requests.get(url)
    response.raise_for_status()

    res = response.json()

    return res.get("dados", {})

# COMMAND ----------

def normalizar_json(item):
    novo = {}

    for chave, valor in item.items():
        if isinstance(valor, (dict, list)):
            novo[chave] = json.dumps(valor, ensure_ascii=False)
        elif valor is None:
            novo[chave] = ""
        else:
            novo[chave] = str(valor)

    return novo

# COMMAND ----------

def validar_dependencia(api):
    if api["depende_de"] is None:
        return

    tabela_origem = api["tabela_origem"]
    chave_origem = api["chave_origem"]

    if not spark.catalog.tableExists(tabela_origem):
        raise Exception(f"Tabela de origem não existe: {tabela_origem}")

    df_origem = spark.table(tabela_origem)

    if chave_origem not in df_origem.columns:
        raise Exception(
            f"Chave de origem '{chave_origem}' não existe na tabela {tabela_origem}"
        )

    qtd_registros = df_origem.filter(col(chave_origem).isNotNull()).count()

    if qtd_registros == 0:
        raise Exception(
            f"A tabela {tabela_origem} não possui valores válidos na chave '{chave_origem}'"
        )

    print(f"Dependência validada: {tabela_origem}")
    print(f"Chave validada: {chave_origem}")
    print(f"Registros disponíveis: {qtd_registros}")


# COMMAND ----------

def salvar_bronze(dados, api):
    if not dados:
        print(f"Nenhum dado encontrado para salvar em {api['tabela_destino']}")
        return 0

    dados_normalizados = []

    for item in dados:
        dados_normalizados.append(normalizar_json(item))

    df = spark.createDataFrame(dados_normalizados)

    df = df \
        .withColumn("data_ingestao", current_timestamp()) \
        .withColumn("fonte", lit(api["fonte"])) \
        .withColumn("codigo_auditoria", lit(api["codigo_auditoria"]))

    df.write \
        .format("delta") \
        .mode("append") \
        .option("mergeSchema", "true") \
        .saveAsTable(api["tabela_destino"])

    qtd = len(dados_normalizados)

    print(f"Tabela carregada: {api['tabela_destino']}")
    print(f"Registros carregados: {qtd}")

    return qtd

# COMMAND ----------

def montar_url(api, valor_chave):
    return api["url"].format(
        **{
            api["chave_origem"]: str(valor_chave)
        }
    )

# COMMAND ----------

def executar_ingestao(api):

    print(f"Iniciando ingestão: {api['nome']}")

    validar_dependencia(api)

    dados_finais = []

    tempo_inicio = time.time()
    tempo_limite_minutos = api.get("tempo_limite_minutos", 30)
    tempo_limite_segundos = tempo_limite_minutos * 60

    if api["depende_de"] is None:

        dados = obter_dados_paginados(api["url"])

        for item in dados:
            item["api_fonte"] = api["url"]
            dados_finais.append(item)

    else:

        df_origem = spark.table(api["tabela_origem"])

        registros = df_origem \
            .select(api["chave_origem"]) \
            .dropna() \
            .dropDuplicates() \
            .collect()

        qtd_total = len(registros)

        for indice, row in enumerate(registros, start=1):

            tempo_decorrido = time.time() - tempo_inicio

            if tempo_decorrido > tempo_limite_segundos:

                print(
                    f"Tempo limite atingido em {api['nome']}. "
                    f"Registros processados: {indice - 1} / {qtd_total}"
                )

                break

            valor_chave = row[api["chave_origem"]]

            url = montar_url(api, valor_chave)

            try:

                dado = obter_dado_unico(url)

                if isinstance(dado, list):

                    for item in dado:

                        item["id_origem"] = valor_chave
                        item["api_fonte"] = url

                        dados_finais.append(item)

                elif isinstance(dado, dict):

                    dado["id_origem"] = valor_chave
                    dado["api_fonte"] = url

                    dados_finais.append(dado)

                print(f"{api['nome']}: {indice} / {qtd_total}")

                time.sleep(0.5)

            except Exception as e:

                print(f"Erro em {api['nome']} - {url}: {e}")

    qtd_carregada = salvar_bronze(dados_finais, api)

    print(f"Finalizando ingestão: {api['nome']}")
    print(f"Registros salvos: {qtd_carregada}")

    return qtd_carregada