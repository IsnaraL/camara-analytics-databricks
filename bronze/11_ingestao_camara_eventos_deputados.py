# Databricks notebook source
# DBTITLE 1,Importando requests e funções
import requests
from pyspark.sql.functions import current_timestamp, from_utc_timestamp, lit, expr

# COMMAND ----------

# DBTITLE 1,Carregar módulo auxiliar de ingestão Câmara
# MAGIC %run fast_track/bronze/00_funcoes_ingestao_camara

# COMMAND ----------

# DBTITLE 1,Executar módulo auxiliar de auditoria
# MAGIC %run fast_track/utils/auditoria

# COMMAND ----------

# DBTITLE 1,Configuração API Câmara Dados
api = {
    "nome": "eventos_deputados",
    "camada": "bronze",
    "url": "https://dadosabertos.camara.leg.br/api/v2/eventos/{id}/deputados",
    "tabela_origem": "bronze.eventos",
    "chave_origem": "id",
    "tabela_destino": "bronze.eventos_deputados",
    "depende_de": "eventos",
    "fonte": "api_camara",
    "codigo_auditoria": None,
    "tempo_limite_minutos": 60
}

# COMMAND ----------

# DBTITLE 1,Iniciar auditoria para tabela de deputados bronze
criar_tabela_auditoria()

codigo_auditoria = iniciar_auditoria(
    nome_tabela=api["tabela_destino"]
)

api["codigo_auditoria"] = codigo_auditoria

# COMMAND ----------

# DBTITLE 1,Executar função principal de ingestão API
executar_ingestao(api)

# COMMAND ----------

# DBTITLE 1,Finalizar auditoria e confirmar salvamento dos dados
finalizar_execucao(codigo_auditoria, "SUCESSO")
print(f"Dados salvos com sucesso na tabela {api['tabela_destino']}")