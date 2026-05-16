# Databricks notebook source
# DBTITLE 1,Importando requests e funções
import uuid
from pyspark.sql.functions import current_timestamp,expr
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, LongType, DoubleType

# COMMAND ----------

# DBTITLE 1,Funções utilitárias
def gerar_codigo_auditoria(camada, tipo_execucao):
    return f"{camada}{tipo_execucao}-{uuid.uuid4()}"


def obter_contexto_execucao():
    contexto = dbutils.notebook.entry_point.getDbutils().notebook().getContext()

    try:
        usuario = contexto.userName().get()
    except:
        usuario = "desconhecido"

    try:
        tags = contexto.tags().get()
        job_id = tags.get("jobId") if tags.contains("jobId") else None
        run_id = tags.get("runId") if tags.contains("runId") else None
    except:
        job_id = None
        run_id = None

    if job_id:
        tipo_execucao = "job"
        tipo_codigo = "J"
    else:
        tipo_execucao = "manual"
        tipo_codigo = "M"

    return usuario, tipo_execucao, tipo_codigo, job_id, run_id

# COMMAND ----------

# DBTITLE 1,Função para capturar metadados do caminho do notebook
def obter_info_notebook():
    contexto = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    
    try:
        caminho = contexto.notebookPath().get()
        partes = caminho.split("/")
        
        nome_notebook = partes[-1]
        camada = partes[-2] 
    
    except:
        caminho = None
        nome_notebook = "desconhecido"
        camada = "desconhecido"
    
    return caminho, nome_notebook, camada

# COMMAND ----------

# DBTITLE 1,Criação da tabela
def criar_tabela_auditoria():
    spark.sql("CREATE DATABASE IF NOT EXISTS auditoria")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS auditoria.execucoes 
        (
            codigo_auditoria STRING,
            camada STRING,
            tipo_execucao STRING,
            nome_processo STRING,
            nome_tabela STRING,
            status STRING,
            data_inicio TIMESTAMP,
            data_fim TIMESTAMP,
            duracao_segundos BIGINT,
            duracao_minutos DOUBLE,
            executado_por STRING,
            job_id STRING,
            run_id STRING,
            mensagem STRING
        )
        USING DELTA
    """)

# COMMAND ----------

# DBTITLE 1,Execução iniciar auditoria e registrar
def iniciar_auditoria(nome_tabela):
    usuario, tipo_execucao, tipo_codigo, job_id, run_id = obter_contexto_execucao()
    caminho, nome_processo, camada = obter_info_notebook()

    camada_codigo = camada[0].upper() if camada else "U"
    codigo_auditoria = gerar_codigo_auditoria(camada_codigo, tipo_codigo)

    schema = StructType([
        StructField("codigo_auditoria", StringType(), True),
        StructField("camada", StringType(), True),
        StructField("tipo_execucao", StringType(), True),
        StructField("nome_processo", StringType(), True),
        StructField("nome_tabela", StringType(), True),
        StructField("status", StringType(), True),
        StructField("data_inicio", TimestampType(), True),
        StructField("data_fim", TimestampType(), True),
        StructField("duracao_segundos", LongType(), True),
        StructField("duracao_minutos", DoubleType(), True),
        StructField("executado_por", StringType(), True),
        StructField("job_id", StringType(), True),
        StructField("run_id", StringType(), True),
        StructField("mensagem", StringType(), True)
    ])

    dados = [(
        codigo_auditoria,
        camada,
        tipo_execucao,
        nome_processo,
        nome_tabela,
        "INICIADO",
        None,
        None,
        None,
        None,
        usuario,
        str(job_id) if job_id else None,
        str(run_id) if run_id else None,
        None
    )]

    df = spark.createDataFrame(dados, schema)

    df.withColumn(
        "data_inicio",current_timestamp()) \
    .write.format("delta") \
    .mode("append") \
    .saveAsTable("auditoria.execucoes")

    return codigo_auditoria

# COMMAND ----------

# DBTITLE 1,Função para finalizar execução e atualizar auditoria
def finalizar_execucao(codigo_auditoria, status, mensagem=None):

    try:

        if mensagem:
            mensagem = str(mensagem).replace("'", "''")
            mensagem_sql = f"'{mensagem}'"
        else:
            mensagem_sql = "NULL"

        spark.sql(f"""
            UPDATE auditoria.execucoes
            SET 
                status = '{status}',
                data_fim = current_timestamp(),
                duracao_segundos = unix_timestamp(current_timestamp()) - unix_timestamp(data_inicio),
                duracao_minutos = ROUND(
                    (
                        unix_timestamp(current_timestamp())
                        - unix_timestamp(data_inicio)
                    ) / 60,
                    2
                ),
                mensagem = {mensagem_sql}

            WHERE codigo_auditoria = '{codigo_auditoria}'
        """)

    except Exception as e:
        print(f"Erro ao finalizar auditoria: {e}")