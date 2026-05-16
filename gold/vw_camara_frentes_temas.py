# Databricks notebook source
# DBTITLE 1,Criar fato
nome_view = "gold.vw_camara_eventos_futuros"

try:

    spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

    spark.sql(f"""

        CREATE OR REPLACE VIEW {nome_view} AS

        SELECT
            fe.id_evento,
            fe.tipo_evento,
            fe.descricao_evento,
            fe.situacao_evento,
            fe.data_hora_inicio_evento,
            fe.data_hora_fim_evento,
            o.id_orgao,
            o.sigla_orgao,
            o.nome_orgao,
            o.apelido_orgao,
            o.tipo_orgao,
            d.data AS data_evento,
            d.data_formatada,
            d.ano,
            d.trimestre,
            d.mes,
            d.nome_mes,
            d.mes_ano,
            d.semana_ano,
            d.dia,
            d.nome_dia_semana
        FROM gold.fato_eventos fe
        LEFT JOIN gold.dim_orgao o
        ON fe.id_orgao = o.id_orgao
        LEFT JOIN gold.dim_data d
        ON DATE(fe.data_hora_inicio_evento) = d.data
        WHERE fe.data_hora_inicio_evento >= CURRENT_TIMESTAMP()
    """)

    print(f"SUCESSO - View criada/atualizada: {nome_view}")

except Exception as e:

    print(f"ERRO - Falha ao criar a view: {nome_view}")
    print(str(e))

    raise