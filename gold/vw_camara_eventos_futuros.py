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
            fe.situacao_evento,
            fe.descricao_evento,
            d.data_formatada AS data_evento,
            d.nome_dia_semana AS dia_semana,
            d.nome_mes,
            d.ano,
            d.semana_ano,
            DATE_FORMAT(fe.data_hora_inicio_evento, 'HH:mm') AS horario_inicio,
            DATE_FORMAT(fe.data_hora_fim_evento, 'HH:mm') AS horario_fim,
            o.sigla_orgao,
            o.apelido_orgao,
            o.tipo_orgao,
            CASE
                WHEN d.feriado = true THEN 'Sim'
                ELSE 'Não'
            END AS feriado,
            d.nome_feriado,
            d.tipo_feriado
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