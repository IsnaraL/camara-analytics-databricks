# Databricks notebook source
# MAGIC %md
# MAGIC ## Atlas das frentes parlamentares 
# MAGIC Mapeamento completo das frentes ativas, seus membros e a interseção com partidos e UFs para revelar bancadas 
# MAGIC temáticas. 
# MAGIC
# MAGIC Entregas esperadas 
# MAGIC - Tabela gold de frentes com membros, partido, UF e legislatura por frente 
# MAGIC - Identificação das frentes com maior diversidade partidária (índice de Herfindahl) 
# MAGIC - Deputados que participam de mais frentes — perfil e temas de interesse 
# MAGIC - Sobreposição de membros entre frentes: quem está em frentes ideologicamente opostas? 
# MAGIC - Evolução do número de frentes por tema entre legislaturas

# COMMAND ----------

# DBTITLE 1,Tabela gold de frentes com membros, partido, UF e legislatura por frente
# MAGIC %sql
# MAGIC
# MAGIC -- Relação entre frentes parlamentares e seus membros.
# MAGIC -- Exibe deputado, partido, UF e legislatura de cada frente.
# MAGIC -- Permite identificar composição política e regional das frentes.
# MAGIC -- Base principal do Atlas das Frentes Parlamentares.
# MAGIC
# MAGIC SELECT
# MAGIC     id_frente,
# MAGIC     titulo_frente,
# MAGIC     id_legislatura,
# MAGIC     id_deputado,
# MAGIC     nome_deputado,
# MAGIC     sigla_partido,
# MAGIC     sigla_uf
# MAGIC FROM gold.fato_frentes_deputados
# MAGIC ORDER BY
# MAGIC     id_frente,
# MAGIC     nome_deputado;

# COMMAND ----------

# DBTITLE 1,Identificação das frentes com maior diversidade partidária (índice de Herfindahl)
# MAGIC %sql
# MAGIC -- Calcula a diversidade partidária das frentes parlamentares.
# MAGIC -- Utiliza o índice de Herfindahl para medir concentração partidária.
# MAGIC -- Quanto menor o índice, maior a diversidade entre partidos.
# MAGIC -- Permite identificar frentes mais plurais ou concentradas politicamente.
# MAGIC
# MAGIC WITH partidos_frente AS (
# MAGIC     SELECT
# MAGIC         id_frente,
# MAGIC         titulo_frente,
# MAGIC         sigla_partido,
# MAGIC         COUNT(*) AS quantidade_partido
# MAGIC     FROM gold.fato_frentes_deputados
# MAGIC     WHERE sigla_partido IS NOT NULL
# MAGIC     GROUP BY
# MAGIC         id_frente,
# MAGIC         titulo_frente,
# MAGIC         sigla_partido
# MAGIC ),
# MAGIC
# MAGIC total_deputados AS (
# MAGIC     SELECT
# MAGIC         id_frente,
# MAGIC         COUNT(*) AS quantidade_deputados
# MAGIC     FROM gold.fato_frentes_deputados
# MAGIC     GROUP BY id_frente
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     pf.id_frente,
# MAGIC     pf.titulo_frente,
# MAGIC     ROUND(SUM(POWER(pf.quantidade_partido / td.quantidade_deputados, 2)), 4) AS indice_herfindahl -- Quanto menor o índice, maior a diversidade
# MAGIC FROM partidos_frente pf
# MAGIC INNER JOIN total_deputados td
# MAGIC ON pf.id_frente = td.id_frente
# MAGIC GROUP BY
# MAGIC     pf.id_frente,
# MAGIC     pf.titulo_frente
# MAGIC ORDER BY
# MAGIC     indice_herfindahl ASC;

# COMMAND ----------

# DBTITLE 1,Deputados que participam de mais frentes — perfil e temas de interesse 1/2
# MAGIC %sql
# MAGIC -- Identifica os deputados que participam de mais frentes parlamentares.
# MAGIC -- Exibe perfil político por partido e UF.
# MAGIC -- Permite analisar parlamentares com maior articulação temática.
# MAGIC -- Base para identificar áreas de interesse e influência política.
# MAGIC
# MAGIC SELECT
# MAGIC     id_deputado,
# MAGIC     nome_deputado,
# MAGIC     sigla_partido,
# MAGIC     sigla_uf,
# MAGIC     COUNT(DISTINCT id_frente) AS quantidade_frentes
# MAGIC FROM gold.fato_frentes_deputados
# MAGIC GROUP BY
# MAGIC     id_deputado,
# MAGIC     nome_deputado,
# MAGIC     sigla_partido,
# MAGIC     sigla_uf
# MAGIC ORDER BY
# MAGIC     quantidade_frentes DESC;

# COMMAND ----------

# DBTITLE 1,Deputados que participam de mais frentes — perfil e temas de interesse 2/2
# MAGIC %sql
# MAGIC -- Relaciona deputados aos temas das frentes parlamentares.
# MAGIC -- Permite identificar áreas de maior atuação e interesse político.
# MAGIC -- Os temas foram classificados a partir do título das frentes.
# MAGIC -- Auxilia na análise temática do perfil parlamentar.
# MAGIC
# MAGIC SELECT
# MAGIC     ffd.nome_deputado,
# MAGIC     ft.tema_frente,
# MAGIC     COUNT(DISTINCT ffd.id_frente) AS quantidade_frentes
# MAGIC FROM gold.fato_frentes_deputados ffd
# MAGIC INNER JOIN gold.vw_camara_frentes_temas ft
# MAGIC ON ffd.id_frente = ft.id_frente
# MAGIC GROUP BY
# MAGIC     ffd.nome_deputado,
# MAGIC     ft.tema_frente
# MAGIC ORDER BY
# MAGIC     nome_deputado, quantidade_frentes DESC;

# COMMAND ----------

# DBTITLE 1,Sobreposição de membros entre frentes: quem está em frentes ideologicamente opostas? 1/2
# MAGIC %sql
# MAGIC -- Mostra a quantidade de deputados que participam simultaneamente de diferentes temas.
# MAGIC -- Identifica conexões entre áreas de atuação parlamentar.
# MAGIC -- Permite analisar temas com maior interseção de parlamentares.
# MAGIC -- Resultado consolidado por combinação temática.
# MAGIC
# MAGIC WITH base AS (
# MAGIC
# MAGIC     SELECT DISTINCT
# MAGIC         ffd.id_deputado,
# MAGIC         ft.tema_frente
# MAGIC     FROM gold.fato_frentes_deputados ffd
# MAGIC     INNER JOIN gold.vw_camara_frentes_temas ft
# MAGIC     ON ffd.id_frente = ft.id_frente
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC pares AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         a.id_deputado,
# MAGIC         a.tema_frente AS tema_1,
# MAGIC         b.tema_frente AS tema_2
# MAGIC     FROM base a
# MAGIC     INNER JOIN base b
# MAGIC     ON a.id_deputado = b.id_deputado
# MAGIC     AND a.tema_frente < b.tema_frente
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     tema_1,
# MAGIC     tema_2,
# MAGIC     COUNT(DISTINCT id_deputado) AS deputados_em_comum
# MAGIC FROM pares
# MAGIC GROUP BY
# MAGIC     tema_1,
# MAGIC     tema_2
# MAGIC ORDER BY
# MAGIC     deputados_em_comum DESC;

# COMMAND ----------

# DBTITLE 1,Sobreposição de membros entre frentes: quem está em frentes ideologicamente opostas? 2/2
# MAGIC %sql
# MAGIC -- Lista deputados em temas classificados como potencialmente opostos.
# MAGIC -- Considera pares definidos pela regra analítica do projeto.
# MAGIC -- Evita combinações genéricas entre todos os temas.
# MAGIC -- Permite analisar perfil por partido e UF.
# MAGIC
# MAGIC WITH base AS (
# MAGIC
# MAGIC     SELECT DISTINCT
# MAGIC         ffd.id_deputado,
# MAGIC         ffd.nome_deputado,
# MAGIC         ffd.sigla_partido,
# MAGIC         ffd.sigla_uf,
# MAGIC         ft.tema_frente
# MAGIC     FROM gold.fato_frentes_deputados ffd
# MAGIC     INNER JOIN gold.vw_camara_frentes_temas ft
# MAGIC     ON ffd.id_frente = ft.id_frente
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC pares AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         a.id_deputado,
# MAGIC         a.nome_deputado,
# MAGIC         a.sigla_partido,
# MAGIC         a.sigla_uf,
# MAGIC         a.tema_frente AS tema_1,
# MAGIC         b.tema_frente AS tema_2
# MAGIC     FROM base a
# MAGIC     INNER JOIN base b
# MAGIC     ON a.id_deputado = b.id_deputado
# MAGIC     WHERE
# MAGIC         (
# MAGIC             a.tema_frente = 'Agropecuária'
# MAGIC             AND b.tema_frente = 'Meio Ambiente'
# MAGIC         )
# MAGIC         OR (
# MAGIC             a.tema_frente = 'Direitos Humanos'
# MAGIC             AND b.tema_frente = 'Segurança'
# MAGIC         )
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT DISTINCT
# MAGIC     id_deputado,
# MAGIC     nome_deputado,
# MAGIC     sigla_partido,
# MAGIC     sigla_uf,
# MAGIC     tema_1,
# MAGIC     tema_2
# MAGIC FROM pares
# MAGIC ORDER BY
# MAGIC     nome_deputado,
# MAGIC     tema_1,
# MAGIC     tema_2;

# COMMAND ----------

# DBTITLE 1,Evolução do número de frentes por tema entre legislaturas
# MAGIC %sql
# MAGIC -- Mostra a evolução da quantidade de frentes por tema ao longo das legislaturas.
# MAGIC -- Permite comparar crescimento ou redução de temas parlamentares.
# MAGIC -- Cada legislatura representa um período de mandato da Câmara dos Deputados.
# MAGIC -- Resultado consolidado por tema e período legislativo.
# MAGIC
# MAGIC SELECT 
# MAGIC     id_legislatura as id_legislatura,
# MAGIC     CASE
# MAGIC         WHEN id_legislatura = 54 THEN '2011-2015'
# MAGIC         WHEN id_legislatura = 55 THEN '2015-2019'
# MAGIC         WHEN id_legislatura = 56 THEN '2019-2023'
# MAGIC         WHEN id_legislatura = 57 THEN '2023-2027'
# MAGIC         ELSE CONCAT('Legislatura ', id_legislatura)
# MAGIC     END AS periodo_legislativo,
# MAGIC     tema_frente,
# MAGIC     COUNT(DISTINCT id_frente) AS quantidade_frentes
# MAGIC FROM gold.vw_camara_frentes_temas
# MAGIC GROUP BY
# MAGIC     id_legislatura,
# MAGIC     tema_frente
# MAGIC ORDER BY
# MAGIC     id_legislatura,
# MAGIC     quantidade_frentes DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calendário analítico de eventos legislativos ARRUMAR
# MAGIC Visão consolidada de todos os eventos (sessões, audiências, seminários) com presença de deputados e pauta.
# MAGIC
# MAGIC Entregas esperadas
# MAGIC - Tabela gold de eventos com dim_orgao, dim_tipo_evento, dim_data
# MAGIC - Taxa de presença por deputado e por tipo de evento ao longo do ano
# MAGIC - Comparativo de frequência antes e depois de períodos eleitorais
# MAGIC - Densidade de eventos por semana e identificação de semanas sem atividade
# MAGIC - View pública com calendário de eventos futuros já agendados

# COMMAND ----------

# DBTITLE 1,Tabela gold de eventos com dim_orgao, dim_tipo_evento, dim_data
# MAGIC %sql
# MAGIC -- Relaciona a fato de eventos com as dimensões de órgão, tipo e data.
# MAGIC -- Consolida informações analíticas dos eventos legislativos.
# MAGIC -- Permite análises temporais, organizacionais e por categoria de evento.
# MAGIC -- Base principal do calendário analítico legislativo.
# MAGIC
# MAGIC SELECT
# MAGIC     fe.id_evento,
# MAGIC     do.sigla_orgao,
# MAGIC     do.nome_orgao,
# MAGIC     dte.tipo_evento,
# MAGIC     dd.data,
# MAGIC     dd.ano,
# MAGIC     dd.mes,
# MAGIC     dd.semana_ano,
# MAGIC     fe.situacao_evento,
# MAGIC     fe.descricao_evento
# MAGIC FROM gold.fato_eventos fe
# MAGIC LEFT JOIN gold.dim_orgao do
# MAGIC     ON fe.id_orgao = do.id_orgao
# MAGIC LEFT JOIN gold.dim_tipo_evento dte
# MAGIC     ON fe.tipo_evento = dte.tipo_evento
# MAGIC LEFT JOIN gold.dim_data dd
# MAGIC     ON DATE(fe.data_hora_inicio_evento) = dd.data
# MAGIC ORDER BY
# MAGIC     dd.data DESC;

# COMMAND ----------

# DBTITLE 1,Taxa de presença por deputado e por tipo de evento ao longo do ano
# MAGIC %sql
# MAGIC -- Calcula a taxa de participação por deputado.
# MAGIC -- Agrupa a participação por tipo de evento e ano.
# MAGIC -- Compara eventos participados com total de eventos do tipo.
# MAGIC -- Mede engajamento parlamentar em atividades legislativas.
# MAGIC
# MAGIC WITH total_eventos AS (
# MAGIC     SELECT
# MAGIC         tipo_evento,
# MAGIC         YEAR(data_hora_inicio_evento) AS ano,
# MAGIC         COUNT(DISTINCT id_evento) AS total_eventos
# MAGIC     FROM gold.fato_eventos
# MAGIC     GROUP BY
# MAGIC         tipo_evento,
# MAGIC         YEAR(data_hora_inicio_evento)
# MAGIC ),
# MAGIC
# MAGIC participacoes AS (
# MAGIC     SELECT
# MAGIC         fp.id_deputado,
# MAGIC         dp.nome_deputado,
# MAGIC         fe.tipo_evento,
# MAGIC         YEAR(fe.data_hora_inicio_evento) AS ano,
# MAGIC         COUNT(DISTINCT fp.id_evento) AS eventos_participados
# MAGIC     FROM gold.fato_presencas_eventos fp
# MAGIC     INNER JOIN gold.fato_eventos fe
# MAGIC         ON fp.id_evento = fe.id_evento
# MAGIC     LEFT JOIN gold.dim_deputados dp
# MAGIC         ON fp.id_deputado = dp.id_deputado
# MAGIC     WHERE fp.presente = true
# MAGIC     GROUP BY
# MAGIC         fp.id_deputado,
# MAGIC         dp.nome_deputado,
# MAGIC         fe.tipo_evento,
# MAGIC         YEAR(fe.data_hora_inicio_evento)
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     p.id_deputado,
# MAGIC     p.nome_deputado,
# MAGIC     p.tipo_evento,
# MAGIC     p.ano,
# MAGIC     p.eventos_participados,
# MAGIC     t.total_eventos,
# MAGIC     ROUND((p.eventos_participados * 100.0) / t.total_eventos, 2) AS taxa_participacao_percentual
# MAGIC FROM participacoes p
# MAGIC LEFT JOIN total_eventos t
# MAGIC     ON p.tipo_evento = t.tipo_evento
# MAGIC     AND p.ano = t.ano
# MAGIC ORDER BY
# MAGIC     taxa_participacao_percentual DESC;

# COMMAND ----------

# DBTITLE 1,Comparativo de frequência antes e depois de períodos eleitorais
# MAGIC %sql
# MAGIC -- Compara a frequência de participação dos deputados
# MAGIC -- antes e depois do período eleitoral.
# MAGIC -- Considera outubro do ano eleitoral como marco.
# MAGIC -- Usa total e média mensal para equilibrar períodos diferentes.
# MAGIC
# MAGIC -- Observação:
# MAGIC -- A proposta inicial era comparar os 24 meses anteriores
# MAGIC -- e os 24 meses posteriores ao período eleitoral.
# MAGIC -- Porém, a base atual possui apenas dados de 2026.
# MAGIC -- Por isso, a análise foi adaptada para comparar
# MAGIC -- janeiro a setembro com outubro a dezembro do mesmo ano.
# MAGIC -- Para equilibrar os períodos, também foi calculada
# MAGIC -- a média mensal de participação antes e depois da eleição.
# MAGIC
# MAGIC WITH participacoes AS (
# MAGIC     SELECT
# MAGIC         fp.id_deputado,
# MAGIC         dp.nome_deputado,
# MAGIC         YEAR(fe.data_hora_inicio_evento) AS ano,
# MAGIC         MONTH(fe.data_hora_inicio_evento) AS mes,
# MAGIC         COUNT(DISTINCT fp.id_evento) AS eventos_participados
# MAGIC     FROM gold.fato_presencas_eventos fp
# MAGIC     INNER JOIN gold.fato_eventos fe
# MAGIC         ON fp.id_evento = fe.id_evento
# MAGIC     LEFT JOIN gold.dim_deputados dp
# MAGIC         ON fp.id_deputado = dp.id_deputado
# MAGIC     WHERE fp.presente = true
# MAGIC     GROUP BY
# MAGIC         fp.id_deputado,
# MAGIC         dp.nome_deputado,
# MAGIC         YEAR(fe.data_hora_inicio_evento),
# MAGIC         MONTH(fe.data_hora_inicio_evento)
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     id_deputado,
# MAGIC     nome_deputado,
# MAGIC     ano,
# MAGIC     SUM(CASE WHEN mes BETWEEN 1 AND 9 THEN eventos_participados ELSE 0 END) AS total_participacoes_antes_eleicao,
# MAGIC     SUM(CASE WHEN mes BETWEEN 10 AND 12 THEN eventos_participados ELSE 0 END) AS total_participacoes_depois_eleicao,
# MAGIC     ROUND( SUM(CASE WHEN mes BETWEEN 1 AND 9 THEN eventos_participados ELSE 0 END) / 9.0, 2) AS media_mensal_participacoes_antes_eleicao,
# MAGIC     ROUND(SUM(CASE WHEN mes BETWEEN 10 AND 12 THEN eventos_participados ELSE 0 END) / 3.0,2 ) AS media_mensal_participacoes_depois_eleicao,
# MAGIC     ROUND(( ( SUM(CASE WHEN mes BETWEEN 10 AND 12 THEN eventos_participados ELSE 0 END) / 3.0 )-(SUM(CASE WHEN mes BETWEEN 1 AND 9 THEN eventos_participados ELSE 0 END) / 9.0 )) * 100.0
# MAGIC         / NULLIF( SUM(CASE WHEN mes BETWEEN 1 AND 9 THEN eventos_participados ELSE 0 END) / 9.0,0), 2) AS variacao_percentual_media_mensal
# MAGIC FROM participacoes
# MAGIC GROUP BY
# MAGIC     id_deputado,
# MAGIC     nome_deputado,
# MAGIC     ano
# MAGIC ORDER BY
# MAGIC     ano,
# MAGIC     variacao_percentual_media_mensal DESC;

# COMMAND ----------

# DBTITLE 1,Densidade de eventos por semana e identificação de semanas sem atividade
# MAGIC %sql
# MAGIC -- Calcula a densidade de eventos por semana.
# MAGIC -- Identifica semanas sem atividade dentro do intervalo real da base.
# MAGIC
# MAGIC WITH limites AS (
# MAGIC     SELECT
# MAGIC         DATE_TRUNC('week', MIN(data_hora_inicio_evento)) AS primeira_semana,
# MAGIC         DATE_TRUNC('week', MAX(data_hora_inicio_evento)) AS ultima_semana
# MAGIC     FROM gold.fato_eventos
# MAGIC ),
# MAGIC
# MAGIC calendario AS (
# MAGIC     SELECT
# MAGIC         EXPLODE(SEQUENCE(primeira_semana, ultima_semana, INTERVAL 7 DAYS)) AS inicio_semana
# MAGIC     FROM limites
# MAGIC ),
# MAGIC
# MAGIC eventos_semana AS (
# MAGIC     SELECT
# MAGIC         DATE_TRUNC('week', data_hora_inicio_evento) AS inicio_semana,
# MAGIC         COUNT(DISTINCT id_evento) AS quantidade_eventos
# MAGIC     FROM gold.fato_eventos
# MAGIC     GROUP BY
# MAGIC         DATE_TRUNC('week', data_hora_inicio_evento)
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     YEAR(c.inicio_semana) AS ano,
# MAGIC     WEEKOFYEAR(c.inicio_semana) AS semana_ano,
# MAGIC     c.inicio_semana,
# MAGIC     COALESCE(e.quantidade_eventos, 0) AS quantidade_eventos_semana,
# MAGIC     CASE
# MAGIC         WHEN COALESCE(e.quantidade_eventos, 0) = 0 THEN 'Sem atividade'
# MAGIC         WHEN COALESCE(e.quantidade_eventos, 0) <= 5 THEN 'Baixa atividade'
# MAGIC         WHEN COALESCE(e.quantidade_eventos, 0) <= 20 THEN 'Média atividade'
# MAGIC         ELSE 'Alta atividade'
# MAGIC     END AS classificacao_atividade
# MAGIC FROM calendario c
# MAGIC LEFT JOIN eventos_semana e
# MAGIC     ON c.inicio_semana = e.inicio_semana
# MAGIC ORDER BY
# MAGIC     c.inicio_semana;

# COMMAND ----------

# DBTITLE 1,View pública com calendário de eventos futuros já agendados
# MAGIC %sql
# MAGIC select * from gold.vw_camara_eventos_futuros

# COMMAND ----------

# MAGIC %md
# MAGIC ## Correlação entre frentes e votações
# MAGIC
# MAGIC Entregas esperadas
# MAGIC - Verificar se deputados de uma mesma frente votam de forma mais alinhada do que seus colegas de partido.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Verificar se deputados de uma mesma frente votam de forma mais alinhada do que seus colegas de partido.
# MAGIC %sql
# MAGIC -- Analisa se deputados da mesma frente parlamentar
# MAGIC -- possuem comportamento de voto semelhante.
# MAGIC -- Permite medir alinhamento político interno
# MAGIC
# MAGIC SELECT
# MAGIC     ffd.id_frente,
# MAGIC     fr.titulo_frente,
# MAGIC     vv.id_votacao,
# MAGIC     COUNT(DISTINCT vv.id_deputado) AS deputados_votantes,
# MAGIC     COUNT(DISTINCT vv.voto_deputado) AS quantidade_tipos_voto,
# MAGIC     ROUND((1 - (COUNT(DISTINCT vv.voto_deputado) / COUNT(DISTINCT vv.id_deputado))) * 100, 2) AS indice_concordancia
# MAGIC FROM gold.fato_frentes_deputados ffd
# MAGIC INNER JOIN gold.fato_votacoes vv
# MAGIC     ON ffd.id_deputado = vv.id_deputado
# MAGIC LEFT JOIN gold.dim_frente fr
# MAGIC     ON ffd.id_frente = fr.id_frente
# MAGIC GROUP BY
# MAGIC     ffd.id_frente,
# MAGIC     fr.titulo_frente,
# MAGIC     vv.id_votacao
# MAGIC HAVING
# MAGIC     COUNT(DISTINCT vv.id_deputado) > 1
# MAGIC ORDER BY
# MAGIC     indice_concordancia DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Raio-X de gastos da CEAP por deputado FAZER
# MAGIC
# MAGIC Pipeline completo de ingestão e análise das despesas da cota parlamentar com detecção de anomalias por fornecedor e categoria.
# MAGIC
# MAGIC Entregas esperadas
# MAGIC - Ingestão incremental de /deputados/{id}/despesas com controle de paginação
# MAGIC - Tabela fato_despesas com dimensões: deputado, fornecedor, categoria, mês
# MAGIC - Score de anomalia: z-score por categoria × estado do deputado
# MAGIC - Ranking de fornecedores mais pagos com flags de CNPJ suspeito (consulta Receita)
# MAGIC - Relatório mensal automatizado com top 10 gastos por partido
# MAGIC

# COMMAND ----------

# DBTITLE 1,Ingestão incremental de /deputados/{id}/despesas com controle de paginação
# MAGIC %sql
# MAGIC -- Mostra evidência da ingestão paginada de despesas.
# MAGIC -- Cada deputado possui registros vindos do endpoint individual.
# MAGIC -- A data de ingestão e auditoria comprovam a carga.
# MAGIC -- Ajuda a validar volume, origem e rastreabilidade.
# MAGIC
# MAGIC SELECT
# MAGIC     id_origem AS id_deputado,
# MAGIC     api_fonte,
# MAGIC     COUNT(*) AS quantidade_registros,
# MAGIC     MIN(dataDocumento) AS primeira_despesa,
# MAGIC     MAX(dataDocumento) AS ultima_despesa,
# MAGIC     MIN(data_ingestao) AS primeira_ingestao,
# MAGIC     MAX(data_ingestao) AS ultima_ingestao,
# MAGIC     COUNT(DISTINCT codigo_auditoria) AS execucoes_auditoria
# MAGIC FROM bronze.despesas
# MAGIC GROUP BY
# MAGIC     id_origem,
# MAGIC     api_fonte
# MAGIC ORDER BY
# MAGIC     quantidade_registros DESC;

# COMMAND ----------

# DBTITLE 1,Tabela fato_despesas com dimensões: deputado, fornecedor, categoria, mês
# MAGIC %sql
# MAGIC -- Demonstra a modelagem dimensional das despesas parlamentares.
# MAGIC -- Relaciona a fato de despesas com deputado,
# MAGIC -- fornecedor e categoria da despesa.
# MAGIC -- Permite análises financeiras e auditoria parlamentar.
# MAGIC
# MAGIC SELECT
# MAGIC     fd.id_despesa,
# MAGIC     dp.nome_deputado,
# MAGIC     dp.sigla_partido,
# MAGIC     dp.sigla_uf,
# MAGIC     fo.nome_fornecedor,
# MAGIC     cd.tipo_despesa,
# MAGIC     fd.ano,
# MAGIC     fd.mes,
# MAGIC     fd.valor_documento,
# MAGIC     fd.valor_glosa,
# MAGIC     fd.valor_liquido
# MAGIC FROM gold.fato_despesas fd
# MAGIC LEFT JOIN gold.dim_deputados dp
# MAGIC     ON fd.id_deputado = dp.id_deputado
# MAGIC LEFT JOIN gold.dim_fornecedor fo
# MAGIC     ON fd.id_fornecedor = fo.id_fornecedor
# MAGIC LEFT JOIN gold.dim_categoria_despesa cd
# MAGIC     ON fd.id_categoria_despesa = cd.id_categoria_despesa
# MAGIC ORDER BY
# MAGIC     fd.valor_liquido DESC;

# COMMAND ----------

# DBTITLE 1,Score de anomalia: z-score por categoria × estado do deputado
# MAGIC %sql
# MAGIC -- Calcula score de anomalia das despesas parlamentares.
# MAGIC -- Compara gastos por categoria e UF do deputado.
# MAGIC -- Utiliza z-score para medir o quanto um gasto
# MAGIC -- está acima ou abaixo da média do grupo analisado.
# MAGIC
# MAGIC SELECT
# MAGIC     dp.nome_deputado,
# MAGIC     dp.sigla_uf,
# MAGIC     cd.tipo_despesa,
# MAGIC     fd.valor_liquido,
# MAGIC     ROUND(AVG(fd.valor_liquido) OVER (PARTITION BY dp.sigla_uf, cd.tipo_despesa), 2) AS media_categoria_uf,
# MAGIC     ROUND(STDDEV(fd.valor_liquido) OVER (PARTITION BY dp.sigla_uf, cd.tipo_despesa), 2) AS desvio_padrao_categoria_uf,
# MAGIC     ROUND((fd.valor_liquido - AVG(fd.valor_liquido) OVER (PARTITION BY dp.sigla_uf, cd.tipo_despesa))/NULLIF(STDDEV(fd.valor_liquido) OVER (PARTITION BY dp.sigla_uf, cd.tipo_despesa),0),2 ) AS z_score_anomalia
# MAGIC FROM gold.fato_despesas fd
# MAGIC LEFT JOIN gold.dim_deputados dp
# MAGIC     ON fd.id_deputado = dp.id_deputado
# MAGIC LEFT JOIN gold.dim_categoria_despesa cd
# MAGIC     ON fd.id_categoria_despesa = cd.id_categoria_despesa
# MAGIC ORDER BY
# MAGIC     z_score_anomalia DESC;

# COMMAND ----------

# DBTITLE 1,Ranking de fornecedores mais pagos com flags de CNPJ suspeito (consulta Receita)
# MAGIC %sql
# MAGIC -- Ranking dos fornecedores mais pagos pela CEAP.
# MAGIC -- Usa a dimensão de fornecedores para identificar o CNPJ.
# MAGIC -- A flag suspeita marca documentos inválidos ou não CNPJ.
# MAGIC -- Apoia análises de auditoria dos gastos parlamentares.
# MAGIC
# MAGIC SELECT
# MAGIC     fo.id_fornecedor,
# MAGIC     fo.nome_fornecedor,
# MAGIC     CASE
# MAGIC         WHEN fo.id_fornecedor IS NULL THEN 'SUSPEITO'
# MAGIC         WHEN LENGTH(REGEXP_REPLACE(fo.id_fornecedor, '[^0-9]', '')) <> 14 THEN 'SUSPEITO'
# MAGIC         ELSE 'OK'
# MAGIC     END AS flag_cnpj_suspeito,
# MAGIC     COUNT(DISTINCT fd.id_despesa) AS quantidade_despesas,
# MAGIC     COUNT(DISTINCT fd.id_deputado) AS quantidade_deputados,
# MAGIC     ROUND(SUM(fd.valor_liquido), 2) AS valor_total_pago
# MAGIC FROM gold.fato_despesas fd
# MAGIC LEFT JOIN gold.dim_fornecedor fo
# MAGIC     ON fd.id_fornecedor = fo.id_fornecedor
# MAGIC GROUP BY
# MAGIC     fo.id_fornecedor,
# MAGIC     fo.nome_fornecedor,
# MAGIC     CASE
# MAGIC         WHEN fo.id_fornecedor IS NULL THEN 'SUSPEITO'
# MAGIC         WHEN LENGTH(REGEXP_REPLACE(fo.id_fornecedor, '[^0-9]', '')) <> 14 THEN 'SUSPEITO'
# MAGIC         ELSE 'OK'
# MAGIC     END
# MAGIC ORDER BY
# MAGIC     valor_total_pago DESC;

# COMMAND ----------

# DBTITLE 1,Relatório mensal automatizado com top 10 gastos por partido
# MAGIC %sql
# MAGIC -- Gera relatório mensal de gastos por partido.
# MAGIC -- Soma o valor líquido das despesas parlamentares.
# MAGIC -- Ranqueia os partidos com maior gasto em cada mês.
# MAGIC -- Retorna o top 10 mensal para análise automatizada.
# MAGIC
# MAGIC WITH gastos_partido AS (
# MAGIC     SELECT
# MAGIC         dd.ano,
# MAGIC         dd.mes,
# MAGIC         dd.nome_mes,
# MAGIC         dp.sigla_partido,
# MAGIC         COUNT(DISTINCT fd.id_despesa) AS quantidade_despesas,
# MAGIC         COUNT(DISTINCT fd.id_deputado) AS quantidade_deputados,
# MAGIC         ROUND(SUM(fd.valor_liquido), 2) AS valor_total_gasto,
# MAGIC         ROUND(
# MAGIC             SUM(fd.valor_liquido)
# MAGIC             / COUNT(DISTINCT fd.id_deputado),
# MAGIC             2
# MAGIC         ) AS media_gasto_por_deputado
# MAGIC     FROM gold.fato_despesas fd
# MAGIC     LEFT JOIN gold.dim_deputados dp
# MAGIC         ON fd.id_deputado = dp.id_deputado
# MAGIC     LEFT JOIN gold.dim_data dd
# MAGIC         ON fd.data_documento = dd.data
# MAGIC     GROUP BY
# MAGIC         dd.ano,
# MAGIC         dd.mes,
# MAGIC         dd.nome_mes,
# MAGIC         dp.sigla_partido
# MAGIC ),
# MAGIC
# MAGIC ranking AS (
# MAGIC     SELECT
# MAGIC         *,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY ano, mes ORDER BY valor_total_gasto DESC) AS posicao_ranking
# MAGIC     FROM gastos_partido
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     ano,
# MAGIC     mes,
# MAGIC     nome_mes,
# MAGIC     posicao_ranking,
# MAGIC     sigla_partido,
# MAGIC     quantidade_despesas,
# MAGIC     quantidade_deputados,
# MAGIC     valor_total_gasto,
# MAGIC     media_gasto_por_deputado
# MAGIC FROM ranking
# MAGIC WHERE posicao_ranking <= 10
# MAGIC ORDER BY
# MAGIC     ano DESC,
# MAGIC     mes DESC,
# MAGIC     posicao_ranking ASC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline de auditoria de CPIs FAZER
# MAGIC
# MAGIC Rastreamento completo do ciclo de vida de CPIs: criação, eventos, convocados, relatório final e desfecho.
# MAGIC
# MAGIC Entregas esperadas
# MAGIC - Tabela específica de CPIs com timeline de eventos e membros por fase
# MAGIC - Join com proposicoes para identificar legislação derivada de cada CPI
# MAGIC - Análise de duração: CPIs que excederam prazo regimental e motivos
# MAGIC - Rede de convocados cruzada com entidades privadas (quando disponível em fontes abertas)
# MAGIC - Comparativo de produtividade: CPIs que geraram relatório vs. as que foram encerradas sem conclusão
# MAGIC
# MAGIC Observação:
# MAGIC A funcionalidade foi mapeada durante a etapa de modelagem do projeto, porém não foi implementada nesta versão devido ao tempo disponível para desenvolvimento e priorização das entregas principais.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Monitor de presença e absenteísmo parlamentar
# MAGIC Pipeline que cruza presença em eventos com votações perdidas, gerando score de engajamento por deputado.
# MAGIC
# MAGIC Entregas esperadas
# MAGIC - Desenvolver uma visão sobre junção entre eventos e votações para medir ausências em votações
# MAGIC - Score de engajamento composto: presença × votações × discursos × requerimentos
# MAGIC - Detecção de padrão de ausência: deputados que faltam mais em votações específicas
# MAGIC - Série temporal de engajamento com queda após eventos críticos (escândalos, reeleição)
# MAGIC - Relatório automático mensal para cada deputado com percentile em relação à média
# MAGIC
# MAGIC Observação:
# MAGIC A funcionalidade foi mapeada durante a etapa de modelagem do projeto, porém não foi implementada nesta versão devido ao tempo disponível para desenvolvimento e priorização das entregas principais.