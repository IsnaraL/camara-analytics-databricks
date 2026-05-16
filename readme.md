# PROJETO FAST TRACK — Engenharia de Dados com Databricks

## Visão Geral

Este projeto foi desenvolvido como parte do desafio final do programa **Upskill Tiller — Engenharia de Dados**, 
utilizando a API pública da Câmara dos Deputados como fonte principal de dados.

O objetivo da solução é construir uma plataforma analítica ponta a ponta utilizando:
- Databricks
- PySpark
- Delta Lake
- Arquitetura Medalhão (Bronze, Silver e Gold)

A solução realiza ingestão, tratamento, governança e modelagem analítica de dados legislativos, permitindo análises sobre:
- frentes parlamentares
- votações
- presença em eventos
- despesas parlamentares
- comportamento legislativo
- indicadores políticos

# Arquitetura da Solução

O projeto foi estruturado utilizando a arquitetura Medalhão recomendada no desafio.

## Bronze
- ingestão bruta da API
- persistência Delta
- dados históricos
- metadados de auditoria

## Silver
- limpeza
- padronização
- validações
- SCD Tipo 2
- deduplicação
- governança

## Gold
- dimensões
- fatos
- métricas analíticas
- views públicas
- indicadores parlamentares


# Tecnologias Utilizadas

| Tecnologia                | Finalidade                    |
|---------------------------|-------------------------------|
| Databricks                | Plataforma principal          |
| PySpark                   | Processamento distribuído     |
| Delta Lake                | Persistência e versionamento  |
| Spark SQL                 | Consultas analíticas          |
| API Câmara dos Deputados  | Fonte de dados                |
| BrasilAPI                 | Integração de feriados        |

---

# Fonte de Dados

API oficial da Câmara dos Deputados:
https://dadosabertos.camara.leg.br/swagger/api.html


Fontes utilizadas:
- deputados
- detalhes de deputados
- frentes parlamentares
- membros das frentes
- eventos legislativos
- presença em eventos
- votações
- votos
- despesas parlamentares

Também foi utilizada a BrasilAPI para ingestão de feriados nacionais.

# Estrutura do Projeto

## fast_track/bronze
- ingestão da API
- ingestão paginada
- controle incremental
- persistência Delta

## fast_track/silver
- tratamento
- validações
- SCD2
- deduplicação
- padronização

## fast_track/gold
- dimensões
- fatos
- métricas
- views
- análises analíticas

## fast_track/utils
- auditoria
- funções reutilizáveis

# Camada Bronze

A camada Bronze é responsável pela ingestão bruta dos dados da API.

Características:
- ingestão paginada
- persistência histórica
- armazenamento em Delta
- controle de auditoria
- dependência entre tabelas
- reaproveitamento de funções

Exemplo de entidades ingeridas:
- deputados
- eventos
- votações
- despesas
- frentes parlamentares

A ingestão foi desenvolvida utilizando notebooks reutilizáveis e parametrizados.

# Camada Silver

A camada Silver é responsável pelo tratamento e padronização dos dados.

Principais transformações:
- limpeza textual
- padronização de nomes
- tratamento de datas
- validações de campos obrigatórios
- validação de UF
- validação documental
- remoção de duplicidades
- geração de mensagens de validação
- marcação de registros válidos/inválidos

# SCD Tipo 2

O projeto implementa controle histórico utilizando SCD Tipo 2.

Campos utilizados:
- `data_inicio`
- `data_fim`
- `ativo`
- `hash_registro`

Objetivo:
- rastrear mudanças históricas
- manter histórico de alterações
- permitir reconstrução temporal dos dados

# Auditoria e Monitoramento

O projeto implementa um módulo centralizado de auditoria responsável pelo rastreamento de todas as execuções dos pipelines.

## Principais recursos

- geração automática de código de auditoria
- identificação da camada executada
- identificação de execução manual ou job
- captura do notebook executado
- controle de status
- cálculo de duração da execução
- rastreamento de usuário
- logs de erro
- persistência em Delta Lake

# Estrutura da Auditoria

Tabela:

auditoria.execucoes

Campos principais:
- `codigo_auditoria`
- `camada`
- `tipo_execucao`
- `nome_processo`
- `nome_tabela`
- `status`
- `data_inicio`
- `data_fim`
- `duracao_segundos`
- `duracao_minutos`
- `executado_por`
- `job_id`
- `run_id`
- `mensagem`

# Código de Auditoria

O projeto utiliza um identificador padronizado:

CAMADA + TIPO_EXECUCAO + UUID

Exemplo:
SM-e9ae98d1-6fba-488c-9650-0ca3396822c4

Onde:
- `S` → Silver
- `M` → Execução manual

# Modelagem Gold
A camada Gold consolida os dados em modelo analítico dimensional.

# Dimensões

## `gold.dim_data`

Calendário analítico contendo:
- ano
- trimestre
- mês
- semana
- dia
- nome do mês
- nome do dia
- feriados
- fim de semana

Também integra dados da BrasilAPI para identificação de feriados nacionais.

## `gold.dim_deputados`

Dimensão consolidada de deputados:
- informações parlamentares
- informações civis
- escolaridade
- nascimento
- UF
- legislatura

## `gold.dim_partidos`

Dimensão contendo os partidos parlamentares identificados na base.

## `gold.dim_frente`

Dimensão das frentes parlamentares:
- coordenadores
- legislatura
- situação da frente
- partido do coordenador


## `gold.dim_orgao`

Dimensão de órgãos legislativos:
- sigla
- nome
- apelido
- tipo do órgão

## `gold.dim_fornecedor`

Dimensão de fornecedores das despesas parlamentares.

## `gold.dim_categoria_despesa`

Dimensão de categorias da CEAP:
- tipo da despesa
- tipo do documento

## `gold.dim_tipo_evento`

Dimensão contendo os tipos de eventos legislativos.

# Fatos

## `gold.fato_despesas`

Fato de despesas parlamentares:
- deputado
- fornecedor
- categoria
- valor líquido
- glosa
- documento

## `gold.fato_votacoes`

Fato de votos parlamentares:
- votação
- deputado
- tipo de voto

## `gold.fato_frentes_deputados`

Relacionamento entre:
- deputados
- frentes parlamentares
- partidos
- UFs

## `gold.fato_eventos`

Fato consolidado de eventos legislativos:
- órgão
- tipo de evento
- situação
- datas

## `gold.fato_presencas_eventos`

Relacionamento entre:
- deputados
- eventos
- presença parlamentar

# Entregáveis Implementados

## Atlas das Frentes Parlamentares

Entregável implementado com:
- composição das frentes
- diversidade partidária
- temas parlamentares
- sobreposição ideológica
- evolução temática por legislatura

### Índice de Herfindahl

O projeto utiliza o índice de Herfindahl para medir diversidade partidária.

Quanto menor o índice:
- maior a diversidade política da frente parlamentar.

## Calendário Analítico Legislativo

Implementado com:
- integração de eventos
- dimensões temporais
- presença parlamentar
- densidade de eventos
- calendário futuro público

### View pública

gold.vw_camara_eventos_futuros

A view disponibiliza:
- eventos futuros
- órgão responsável
- dia da semana
- feriados
- horários
- informações temporais

## Correlação entre Frentes e Votações

Análise desenvolvida para verificar:
- alinhamento político
- comportamento de votação
- índice de concordância parlamentar

## Raio-X da CEAP

Implementado com:
- ingestão incremental
- modelagem dimensional
- score de anomalia
- ranking de fornecedores
- top gastos por partido

# Detecção de Anomalias

O projeto implementa detecção de anomalias utilizando z-score.

Objetivo:
- identificar gastos fora do padrão
- comparar deputados por UF e categoria
- apoiar análises de auditoria parlamentar

# Views Analíticas

## `gold.vw_camara_eventos_futuros`

View pública contendo:
- eventos futuros
- órgãos legislativos
- calendário analítico
- classificação temporal

# Relacionamento Entre Entidades

| Entidade Principal    | Relacionamentos                                       |
|-----------------------|-------------------------------------------------------|
| Deputados             | despesas, votações, eventos, frentes parlamentares    |
| Eventos               | órgãos, presença parlamentar, calendário analítico    |
| Frentes               | deputados, partidos, temas parlamentares              |

# Resiliência e Recuperação

A solução possui:
- auditoria de execução
- controle incremental
- controle de dependências
- persistência histórica
- logs de execução
- reprocessamento por pipeline

# Limitações e Itens Não Implementados

Algumas funcionalidades previstas no desafio foram apenas modeladas conceitualmente e não implementadas nesta versão devido ao tempo disponível e priorização das entregas principais.

Exemplos:
- Pipeline de auditoria de CPIs
- Monitor completo de absenteísmo parlamentar
- Streaming de votações
- CDC completo de proposições legislativas

# Conclusão

O projeto implementa uma plataforma analítica parlamentar utilizando Databricks e arquitetura Medalhão, consolidando dados legislativos em um modelo dimensional voltado para análises políticas, parlamentares e financeiras.

A solução contempla:
- ingestão incremental
- tratamento de dados
- governança
- auditoria
- SCD Tipo 2
- modelagem dimensional
- métricas analíticas
- detecção de anomalias
- views públicas

Além disso, o projeto foi estruturado considerando:
- escalabilidade
- manutenção futura
- reaproveitamento de código
- rastreabilidade
- boas práticas de engenharia de dados.

