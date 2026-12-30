# Controle Mensal de Consumo de Óleos e Graxas


## **Sobre o projeto**

Este projeto consiste em um **pipeline de ETL (Extract, Transform, Load)** desenvolvido em Python para automatizar a extração, tratamento, cálculo e o armazenamento dos dados mensais de consumo de óleos lubrificantes e graxas utilizados em operação.

O processo de ETL é dividido em três etapas:

 - Extract (Extração): obtenção dos dados de consumo por meio de uma API do [SGMAN.](https://site.sgman.com.br)
 - Transform (Transformação): limpeza, padronização, filtragem e cálculo das quantidades consumidas em cada período.
 - Load (Carga): consolidação dos resultados, armazenamento do histórico mensal em CSV e geração de gráficos para acompanhamento do consumo.

A orquestração das tarefas é realizada utilizando o [Prefect](https://www.prefect.io/), permitindo organizar, monitorar e automatizar a execução dos pipelines.

O projeto também utiliza os recursos de agendamento do Prefect, por meio de Deployments, Work Pools e Workers, permitindo automatizar a execução mensal dos pipelines. O processamento é programado para ocorrer todo dia 02 de cada mês (`cron: "0 6 2 * *"`[prefect.yaml](prefect.yaml)), garantindo a atualização periódica dos dados de consumo, a geração dos gráficos e o armazenamento do histórico mensal.

Ao final do processo, os resultados são reunidos e utilizados para gerar gráficos de consumo mensal e alimentar um histórico de consumo, permitindo acompanhar a evolução dos materiais ao longo do tempo.


## **Objetivos**

   - Automatizar a coleta de dados de consumo através da API do SGMAN.
   - Padronizar o tratamento dos dados de diferentes materiais.
   - Calcular o consumo mensal individual de cada óleo e graxa.
   - Consolidar os resultados em um único fluxo de processamento.
   - Gerar gráficos para acompanhamento do consumo mensal.
   - Armazenar o histórico de consumo mensal.
   - Facilitar o monitoramento e a identificação de falhas através do Prefect.
   - Automatizar a execução mensal através de agendamentos do Prefect.


## **Tecnologias utilizadas**

   - Python: linguagem principal do projeto.
   - Pandas: manipulação e tratamento de dados.
   - NumPy: operações numéricas.
   - Requests: comunicação com a API do SGMAN.
   - Matplotlib: geração de gráficos.
   - Prefect: orquestração e monitoramento dos pipelines.
   - Python-dotenv: gerenciamento das variáveis de ambiente.


## **Estrutura do projeto**

```text
consumo_oleo/
│
├── src/
│   ├── __init__.py
│   ├── main.py
│   ├── config.py
│   ├── grafico.py
│   ├── historico.py
│   │
│   ├── oleo_85w140.py
│   ├── oleo_85w90.py
│   ├── oleo_668.py
│   ├── oleo_motor.py
│   ├── oleo_hidraulico.py
│   ├── oleo_atf.py
│   ├── aditivo.py
│   └── graxa.py
│
├── dados/
│   └── historico_consumo.csv
│
├── relatorios/
│
├── .env
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

## **Funcionamento do projeto**

O processo é dividido em quatro etapas principais:

**1. Consulta dos dados**

Cada material possui seu próprio pipeline, responsável por consultar os registros de consumo na API do SGMAN.

**2. Tratamento e cálculo**

Os dados recebidos passam por processos de limpeza, conversão de tipos, filtragem por locais de consumo e cálculo das quantidades utilizadas no período.

Os pipelines também possuem tratamento para situações em que não existem registros de consumo no mês.

**3. Consolidação e geração do gráfico**

O arquivo main.py coordena a execução dos pipelines individuais, reúne os resultados e encaminha as quantidades para o arquivo grafico.py.

O gráfico apresenta o consumo mensal dos diferentes materiais, permitindo uma visualização consolidada dos resultados.

**4. Armazenamento do histórico**

O arquivo historico.py é responsável por armazenar os resultados consolidados de cada competência.

Os dados são registrados no arquivo dados/historico_consumo.csv, permitindo preservar os resultados de meses anteriores.

Quando uma competência já está registrada, seus valores são atualizados em vez de gerar registros duplicados.


## **Instalação**

    1. Clonar o repositório -> `git clone URL_DO_REPOSITORIO`
    2. Acessar a pasta do projeto -> `cd consumo_oleo`
    3. Criar um ambiente virtual -> `python -m venv .venv`
    4. Ativar o ambiente virtual (Windows PowerShell) -> `.\.venv\Scripts\Activate.ps1`
    5. Instalar as dependências -> `pip install -r requirements.txt`


## **Configuração**

O projeto utiliza variáveis de ambiente para armazenar as credenciais de acesso à API do SGMAN e definir o período de consulta.

Na raiz do projeto, crie um arquivo .env com base no modelo [.env.example.](.env.example)

Exemplo:

```text
// API SGMAN
SGMAN_API_TOKEN=SEU_TOKEN

// URL 
URL=https://api.sgman.com.br/spare/listar_consumo

// PERÍODO DE CONSULTA
DATA_INICIO=YYYY-MM-DD
DATA_FIM=YYYY-MM-DD
```

## **Execução**

Com as dependências instaladas e o token configurado, execute o projeto a partir da pasta principal -> `python -m src.main`

O Prefect ficará responsável por orquestrar os pipelines e registrar as informações de execução.


## **Agendamento automático com Prefect**

O projeto utiliza os recursos de agendamento do Prefect para automatizar a execução mensal dos pipelines, dispensando a necessidade de iniciar manualmente cada processamento.

A estrutura utiliza três componentes principais:

   - Deployment: registra o fluxo de execução e permite configurar sua programação.
   - Work Pool: disponibiliza a estrutura responsável por receber e organizar as execuções.
   - Worker: monitora o Work Pool, identifica as execuções programadas e inicia os processos.

**Funcionamento do agendamento**

   1. O fluxo principal é registrado como um Deployment no Prefect.
   2. O agendamento mensal é configurado no Deployment.
   3. O Worker é iniciado e conectado ao Work Pool correspondente.
   4. Quando chega o horário programado, o Worker identifica a execução pendente e submete o processo.
   5. O Prefect acompanha a execução e registra os logs, status e resultados das tarefas.

**Inicialização do Worker**

Para iniciar o Worker associado ao Work Pool do projeto, executar:

`prefect worker start --pool consumo-oleos-pool`

Após a inicialização, o Worker permanece monitorando o Work Pool e aguardando novas execuções.

**Observação:** para que os agendamentos sejam executados automaticamente, o Worker e a infraestrutura do Prefect precisam estar disponíveis. O Worker pode ser iniciado em um terminal, mas deve permanecer ativo para processar os fluxos programados.

## **Monitoramento**

O Prefect permite acompanhar:

- Status das execuções.
- Duração de cada tarefa.
- Logs de processamento.
- Tentativas de repetição em caso de falhas.
- Dependências entre os pipelines.
- Execuções programadas e histórico dos Deployments.

Um exemplo do processo de pipeline pode ser visto na figura [pipeline_prefect.](pipeline_prefect.png)

## **Resultados**

Ao finalizar o processamento, o projeto gera um gráfico com o consumo mensal dos materiais analisados,
no qual são armazenados no diretório relatorios/.

O histórico consolidado é armazenado no arquivo dados/historico_consumo.csv, permitindo acompanhar a evolução do consumo mensal e preservar os resultados das competências anteriores.

## **Melhorias futuras**

Exportar os resultados consolidados para Excel.
Desenvolver relatórios históricos.
Implementar notificações em caso de falhas.
Centralizar configurações e parâmetros dos pipelines.
Expandir o processamento para novos materiais.
Autor
Desenvolvido para automatização e acompanhamento do consumo mensal de óleos lubrificantes e graxas.
