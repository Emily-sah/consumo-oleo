import os
import requests
import json
import pandas as pd
import numpy as np
from IPython.display import display

from prefect import flow, task
from prefect.logging import get_run_logger

from src.config import url, API, DATA_INICIO, DATA_FIM, CODIGO_GRAXA, LOCAIS


data_inicio = DATA_INICIO
data_fim = DATA_FIM

# --------------------------------------------------
# TASK 1 - CONSULTAR API SGMAN
# --------------------------------------------------


@task(
    name="Consulta graxa",
    retries=3,
    retry_delay_seconds=60
)

def consultar_graxa(data_inicio, data_fim):

    logger = get_run_logger()

    logger.info("Iniciando consulta de graxa")
    
    if not API:
        raise ValueError("Token sgman não configurado.")

        
    headers = {
    "Content-Type": "application/json"
    }

    payload = {
        "token": API,
        "data_inicio":data_inicio,
        "data_fim": data_fim,
        "cod_interno": CODIGO_GRAXA,
        "estoque": "",
        "regiao": "",
        #"local": "",
        "tag": "",
        "agrupar": 0
    }

    resposta = requests.post(
        url=url,
        headers=headers,
        json=payload,
        timeout=60
    )


    resposta.raise_for_status()


    dados = resposta.json()

    df = pd.DataFrame(dados)

    logger.info(f"Consulta graxa concluida: {len(df)} registros")

    return df

# --------------------------------------------------
# TASK 2 - TRANSFORMAR DADOS
# --------------------------------------------------

@task(name="Tratar dados graxa")

def tratar_graxa(df):

    logger = get_run_logger()
    
    logger.info("Iniciando tratamento do graxa")

    df = df.copy()

    # verifica se a API retornou dados
    if df.empty:
        logger.warning("Nenhum consumo encontrado para graxa")

        return pd.DataFrame(
            columns=["Quantidade", "Local"]
        )

    # Verifica se a coluna Quantidade existe
    if "Quantidade" not in df.columns:
        logger.warning("Coluna Quantidade não encontrada na API")

        return pd.DataFrame(
            columns=["Quantidade", "Local"]
        )

    df['Quantidade'] = pd.to_numeric(df['Quantidade'], errors="coerce").astype("float64")

    df = df[df["Local"].isin(LOCAIS)].copy()

    logger.info(f"Registros após filtro: {len(df)}")

    return df


# --------------------------------------------------
# TASK 3 - CALCULAR CONSUMO
# --------------------------------------------------


@task(name="Calcular consumo graxa")

def calcular_graxa(df):

    logger = get_run_logger()
        
    total = df["Quantidade"].sum()

    logger.info(f"Consumo total graxa: {total}")

    return total


# --------------------------------------------------
# FLOW PRINCIPAL DE GRAXA
# --------------------------------------------------


@flow(name="Pipeline consumo de graxa")

def pipeline_graxa(data_inicio, data_fim):

    df = consultar_graxa(
        data_inicio,
        data_fim
    )

    df_tratado = tratar_graxa(df)

    total = calcular_graxa(df_tratado)

    return {
        "dataframe": df_tratado,
        "total": total
    }


# --------------------------------------------------
# EXECUÇÃO
# --------------------------------------------------


if __name__ == "__main__":

    resultado = pipeline_graxa(
        data_inicio,
        data_fim
    )

    graxa = resultado["dataframe"]

    soma_graxa = resultado["total"]

    print("Total de graxa", soma_graxa)

    display(graxa.head(20))
