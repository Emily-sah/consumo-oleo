import os
import requests
import json
import pandas as pd
import numpy as np
from IPython.display import display

from prefect import flow, task
from prefect.logging import get_run_logger

from src.config import url, API, DATA_INICIO, DATA_FIM, CODIGO_MOTOR, LOCAIS


data_inicio = DATA_INICIO
data_fim = DATA_FIM


# --------------------------------------------------
# TASK 1 - CONSULTAR API SGMAN
# --------------------------------------------------


@task(
    name="Consulta consumo motor",
    retries=3,
    retry_delay_seconds=60
)

def consultar_motor(data_inicio, data_fim):

    logger = get_run_logger()

    logger.info("Iniciando consulta do oleo de motor")
    
    if not API:
        raise ValueError("Token sgman não configurado.")

        
    headers = {
    "Content-Type": "application/json"
    }

    payload = {
        "token": API,
        "data_inicio":data_inicio,
        "data_fim": data_fim,
        "cod_interno": CODIGO_MOTOR,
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

    logger.info(f"Consulta oleo de motor concluida: {len(df)} registros")

    return df


# --------------------------------------------------
# TASK 2 - TRANSFORMAR DADOS
# --------------------------------------------------

@task(name="Tratar dados oleo de motor")

def tratar_motor(df):

    logger = get_run_logger()
    
    logger.info("Iniciando tratamento do oleo de motor")

    df = df.copy()

    # verifica se a API retornou dados
    if df.empty:
        logger.warning("Nenhum consumo encontrado para o oleo motor")

        return pd.DataFrame(
            columns=["Quantidade", "Local"]
        )

    # Verifica se a coluna Quantidade existe
    if "Quantidade" not in df.columns:
        logger.warning("Coluna Quantidade não encontrada na API")

        return pd.DataFrame(
            columns=["Quantidade", "Local"]
        )

    df['Quantidade'] = pd.to_numeric(df['Quantidade'], errors="coerce").astype("Int64")

    df = df[df["Local"].isin(LOCAIS)].copy()

    logger.info(f"Registros após filtro: {len(df)}")

    return df


# --------------------------------------------------
# TASK 3 - CALCULAR CONSUMO
# --------------------------------------------------


@task(name="Calcular consumo oleo de motor")

def calcular_motor(df):

    logger = get_run_logger()
        
    total = df["Quantidade"].sum()

    logger.info(f"Consumo total oleo de motor: {total}")

    return total


# --------------------------------------------------
# FLOW PRINCIPAL DO OLEO DE MOTOR
# --------------------------------------------------


@flow(name="Pipeline consumo oleo de motor")

def pipeline_motor(data_inicio, data_fim):

    df = consultar_motor(
        data_inicio,
        data_fim
    )

    df_tratado = tratar_motor(df)

    total = calcular_motor(df_tratado)

    return {
        "dataframe": df_tratado,
        "total": total
    }


# --------------------------------------------------
# EXECUÇÃO
# --------------------------------------------------


if __name__ == "__main__":

    resultado = pipeline_motor(
        data_inicio,
        data_fim
    )

    motor = resultado["dataframe"]

    soma_motor = resultado["total"]

    print("Total de óleo de motor", soma_motor)

    display(motor.head(20))