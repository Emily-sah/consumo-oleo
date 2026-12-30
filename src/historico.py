# Armazenando os resultados mensais

import pandas as pd

from datetime import datetime
from pathlib import Path

from prefect import task
from prefect.logging import get_run_logger

from src.config import ARQUIVO_HISTORICO, PASTA_DADOS

# ---------------------------------
# MATERIAIS DO PROJETO
# ---------------------------------

MATERIAIS = [
    "15w40",
    "aditivo",
    "atf",
    "668",
    "85w140",
    "aw68",
    "graxa",
    "85w90",
    "25w90"
]

# ---------------------------------
# TASK - SALVAR HISTÓRICO
# ---------------------------------

@task(name="Salvar historico mensal de consumo")
def salvar_historico(valores, data_inicio, data_fim):

    logger = get_run_logger()
    logger.info("Iniciando atualização do historico mensal")

    # Identifica as compentencias
    inicio = datetime.strptime(data_inicio,"%Y-%m-%d") # convertendo para datetime
    fim = datetime.strptime(data_fim,"%Y-%m-%d")       # convertendo para datetime

    if inicio > fim:
        raise ValueError("Data inicial maior que data final")

    competencia = inicio.strftime("%Y-%m") # convertendo para str

    # Verifica se todos os materiais possuem resultado
    materiais_ausentes = [
        material for material in MATERIAIS
        if material not in valores
    ]

    if materiais_ausentes:
        raise ValueError(f"Materiais sem resultado: {materiais_ausentes}")

    # Cria diretório caso não exista
    PASTA_DADOS.mkdir(parents=True, exist_ok=True)

    # Monta os novos registros
    novos_registros = []

    for material in MATERIAIS:

        novos_registros.append({
            "Competencia": competencia,
            "Data_Inicio": data_inicio,
            "Data_Fim": data_fim,
            "Material": material,
            "Consumo": float(valores[material]),
            "Data_Processamento": datetime.now().astimezone().isoformat()
        })

    df_novo = pd.DataFrame(novos_registros)

    # Verifica se o histórico já existe
    if Path(ARQUIVO_HISTORICO).exists():

        df_historico = pd.read_csv(ARQUIVO_HISTORICO)

        # Remove registros anteriores da mesma competência
        df_historico = df_historico[
            df_historico["Competencia"] != competencia
        ]

        # Reúne histórico antigo e novos resultados
        df_historico = pd.concat(
            [df_historico, df_novo],
            ignore_index=True
        )

    else:

        df_historico = df_novo

    # Ordena os registros
    df_historico = df_historico.sort_values(
        by=["Competencia", "Material"]
    )

    # Salva o histórico
    df_historico.to_csv(ARQUIVO_HISTORICO, index=False, encoding="utf-8-sig")

    logger.info(f"Histórico atualizado: competência {competencia}")

    logger.info(f"Arquivo salvo em: {ARQUIVO_HISTORICO}")

    return str(ARQUIVO_HISTORICO)




