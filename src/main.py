from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from prefect import flow
from prefect.logging import get_run_logger


from src.oleo_atf import pipeline_ATF
from src.oleo_668 import pipeline_668
from src.oleo_hidraulico import pipeline_hidraulico
from src.oleo_motor import pipeline_motor
from src.oleo_85w140 import pipeline_85w140
from src.aditivo import pipeline_aditivo
from src.graxa import pipeline_graxa
from src.oleo_85w90 import pipeline_85w90

from src.grafico import gerar_grafico
from src.historico import salvar_historico

#from src.config import DATA_INICIO, DATA_FIM

# ---------------------------------
# CONFIGURAÇÃO DOS PIPELINES
# ---------------------------------

PIPELINES = {
    "15w40": pipeline_motor,
    "aditivo": pipeline_aditivo,
    "atf": pipeline_ATF,
    "668": pipeline_668,
    "85w140": pipeline_85w140,
    "aw68": pipeline_hidraulico,
    "graxa": pipeline_graxa,
    "85w90": pipeline_85w90,
}

# Materiais ainda sem pipeline implementado
MATERIAIS_PENDENTES = {
    "25w90": 0
}


# ---------------------------------
# CÁLCULO AUTOMÁTICO DA COMPETÊNCIA
# ---------------------------------

def obter_periodo_anterior():

    hoje = datetime.now(
        ZoneInfo("America/Sao_Paulo")
    ).date()

    primeiro_dia_atual = hoje.replace(day=1)

    ultimo_dia_mes_anterior = (
        primeiro_dia_atual - timedelta(days=1)
    )

    primeiro_dia_anterior = (
        ultimo_dia_mes_anterior.replace(day=1)
    )

    data_inicio = primeiro_dia_anterior.strftime("%Y-%m-%d")
    data_fim = primeiro_dia_atual.strftime("%Y-%m-%d")

    return data_inicio, data_fim

# ---------------------------------
# FLOW PRINCIPAL
# ---------------------------------

@flow(name="Controle mensal de consumo de óleos e graxas")
def controle_mensal(data_inicio=None, data_fim=None):

    logger = get_run_logger()

    # Se nenhuma data for informada, calcula automaticamente
    if data_inicio is None and data_fim is None:

        data_inicio, data_fim = obter_periodo_anterior()

    elif data_inicio is None or data_fim is None:

        raise ValueError(
            "Informe as duas datas ou deixe ambas vazias."
        )

    # Validação das datas
    inicio = date.fromisoformat(data_inicio)
    fim = date.fromisoformat(data_fim)

    if inicio >= fim:
        raise ValueError(
            "DATA_INICIO deve ser anterior à DATA_FIM."
        )

    logger.info("Iniciando controle mensal de consumo")

    logger.info(f"Data inicial: {data_inicio}")
    logger.info(f"Data final: {data_fim}")

    valores = {}

    # ---------------------------------
    # EXECUÇÃO DOS PIPELINES
    # ---------------------------------

    for material, pipeline in PIPELINES.items():

        logger.info(f"Iniciando pipeline: {material}")

        resultado = pipeline(
            data_inicio,
            data_fim
        )

        if not isinstance(resultado, dict) or "total" not in resultado:
            raise ValueError(
                f"Retorno inválido no pipeline: {material}"
            )

        total = resultado["total"]

        if total is None:
            raise ValueError(
                f"Consumo não informado no pipeline: {material}"
            )

        valores[material] = total

        logger.info(
            f"Pipeline {material} finalizado. Consumo: {total}"
        )

    # ---------------------------------
    # MATERIAIS PENDENTES
    # ---------------------------------

    valores.update(MATERIAIS_PENDENTES)

    logger.warning(
        f"Materiais sem pipeline implementado: "
        f"{list(MATERIAIS_PENDENTES.keys())}"
    )

    # ---------------------------------
    # CONSOLIDAÇÃO
    # ---------------------------------

    logger.info(f"Resultados consolidados: {valores}")


    # ---------------------------------
    # ATUALIZANDO HISTÓRICO
    # ---------------------------------

    caminho_historico = salvar_historico(valores,data_inicio,data_fim)

    logger.info(f"Historico mensal salvo: {caminho_historico}")


    # ---------------------------------
    # GERAÇÃO DO GRÁFICO
    # ---------------------------------

    caminho_grafico = gerar_grafico(valores,data_inicio,data_fim)

    logger.info("Controle mensal finalizado")

    return {
        "consumos": valores,
        "grafico": caminho_grafico,
        "historico": caminho_historico
    }


# ---------------------------------
# AGENDAMENTO PREFECT
# ---------------------------------

if __name__ == "__main__":

    resultado = controle_mensal()

    print(resultado["consumos"])
    print("Gráfico gerado: ", resultado["grafico"])
    print("Histórico atualizado: ", resultado["historico"])




    