import matplotlib
import matplotlib.pyplot as plt
from pathlib import Path
from prefect import task
from prefect.logging import get_run_logger

# Instalando fonte chinesa
from matplotlib import rcParams

from src.config import RAIZ_PROJETO

rcParams['font.sans-serif'] = ['Microsoft YaHei']
rcParams['axes.unicode_minus'] = False

# Evita problemas de interface gráfica na execução automática
matplotlib.use("Agg")


@task(name="Gerar grafico de consumo mensal")
def gerar_grafico(valores, data_inicio, data_fim):
    
    logger = get_run_logger()
    logger.info("Iniciando geração do gráfico mensal")

    nomes = ['15w40 - L',
             '50 / 50 - L',
             'FASTCAT-ATF',
             'ALLISON-668',
             '85w140 - L',
             'AW68 - L',
             'GRAXA - KG',
             '85w90 - L',
             '25w90 - L']
    
    quantidades = [
            valores["15w40"],
            valores["aditivo"],
            valores["atf"],
            valores["668"],
            valores["85w140"],
            valores["aw68"],
            valores["graxa"],
            valores["85w90"],
            valores["25w90"]
        ]
    plt.figure(figsize=(12, 6), dpi=500)

    # tira moldura preta // ax = plt.gca() -> ax.spines[:].set_visible(False)           
    plt.gca().spines[:].set_visible(False)

    # Coloca linhas acompanhando eixo y
    plt.grid(axis='y', color='gray', alpha=0.3)
    plt.gca().set_axisbelow(True)

    # Coloca linha na posição 0
    plt.axhline(0, color='gray', alpha=1, linewidth=1)

    barras = plt.bar(nomes, quantidades, color='#4EA72E', width=0.3)

    # Tamanho dos nomes
    plt.xticks(fontsize=8)

    # Apenas graxa em decimal
    labels = [f'{v:.0f}' for v in quantidades]
    labels[6] = f'{quantidades[6]:.1f}'

    # Coloca os valores em cima das barras fmt='%.1f'
    plt.bar_label(barras, labels=labels, padding=5, fontsize=8) 

    plt.suptitle('CONSUMO TOTAL (MENSAL) 總消耗(每月)')

    #plt.show()

    plt.tight_layout()

    # Diretório de saída
    pasta = RAIZ_PROJETO / "relatorios"
    pasta.mkdir(parents=True,exist_ok=True)

    caminho = pasta / f"consumo_{data_inicio}_{data_fim}.png"

    plt.savefig(
        caminho,
        bbox_inches="tight",
        dpi=300
    )

    plt.close()

    logger.info(f"Grafico salvo em: {caminho}")

    return str(caminho)