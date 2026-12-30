import os
from pathlib import Path
from dotenv import load_dotenv


# ---------------------------------
# DIRETÓRIOS DO PROJETO
# ---------------------------------

# Localiza o .env na raiz do projeto
RAIZ_PROJETO = Path(__file__).resolve().parent.parent

PASTA_DADOS = RAIZ_PROJETO / "dados"
PASTA_RELATORIOS = RAIZ_PROJETO / "relatorios"

ARQUIVO_HISTORICO = PASTA_DADOS / "historico_consumo.csv"



# ---------------------------------
# CARREGAMENTO DO .ENV
# ---------------------------------

load_dotenv(RAIZ_PROJETO / ".env")



# ---------------------------------
# URL E API SGMAN
# ---------------------------------

url = os.getenv("URL")

API = os.getenv("SGMAN_API_TOKEN")




# ---------------------------------
# PERÍODO DE CONSULTA
# ---------------------------------

DATA_INICIO = os.getenv("DATA_INICIO")
DATA_FIM = os.getenv("DATA_FIM")



# ---------------------------------
# VALIDAÇÕES
# ---------------------------------

if not url:
    raise ValueError("URL da API SGMAN não configurada no .env")

if not API:
    raise ValueError("Token SGMAN não configurado no .env")

# As datas são opcionais.
# Quando não informadas, o main.py calcula a competência anterior.

if bool(DATA_INICIO) != bool(DATA_FIM):
    raise ValueError(
        "Informe DATA_INICIO e DATA_FIM juntas ou deixe ambas vazias."
    )



# ---------------------------------
# CÓDIGOS DOS MATERIAIS
# ---------------------------------

CODIGO_ADITIVO = os.getenv("CODIGO_ADITIVO")
CODIGO_MOTOR = os.getenv("CODIGO_MOTOR")
CODIGO_ATF = os.getenv("CODIGO_ATF")
CODIGO_668 = os.getenv("CODIGO_668")
CODIGO_HIDRAULICO = os.getenv("CODIGO_HIDRAULICO")
CODIGO_85W140 = os.getenv("CODIGO_85W140")
CODIGO_85W90 = os.getenv("CODIGO_85W90")
CODIGO_GRAXA= os.getenv("CODIGO_GRAXA")
LOCAIS = [
    local.strip()
    for local in os.getenv("LOCAIS", "").split(",")
    if local.strip()
]


# ---------------------------------
# COMPATIBILIDADE E ORGANIZAÇÃO
# ---------------------------------

PASTA_DADOS.mkdir(parents=True, exist_ok=True)
PASTA_RELATORIOS.mkdir(parents=True, exist_ok=True)
