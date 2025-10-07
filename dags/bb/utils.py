import requests
import base64
from datetime import timedelta
import logging
import time

from airflow.models import Variable
from airflow.hooks.postgres_hook import PostgresHook


def get_token():
    client_id = Variable.get("bb_client_id")
    client_secret = Variable.get("bb_client_secret")
    url = Variable.get("bb_token_url")
    auth_str = f"{client_id}:{client_secret}"
    auth_b64 = base64.b64encode(auth_str.encode()).decode()

    headers = {
        "Authorization": f"Basic {auth_b64}",
        "Content-Type": "application/x-www-form-urlencoded"
    }

    data = {
        "grant_type": "client_credentials",
        "scope": "cobrancas.boletos-info cobrancas.boletos-requisicao"
    }

    response = requests.post(url, headers=headers, data=data)
    response.raise_for_status()

    if response.ok:
        logging.info("Access_token obtido com sucesso.")
    else:
        logging.error("Erro na obtenção do access_token.")
        logging.error(response.text)

    return response.json().get("access_token")


def get_todos_boletos(data_execucao):
    dias_para_retorno = int(Variable.get("bb_dias_para_retorno"))
    BASE_URL = Variable.get("bb_base_url")
    AGENCIA = Variable.get("bb_agencia_beneficiario")
    CONTA = Variable.get("bb_conta_beneficiario")
    dev_app_key = Variable.get("bb_dev_app_key")

    token = get_token()
    HEADERS = {
        "Authorization": f"Bearer {token}",
    }

    def _buscar_boletos(data_inicio, data_fim):
        PARAMS = {
            "gw-dev-app-key": dev_app_key,
            "indicadorSituacao": "B",
            "agenciaBeneficiario": AGENCIA,
            "contaBeneficiario": CONTA,
            "dataInicioRegistro": data_inicio.strftime('%d.%m.%Y'),
            "dataFimRegistro": data_fim.strftime('%d.%m.%Y')
        }

        logging.info(
            f"Buscando de {data_inicio.strftime('%d.%m.%Y')} a {data_fim.strftime('%d.%m.%Y')}")

        boletos = []
        proximo_indice = None

        while True:
            if proximo_indice:
                PARAMS["indice"] = proximo_indice
            else:
                PARAMS.pop("indice", None)

            try:
                response = requests.get(
                    BASE_URL, headers=HEADERS, params=PARAMS)
                data = response.json()

                if "erros" in data and isinstance(data["erros"], list) and data["erros"]:
                    for erro in data["erros"]:
                        codigo = erro.get("codigoRetorno")
                        mensagem = erro.get("textoMensagem")

                        if codigo == "1047":
                            logging.info(
                                "Não existem boletos a serem listados.")
                            return []
                        else:
                            logging.warning(
                                f"Erro inesperado ao buscar boletos: código {codigo} - {mensagem}")
                    return []
                else:
                    logging.info("Boletos obtidos com sucesso.")
            except Exception as e:
                logging.info(f"Exceção ao buscar boletos: {e}")
                break

            boletos += data.get("boletos", [])
            logging.info(f"Boletos obtidos até agora: {len(boletos)}")

            if data.get("indicadorContinuidade") == "S":
                proximo_indice = data.get("proximoIndice")
            else:
                break

        return boletos

    todos_boletos = []

    if dias_para_retorno <= 5:
        data_inicio = data_execucao - timedelta(days=dias_para_retorno)
        data_fim = data_execucao
        todos_boletos += _buscar_boletos(data_inicio, data_fim)
    else:
        for i in range(0, dias_para_retorno, 5):
            data_fim = data_execucao - timedelta(days=i)
            data_inicio = data_fim - timedelta(days=4)
            if data_inicio < data_execucao - timedelta(days=dias_para_retorno):
                data_inicio = data_execucao - timedelta(days=dias_para_retorno)
            todos_boletos += _buscar_boletos(data_inicio, data_fim)
            # aguarda 3 segundos entre as requisições em intervalos maiores
            time.sleep(3)

    return todos_boletos


def get_boletos_liquidados():
    hook = PostgresHook(postgres_conn_id='boletos_bb')
    conn = hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("""
        SELECT numero_boleto_bb
        FROM boletos
        WHERE estado_titulo_cobranca in ('Liquidado', 'Baixado')
        ORDER BY 1
    """)

    registros = cursor.fetchall()

    # registros vem como lista de tuplas [(123,), (456,), ...]
    boletos = [r[0] for r in registros]

    logging.info(f"{len(boletos)} boletos liquidados retornados.")
    return boletos


def formataData(data_raw):
    return f'{data_raw.split(".")[2]}-{data_raw.split(".")[1]}-{data_raw.split(".")[0]}'
    