from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import Variable

from datetime import datetime, date
from decimal import Decimal
import logging
import requests
import json

from bb.utils import get_todos_boletos, formataData

default_args = {
    'start_date': datetime(2025, 4, 11),
    'catchup': False
}

def build_insert_sql(**context):
    # Obtem boletos e gera SQL
    boletos = get_todos_boletos(context['execution_date'])
    sql_statements = []

    for b in boletos:
        dataRegistroFormatada = formataData(b.get("dataRegistro"))
        dataVencimentoFormatada = formataData(b.get("dataVencimento"))
        dataMovimentoFormatada = formataData(b.get("dataMovimento"))
        dataCreditoFormatada = formataData(b.get("dataCredito"))

        sql = f"""
        INSERT INTO boletos (
            numero_boleto_bb, data_registro, data_vencimento, valor_original,
            carteira_convenio, variacao_carteira_convenio, codigo_estado_titulo_cobranca,
            estado_titulo_cobranca, contrato, data_movimento, data_credito,
            valor_atual, valor_pago
        ) VALUES (
            '{b.get("numeroBoletoBB")}',
            '{dataRegistroFormatada}',
            '{dataVencimentoFormatada}',
            {b.get("valorOriginal", 0)},
            {b.get("carteiraConvenio", 0)},
            {b.get("variacaoCarteiraConvenio", 0)},
            {b.get("codigoEstadoTituloCobranca", 0)},
            '{b.get("estadoTituloCobranca")}',
            {b.get("contrato", 0)},
            '{dataMovimentoFormatada}',
            '{dataCreditoFormatada}',
            {b.get("valorAtual", 0)},
            {b.get("valorPago", 0)}
        )
        ON CONFLICT (numero_boleto_bb) DO UPDATE SET
            data_registro = EXCLUDED.data_registro,
            data_vencimento = EXCLUDED.data_vencimento,
            valor_original = EXCLUDED.valor_original,
            carteira_convenio = EXCLUDED.carteira_convenio,
            variacao_carteira_convenio = EXCLUDED.variacao_carteira_convenio,
            codigo_estado_titulo_cobranca = EXCLUDED.codigo_estado_titulo_cobranca,
            estado_titulo_cobranca = EXCLUDED.estado_titulo_cobranca,
            contrato = EXCLUDED.contrato,
            data_movimento = EXCLUDED.data_movimento,
            data_credito = EXCLUDED.data_credito,
            valor_atual = EXCLUDED.valor_atual,
            valor_pago = EXCLUDED.valor_pago;
        """
        sql_statements.append(sql.strip())

    logging.info(f"{len(boletos)} boletos processados.")
    return "\n".join(sql_statements)

def envia_post_boletos(**context):
    hook = PostgresHook(postgres_conn_id='boletos_bb')
    conn = hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("""
        SELECT numero_boleto_bb, data_movimento, data_credito, contrato, valor_pago
        FROM boletos
        WHERE estado_titulo_cobranca = 'Liquidado'
        ORDER BY 1
    """)

    colnames = [desc[0] for desc in cursor.description]
    registros = cursor.fetchall()
    logging.info(f"{len(registros)} boletos retornados.")

    def convert(value):
        if isinstance(value, date):
            return value.isoformat()
        elif isinstance(value, Decimal):
            return float(value)
        return value

    lista_boletos = [dict(zip(colnames, [convert(v) for v in row])) for row in registros]

    endpoints_baixa = Variable.get("endpoints_baixa")
    endpoints = json.loads(endpoints_baixa)

    for endpoint in endpoints:
        url = endpoint["url"]
        token = endpoint.get("X-CRON-KEY")
        headers = {
            "Content-Type": "application/json"
        }
        if token:
            headers["X-CRON-KEY"] = f"{token}"
        response = requests.post(url, json=lista_boletos, headers=headers)
        response.raise_for_status()
        logging.info(f"Endpoint: {url} - POST enviado com sucesso ({response.status_code}).")
        logging.info(f"{response.text}")


def atualiza_tabela_boletos(**kwargs):
    sql = kwargs['ti'].xcom_pull(task_ids='obtem_boletos_api')
    if not sql or not sql.strip():
        logging.info("SQL vazio. Nenhuma atualização será feita.")
        return

    hook = PostgresHook(postgres_conn_id='boletos_bb')
    hook.run(sql)
    logging.info("SQL executado com sucesso.")



dag = DAG(
    dag_id='processa_boletos_bb',
    default_args=default_args,
    schedule_interval=None,
    description='Cria tabela e insere/atualiza boletos do BB',
    tags=['postgres', 'boletos', 'bb'],
)

cria_tabela_boletos = PostgresOperator(
    task_id='cria_tabela_boletos',
    postgres_conn_id='boletos_bb',
    sql="""
        CREATE TABLE IF NOT EXISTS boletos (
            numero_boleto_bb VARCHAR(50) PRIMARY KEY,
            data_registro DATE,
            data_vencimento DATE,
            valor_original NUMERIC,
            carteira_convenio INTEGER,
            variacao_carteira_convenio INTEGER,
            codigo_estado_titulo_cobranca INTEGER,
            estado_titulo_cobranca VARCHAR(50),
            contrato BIGINT,
            data_movimento DATE,
            data_credito DATE,
            valor_atual NUMERIC,
            valor_pago NUMERIC
        );
    """,
    dag=dag
)

gerar_sql_atualizacao = PythonOperator(
    task_id='obtem_boletos_api',
    python_callable=build_insert_sql,
    dag=dag
)

atualiza_tabela_boletos = PythonOperator(
    task_id='atualiza_tabela_boletos',
    python_callable=atualiza_tabela_boletos,
    provide_context=True,
    dag=dag
)

task_envio = PythonOperator(
    task_id='envia_post_boletos',
    python_callable=envia_post_boletos,
    dag=dag
)


cria_tabela_boletos >> gerar_sql_atualizacao >> atualiza_tabela_boletos >>  task_envio
