# DAG de Obtenção de Boletos - Banco do Brasil

Este repositório contém uma DAG do Apache Airflow responsável por obter boletos bancários do Banco do Brasil.

## Autoria

**Rogério Lima**
Analista de TI

---

## Visão Geral da DAG

### `processa_boletos_bb`

Realiza o processamento completo dos boletos do Banco do Brasil:

1. **Criação da Tabela**Cria a tabela `boletos` no banco de dados PostgreSQL caso ainda não exista.
2. **Coleta de Boletos**Obtém os boletos da API do Banco do Brasil com a função `get_todos_boletos`.
3. **Atualização da Tabela**Insere ou atualiza os boletos na tabela `boletos`, utilizando `ON CONFLICT` para evitar duplicações.
4. **Envio de Boletos Liquidados**
   Consulta os boletos com `estado_titulo_cobranca = 'Liquidado'` e os envia via `POST` para os endpoints definidos na variável do Airflow `endpoints_baixa`.

---

## Requisitos

- Astro cli
- Apache Airflow (2.x ou superior)
- Conexão PostgreSQL configurada com o ID `boletos_bb`
- Variável `endpoints_baixa` definida no Airflow (com os endpoints de recebimento de boletos liquidados)

---

## Agendamento

- A DAG `processa_boletos_bb` está configurada para execução manual (`schedule_interval=None`), podendo ser acionada conforme necessário.


## Como utilizar:

- Copiar airflow_settings.yaml.sample para airflow_settings.yaml
- Preencher as variáveis de que estão vazias com dados obtidos no BB Developers e numeros de conta e agência
- Indicar a url onde será feito post com a lista de boletos, no sample vem "https://127.0.0.1/boletos", podendo ser uma lista
- Executar:
```bash
astro dev start
```
- Acessar "https://localhost:8080/" com usuário admin e senha admin.
