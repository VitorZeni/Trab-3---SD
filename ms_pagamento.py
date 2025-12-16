import pika
import json
import requests
import threading
from flask import Flask, request, jsonify

app = Flask(__name__)

# Configurações
URL_SISTEMA_EXTERNO = "http://localhost:5004/api/pagamentos"
MY_WEBHOOK_URL = "http://localhost:5003/webhook/pagamento"

def processar_vencedor(ch, method, properties, body):
    """Consome evento de vencedor e inicia pagamento externo"""
    dados = json.loads(body)
    leilao_id = dados['ID do leilão']
    vencedor = dados['ID do vencedor do leilão']
    valor = dados['valor negociado']
    
    print(f"[MS Pagamento] Vencedor recebido: Leilão {leilao_id}, User {vencedor}")

    # 1. Solicita link ao sistema externo
    payload = {
        "valor": valor,
        "cliente": vencedor,
        "callback_url": MY_WEBHOOK_URL,
        "leilao_id": leilao_id
    }
    
    try:
        resp = requests.post(URL_SISTEMA_EXTERNO, json=payload)
        if resp.status_code == 201:
            dados_pgto = resp.json()
            link = dados_pgto['link_pagamento']
            
            # 2. Publica evento link_pagamento para o Gateway notificar via SSE
            evento_link = {
                "ID do leilão": leilao_id,
                "ID do usuário": vencedor,
                "link": link,
                "msg": "Pagamento pendente"
            }
            
            connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
            channel = connection.channel()
            channel.queue_declare(queue='link_pagamento')
            channel.basic_publish(exchange='', routing_key='link_pagamento', body=json.dumps(evento_link))
            connection.close()
            print(f"[MS Pagamento] Link gerado e publicado: {link}")
            
    except Exception as e:
        print(f"Erro ao contatar sistema externo: {e}")

def rabbitmq_listener():
    connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
    channel = connection.channel()
    channel.queue_declare(queue='leilao_vencedor')
    channel.basic_consume(queue='leilao_vencedor', on_message_callback=processar_vencedor, auto_ack=True)
    print("MS Pagamento ouvindo 'leilao_vencedor'...")
    channel.start_consuming()

# --- Rota Webhook (Recebe notificação do Banco/Externo) ---
@app.route('/webhook/pagamento', methods=['POST'])
def webhook_pagamento():
    data = request.json
    status = data.get('status') # 'aprovado' ou 'recusado'
    leilao_id = data.get('leilao_id')
    cliente = data.get('cliente')
    
    print(f"[Webhook] Recebido status '{status}' para Leilão {leilao_id}")
    
    # Publica status_pagamento para o Gateway
    evento_status = {
        "ID do leilão": leilao_id,
        "ID do usuário": cliente,
        "status_final": status
    }
    
    connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
    channel = connection.channel()
    channel.queue_declare(queue='status_pagamento')
    channel.basic_publish(exchange='', routing_key='status_pagamento', body=json.dumps(evento_status))
    connection.close()
    
    return jsonify({"msg": "Recebido"}), 200

if __name__ == '__main__':
    t = threading.Thread(target=rabbitmq_listener, daemon=True)
    t.start()
    print("MS Pagamento rodando na porta 5003...")
    app.run(port=5003)