import time
import threading
import requests
import uuid
from flask import Flask, request, jsonify

app = Flask(__name__)

def processar_pagamento_fake(url_callback, payload_webhook):
    """Simula o tempo de processamento bancário"""
    time.sleep(5) # Espera 5 segundos
    try:
        print(f"[Sistema Externo] Enviando Webhook para {url_callback}")
        requests.post(url_callback, json=payload_webhook)
    except Exception as e:
        print(f"Falha no webhook: {e}")

@app.route('/api/pagamentos', methods=['POST'])
def criar_transacao():
    data = request.json
    valor = data.get('valor')
    cliente = data.get('cliente')
    callback = data.get('callback_url')
    leilao_id = data.get('leilao_id')
    
    tx_id = str(uuid.uuid4())
    link_fake = f"https://pay.fake.com/{tx_id}"
    
    # Prepara o dado que será enviado de volta via Webhook futuramente
    webhook_data = {
        "transacao_id": tx_id,
        "status": "aprovado", # Simula sempre aprovado
        "leilao_id": leilao_id,
        "cliente": cliente,
        "valor": valor
    }
    
    # Inicia thread para não bloquear a resposta imediata
    t = threading.Thread(target=processar_pagamento_fake, args=(callback, webhook_data))
    t.start()
    
    return jsonify({"transacao_id": tx_id, "link_pagamento": link_fake}), 201

if __name__ == '__main__':
    print("Sistema Externo de Pagamento rodando na porta 5004...")
    app.run(port=5004)