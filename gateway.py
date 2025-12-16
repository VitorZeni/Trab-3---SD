import json
import threading
import queue
import pika
import requests
from flask import Flask, request, jsonify, Response, stream_with_context

app = Flask(__name__)

# Configurações dos Microsserviços
URL_MS_LEILAO = "http://localhost:5001"
URL_MS_LANCE = "http://localhost:5002"

# Estruturas para SSE e Interesses
# clients = {client_id: queue.Queue()}
clients = {}
# interesses = {leilao_id: set(client_ids)}
interesses = {}
lock = threading.Lock()

def rabbitmq_consumer():
    connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
    channel = connection.channel()
    
    # Filas existentes
    channel.queue_declare(queue='lance_validado')
    channel.queue_declare(queue='leilao_vencedor')
    channel.queue_declare(queue='link_pagamento')
    channel.queue_declare(queue='status_pagamento')
    
    def callback(ch, method, properties, body):
        evento = json.loads(body)
        topico = method.routing_key 
        leilao_id = int(evento.get('ID do leilão'))
        
        # Filtro de destinatário 
        destinatario_especifico = evento.get('ID do usuário') 

        print(f"[Gateway] Evento {topico} recebido. Repassando via SSE.")

        with lock:
            interessados = interesses.get(leilao_id, set())
            
            for client_id in interessados:
                # Se for link de pagamento, só manda para o vencedor
                if topico == 'link_pagamento' and client_id != destinatario_especifico:
                    continue
                
                # Se o cliente estiver conectado, envia
                if client_id in clients:
                    # Adiciona o tipo de evento no JSON para o cliente saber tratar
                    evento['tipo_evento'] = topico 
                    msg_formatada = f"data: {json.dumps(evento)}\n\n"
                    clients[client_id].put(msg_formatada)

    # Consome de todas as filas
    channel.basic_consume(queue='lance_validado', on_message_callback=callback, auto_ack=True)
    channel.basic_consume(queue='leilao_vencedor', on_message_callback=callback, auto_ack=True)
    channel.basic_consume(queue='link_pagamento', on_message_callback=callback, auto_ack=True)
    channel.basic_consume(queue='status_pagamento', on_message_callback=callback, auto_ack=True)
    
    channel.start_consuming()

# --- Rotas REST (Cliente -> Gateway) ---
@app.route('/api/leiloes', methods=['POST'])
def criar_leilao():
    # Repassa para MS Leilão
    resp = requests.post(f"{URL_MS_LEILAO}/leiloes", json=request.json)
    return (resp.content, resp.status_code, resp.headers.items())

@app.route('/api/leiloes', methods=['GET'])
def listar_leiloes():
    # 1. Busca os dados estáticos do MS Leilão
    try:
        resp_leiloes = requests.get(f"{URL_MS_LEILAO}/leiloes")
        leiloes = resp_leiloes.json()
    except Exception as e:
        return jsonify({"error": "MS Leilão indisponível"}), 503

    # 2. Tenta buscar os valores atualizados do MS Lance
    try:
        resp_lances = requests.get(f"{URL_MS_LANCE}/lances_atuais")
        lances_atuais = resp_lances.json() # Ex: {"1": {"valor": 150, ...}}
    except Exception:
        lances_atuais = {} # Se MS Lance falhar, usa valor inicial

    # 3. Mescla os dados (Atualiza o valor se houver lance)
    for l in leiloes:
        leilao_id = str(l['id'])
        if leilao_id in lances_atuais:
            l['valor_atual'] = lances_atuais[leilao_id]['valor']
            l['tem_lance'] = True
        else:
            l['valor_atual'] = l['valor_inicial']
            l['tem_lance'] = False

    return jsonify(leiloes), 200

@app.route('/api/lances', methods=['POST'])
def enviar_lance():
    # Repassa para MS Lance
    resp = requests.post(f"{URL_MS_LANCE}/lances", json=request.json)
    return (resp.content, resp.status_code, resp.headers.items())

@app.route('/api/interesses', methods=['POST', 'DELETE'])
def gerenciar_interesse():
    dados = request.json
    client_id = dados.get('client_id')
    leilao_id = int(dados.get('leilao_id'))
    
    with lock:
        if leilao_id not in interesses:
            interesses[leilao_id] = set()
            
        if request.method == 'POST':
            interesses[leilao_id].add(client_id)
            return jsonify({"msg": f"Interesse registrado no leilão {leilao_id}"}), 200
        elif request.method == 'DELETE':
            if client_id in interesses[leilao_id]:
                interesses[leilao_id].remove(client_id)
            return jsonify({"msg": f"Interesse removido do leilão {leilao_id}"}), 200

# --- Rota SSE ---
@app.route('/events/<client_id>')
def sse_stream(client_id):
    def event_stream():
        # Cria fila para o cliente se não existir
        if client_id not in clients:
            clients[client_id] = queue.Queue()
        
        try:
            while True:
                # Bloqueia até ter mensagem na fila
                mensagem = clients[client_id].get()
                yield mensagem
        except GeneratorExit:
            # Cliente desconectou
            with lock:
                if client_id in clients:
                    del clients[client_id]
                    # Opcional: remover interesses também
    
    return Response(event_stream(), mimetype="text/event-stream")

if __name__ == '__main__':
    # Inicia consumidor RabbitMQ em thread separada
    t = threading.Thread(target=rabbitmq_consumer, daemon=True)
    t.start()
    
    print("API Gateway rodando na porta 5000...")
    app.run(port=5000, threaded=True)