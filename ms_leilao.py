import pika
import json
import threading
import time
from datetime import datetime
from flask import Flask, request, jsonify

app = Flask(__name__)

# Armazenamento em memória
leiloes = []
# Exemplo pré-carregado
leiloes.append({
    'id': 1, 
    'descricao': 'Atari', 
    'valor_inicial': 100.0,
    'inicio': datetime.now().timestamp() + 30, # timestamp para facilitar JSON
    'fim': datetime.now().timestamp() + 90, 
    'status': 'agendado'
})

def time_checker():
    """Verifica o tempo e publica eventos no RabbitMQ"""
    connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
    channel = connection.channel()
    channel.exchange_declare(exchange='leiloes_fanout', exchange_type='fanout')
    channel.queue_declare(queue='leilao_finalizado')

    while True:
        agora = datetime.now().timestamp()
        for leilao in leiloes:
            if leilao['status'] == 'agendado' and agora >= leilao['inicio']:
                leilao['status'] = 'ativo'
                evento = {
                    'ID do leilão': leilao['id'],
                    'descrição': leilao['descricao'],
                    'status': 'ativo'
                }
                channel.basic_publish(exchange='leiloes_fanout', routing_key='', body=json.dumps(evento))
                print(f"[MS Leilão] Leilão {leilao['id']} INICIADO.")

            if leilao['status'] == 'ativo' and agora >= leilao['fim']:
                leilao['status'] = 'encerrado'
                evento = {'ID do leilão': leilao['id']}
                channel.basic_publish(exchange='', routing_key='leilao_finalizado', body=json.dumps(evento))
                print(f"[MS Leilão] Leilão {leilao['id']} FINALIZADO.")
        
        time.sleep(1)

@app.route('/leiloes', methods=['POST'])
def criar_leilao():
    data = request.json
    novo_leilao = {
        'id': len(leiloes) + 1,
        'descricao': data['descricao'],
        'valor_inicial': float(data['valor_inicial']),
        'inicio': datetime.fromisoformat(data['inicio']).timestamp(),
        'fim': datetime.fromisoformat(data['fim']).timestamp(),
        'status': 'agendado'
    }
    leiloes.append(novo_leilao)
    return jsonify({"msg": "Leilão criado", "id": novo_leilao['id']}), 201

@app.route('/leiloes', methods=['GET'])
def get_leiloes():
    # Retorna leilões ativos ou agendados
    ativos = [l for l in leiloes if l['status'] in ['ativo', 'agendado']]
    return jsonify(ativos), 200

if __name__ == '__main__':
    t = threading.Thread(target=time_checker, daemon=True)
    t.start()
    print("MS Leilão rodando na porta 5001...")
    app.run(port=5001)