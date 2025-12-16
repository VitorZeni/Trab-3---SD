import pika
import json
import threading
from flask import Flask, request, jsonify

app = Flask(__name__)

# --- Configurações Globais ---
# Lock para evitar que o RabbitMQ e o Flask mexam nos dados ao mesmo tempo
lock = threading.Lock()

# Estado local
leiloes_ativos = set()

# Dicionário de lances: { leilao_id: {'usuario': str, 'valor': float} }
lances_atuais = {} 

def rabbitmq_listener():
    """Ouve eventos de início e fim de leilão para manter estado local"""
    try:
        connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
        channel = connection.channel()
        
        channel.exchange_declare(exchange='leiloes_fanout', exchange_type='fanout')
        result = channel.queue_declare(queue='', exclusive=True)
        q_name = result.method.queue
        channel.queue_bind(exchange='leiloes_fanout', queue=q_name)
        
        channel.queue_declare(queue='leilao_finalizado')
        channel.queue_declare(queue='leilao_vencedor')

        def callback_inicio(ch, method, properties, body):
            dados = json.loads(body)
            lid = int(dados['ID do leilão']) # Garante que é int
            with lock:
                leiloes_ativos.add(lid)
                if lid not in lances_atuais:
                    lances_atuais[lid] = {'usuario': None, 'valor': 0.0}
            print(f"[MS Lance] Leilão {lid} marcado como ATIVO.")

        def callback_fim(ch, method, properties, body):
            dados = json.loads(body)
            lid = int(dados['ID do leilão'])
            
            with lock:
                if lid in leiloes_ativos:
                    leiloes_ativos.remove(lid)
                    print(f"[MS Lance] Leilão {lid} ENCERRADO.")
                    
                    # Determina vencedor e publica
                    vencedor = lances_atuais.get(lid)
                    if vencedor and vencedor['usuario']:
                        msg = {
                            'ID do leilão': lid,
                            'ID do vencedor do leilão': vencedor['usuario'],
                            'valor negociado': vencedor['valor']
                        }
                        # Cria nova conexão para publicar (thread safety)
                        try:
                            pub_conn = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
                            pub_channel = pub_conn.channel()
                            pub_channel.queue_declare(queue='leilao_vencedor')
                            pub_channel.basic_publish(exchange='', routing_key='leilao_vencedor', body=json.dumps(msg))
                            pub_conn.close()
                            print(f"[MS Lance] Vencedor do leilão {lid} publicado.")
                        except Exception as e:
                            print(f"Erro ao publicar vencedor: {e}")

        channel.basic_consume(queue=q_name, on_message_callback=callback_inicio, auto_ack=True)
        channel.basic_consume(queue='leilao_finalizado', on_message_callback=callback_fim, auto_ack=True)
        print("MS Lance ouvindo RabbitMQ...")
        channel.start_consuming()
    except Exception as e:
        print(f"Erro no RabbitMQ Listener: {e}")

@app.route('/lances', methods=['POST'])
def processar_lance():
    dados = request.json
    leilao_id = int(dados.get('leilao_id'))
    user_id = dados.get('user_id')
    valor = float(dados.get('valor'))

    with lock:
        # Validação 1: Leilão está ativo?
        if leilao_id not in leiloes_ativos:
            motivo = "Leilão não está ativo"
            _publicar_erro(leilao_id, user_id, valor, motivo)
            return jsonify({"status": "erro", "motivo": motivo}), 400
        
        # Validação 2: Valor é maior que o atual?
        # Se não tiver lance anterior, assume 0
        atual = lances_atuais.get(leilao_id, {'valor': 0})['valor']
        
        if valor <= atual:
            motivo = f"Valor deve ser maior que {atual}"
            _publicar_erro(leilao_id, user_id, valor, motivo)
            return jsonify({"status": "erro", "motivo": motivo}), 400

        # Lance Válido: Atualiza estado
        lances_atuais[leilao_id] = {'usuario': user_id, 'valor': valor}
    
    # Publica sucesso (Fora do lock para não travar)
    msg = {
        'ID do leilão': leilao_id,
        'ID do usuário': user_id,
        'valor do lance': valor
    }
    _publicar_sucesso(msg)

    print(f"[MS Lance] Lance de {valor} aceito para leilão {leilao_id}.")
    return jsonify({"status": "sucesso", "msg": "Lance registrado"}), 200

@app.route("/lances_atuais", methods=['GET'])
def get_lances_atuais():
    with lock:
        # Retorna copia do dicionario convertendo chaves int para string (JSON requer chaves string)
        return jsonify({str(k): v for k, v in lances_atuais.items()})

def _publicar_erro(lid, uid, valor, motivo):
    try:
        msg_erro = {
            'ID do leilão': lid,
            'ID do usuário': uid,
            'valor': valor,
            'motivo': motivo
        }
        conn = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
        ch = conn.channel()
        ch.queue_declare(queue='lance_invalidado')
        ch.basic_publish(exchange='', routing_key='lance_invalidado', body=json.dumps(msg_erro))
        conn.close()
    except Exception as e:
        print(f"Erro ao publicar erro: {e}")

def _publicar_sucesso(msg):
    try:
        conn = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
        ch = conn.channel()
        ch.queue_declare(queue='lance_validado')
        ch.basic_publish(exchange='', routing_key='lance_validado', body=json.dumps(msg))
        conn.close()
    except Exception as e:
        print(f"Erro ao publicar sucesso: {e}")

if __name__ == '__main__':
    t = threading.Thread(target=rabbitmq_listener, daemon=True)
    t.start()
    print("MS Lance rodando na porta 5002...")
    app.run(port=5002)