import os
import json
import random
import threading
import time
import pika
from security import verificar_evento, assinar_evento

BASE = os.path.dirname(os.path.abspath(__file__))
CAMINHO_CHAVES_PUBLICAS = os.path.join(BASE, "chaves_publicas")
CAMINHO_CHAVE_PRIVADA = os.path.join(BASE, "ms_promocoes.pem")

INTERESSES = {}

def criar_conexao():
    return pika.BlockingConnection(
        pika.ConnectionParameters(host='localhost', virtual_host='my_vhost'))

def publicar_evento(routing_key, dados_evento):
    try:
        connection = criar_conexao()
        channel = connection.channel()
        channel.exchange_declare(exchange='eCommerce', exchange_type='direct')

        envelope = assinar_evento(dados_evento, "ms_promocoes", CAMINHO_CHAVE_PRIVADA)

        channel.basic_publish(
            exchange='eCommerce',
            routing_key=routing_key,
            body=json.dumps(envelope),
            properties=pika.BasicProperties(
                content_type='application/json',
                delivery_mode=pika.DeliveryMode.Persistent
            )
        )
        connection.close()
    except Exception as e:
        print(f"[RabbitMQ Producer Error] {e}")

def gerador_promocoes():
    while True:
        time.sleep(60)

        interesses = dict(INTERESSES)
        categorias = {c for cats in interesses.values() for c in cats}
        if not categorias:
            continue

        categoria = random.choice(sorted(categorias))
        destinatarios = [e for e, cats in interesses.items() if categoria in cats]

        print(f"[Promoção] 10% em {categoria} -> {len(destinatarios)} cliente(s)")
        publicar_evento("promocao.gerada", {
            "categoria": categoria,
            "desconto": 10,
            "destinatarios": destinatarios,
        })

def callback(ch, method, properties, body):
    try:
        envelope = json.loads(body.decode('utf-8'))

        if not verificar_evento(envelope, CAMINHO_CHAVES_PUBLICAS):
            print(f"    Assinatura inválida! Evento '{method.routing_key}' descartado.")
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            return

        dados = envelope.get('payload', {})
        email = dados.get('email')
        print("-" * 40)
        print(f"Routing Key: {method.routing_key}")
        print(f"E-mail: {email}")

        if dados.get('acao') == 'cancelar':
            INTERESSES.pop(email, None)
        else:
            INTERESSES[email] = dados.get('categorias', [])
        print("-" * 40)
    except Exception as e:
        print(f"    [Erro callback promoções] {e}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

def iniciar_ms_promocoes():
    connection = criar_conexao()
    channel = connection.channel()
    channel.exchange_declare(exchange='eCommerce', exchange_type='direct')

    queue_name = 'ms_fila_promocoes'
    channel.queue_declare(queue=queue_name, durable=True)
    channel.queue_bind(exchange='eCommerce', queue=queue_name, routing_key='interesse.promocao')

    print('     Aguardando eventos de promoções. Para sair pressione CTRL+C')
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=False)
    channel.start_consuming()

if __name__ == '__main__':
    threading.Thread(target=gerador_promocoes, daemon=True).start()
    iniciar_ms_promocoes()