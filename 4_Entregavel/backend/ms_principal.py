import os
import json
import uuid
import time
import asyncio
import threading
from contextlib import asynccontextmanager
from typing import AsyncGenerator
import pika
import requests
from fastapi import FastAPI
from security import verificar_evento, assinar_evento
import strawberry
from strawberry.fastapi import GraphQLRouter
from graphql import GraphQLError

PAGAMENTO_URL = os.getenv("PAGAMENTO_URL", "http://localhost:5002")
ESTOQUE_URL = os.getenv("ESTOQUE_URL", "http://localhost:5001")

PEDIDOS = {}
ESTOQUE_EVENTS = {}
INSCRICOES = {}  

CAMINHO_CHAVE_PRIVADA = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "ms_principal.pem"
)

CAMINHO_CHAVES_PUBLICAS = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "chaves_publicas"
)

STATUS_FINAIS = ("Pagamento Aprovado", "Pedido Enviado", "Pedido Cancelado")

GET_PRODUCTS_ESTOQUE = """
query GetProducts($onlyInStock: Boolean!) {
  products(onlyInStock: $onlyInStock) {
    id
    name
    price
    category
    stock
  }
}
"""

@strawberry.type
class Product:
    id: str
    name: str
    price: float
    category: str
    stock: int

@strawberry.type
class Query:
    @strawberry.field
    def products(self) -> list[Product]:
        return [Product(**p) for p in consultar_produtos_estoque(only_in_stock=False)]

@strawberry.input
class OrderIteminput:
    product_id: str
    quantity: int

@strawberry.input
class CreateOrderInput:
    items: list[OrderIteminput]

@strawberry.type
class CreateOrderPayload:
    order_id: str
    payment_url: str | None

@strawberry.type
class CancelOrderPayload:
    success: bool

@strawberry.type
class UnsubscribePromotionsPayload:
    success: bool
    message: str

@strawberry.type
class SubscribePromotionsPayload:
    success: bool
    message: str

@strawberry.type
class OrderStatusEvent:
    order_id: str
    status: str
    routing_key: str | None = None
    reason: str | None = None

@strawberry.type
class PromotionEvent:
    category: str
    discount: int
    message: str

class Broker:
    def __init__(self):
        self.loop = None
        self.topics = {}

    def subscribe(self, topic):
        q = asyncio.Queue()
        self.topics.setdefault(topic, set()).add(q)
        return q

    def unsubscribe(self, topic, q):
        subs = self.topics.get(topic)
        if subs:
            subs.discard(q)
            if not subs:
                del self.topics[topic]

    def publish(self, topic, data):
        """Pode ser chamado de qualquer thread."""
        if self.loop:
            self.loop.call_soon_threadsafe(self._deliver, topic, data)

    def _deliver(self, topic, data):
        for q in list(self.topics.get(topic, ())):
            q.put_nowait(data)

    def set_event(self, ev):
        if self.loop:
            self.loop.call_soon_threadsafe(ev.set)

broker = Broker()

def notificar_clientes_sse(id_pedido, dados_evento):
    broker.publish(f"order:{id_pedido}", dados_evento)


def criar_conexao_rabbitmq():
    return pika.BlockingConnection(
        pika.ConnectionParameters(host="localhost", virtual_host="my_vhost")
    )

def enviar_evento_rabbitmq(routing_key, dados_evento):
    try:
        connection = criar_conexao_rabbitmq()
        channel = connection.channel()
        channel.exchange_declare(exchange="eCommerce", exchange_type="direct")

        envelope = assinar_evento(dados_evento, "ms_principal", CAMINHO_CHAVE_PRIVADA)

        channel.basic_publish(
            exchange="eCommerce",
            routing_key=routing_key,
            body=json.dumps(envelope),
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=pika.DeliveryMode.Persistent
            )
        )
        connection.close()
    except Exception as e:
        print(f"[RabbitMQ Producer Error] {e}")

MAPEAMENTO_STATUS = {
  "pedido.estoque_ok": "Estoque Confirmado",
  "pagamento.aprovado": "Pagamento Aprovado",
  "pagamento.recusado": "Pagamento Recusado",
  "pedido.enviado": "Pedido Enviado",
  "estoque.indisponivel": "Estoque Indisponível"
}

def consumidor_rabbitmq_worker():
  while True:
    connection = criar_conexao_rabbitmq()
    channel = connection.channel()
    channel.exchange_declare(exchange="eCommerce", exchange_type="direct")
    channel.queue_declare(queue="ms_fila_principal", durable=True)

    routing_keys = (
      "pagamento.aprovado",
      "pagamento.recusado",
      "pedido.enviado",
      "pedido.estoque_ok",
      "estoque.indisponivel",
      "promocao.gerada",
    )
    for rk in routing_keys:
        channel.queue_bind(exchange="eCommerce", queue="ms_fila_principal", routing_key=rk)
    
    def callback(ch, method, properties, body):
        try:
            envelope = json.loads(body.decode("utf-8"))
            if not verificar_evento(envelope, CAMINHO_CHAVES_PUBLICAS):
                print(f"Assinatura inválida! Evento '{method.routing_key}' descartado.")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                return
            
            dados = envelope.get("payload", {})
            rk = method.routing_key
            if rk == "promocao.gerada":
                broker.publish("promotions", dados)
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return

            id_pedido = dados.get("id_pedido")

            pedido = PEDIDOS.get(id_pedido)
            if pedido and pedido["status"] == "Pedido Cancelado":
              ch.basic_ack(delivery_tag=method.delivery_tag)
              return

            status_traduzido = MAPEAMENTO_STATUS.get(rk, "STATUS_DESCONHECIDO")
            if pedido:
              pedido["status"] = status_traduzido

            notificar_clientes_sse(id_pedido, {
                "orderId": id_pedido,
                "status": status_traduzido,
                "routingKey": rk,
                "motivo": dados.get("motivo")
            })

            if rk in ("pedido.estoque_ok", "estoque.indisponivel"):
              ev = ESTOQUE_EVENTS.get(id_pedido)
              if ev:
                  broker.set_event(ev)

            ch.basic_ack(delivery_tag=method.delivery_tag)

        except Exception as ex:
            print(f"[Error callback] {ex}")
            ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="ms_fila_principal", on_message_callback=callback, auto_ack=False)
    channel.start_consuming()

def buscar_checkout_url(order_id, tentativas=10):
    for _ in range(tentativas):
        try:
            r = requests.get(f"{PAGAMENTO_URL}/charges/{order_id}", timeout=2)
            if r.status_code == 200:
                return r.json()["checkoutUrl"]
        except requests.RequestException:
            pass
        time.sleep(0.3)
    return None

def consultar_produtos_estoque(only_in_stock: bool = False) -> list[dict]:
    r = requests.post(
        f"{ESTOQUE_URL}/graphql",
        json={
            "query": GET_PRODUCTS_ESTOQUE,
            "variables": {"onlyInStock": only_in_stock},
        },
        timeout=3,
    )
    r.raise_for_status()
    corpo = r.json()
    if corpo.get("errors"):
        raise RuntimeError(corpo["errors"][0]["message"])
    return corpo["data"]["products"]

@strawberry.type
class Mutation:
    @strawberry.mutation
    async def create_order(self, input: CreateOrderInput) -> CreateOrderPayload:
      if not input.items:
        raise ValueError("Nenhum item informado")
      
      order_id = str(uuid.uuid4())[:8]

      produtos_formatados = [
          {"nome": item.product_id, "quantidade": item.quantity}
          for item in input.items
      ]

      PEDIDOS[order_id] = {
          "id_pedido": order_id,
          "produtos": produtos_formatados,
          "status": "CRIADO"
      }

      evento = asyncio.Event()
      ESTOQUE_EVENTS[order_id] = evento

      enviar_evento_rabbitmq("pedido.criado", {
          "id_pedido": order_id,
          "produtos": produtos_formatados,
          "status": "CRIADO"
      })

      try:
          await asyncio.wait_for(evento.wait(), timeout=8)
      except asyncio.TimeoutError:
          pass
      ESTOQUE_EVENTS.pop(order_id, None)

      payment_url = None
      if PEDIDOS[order_id]["status"] == "Estoque Confirmado":
          payment_url = await asyncio.to_thread(buscar_checkout_url, order_id)

      return CreateOrderPayload(order_id=order_id, payment_url=payment_url)

    @strawberry.mutation
    def cancel_order(self, order_id: str) -> CancelOrderPayload:
        pedido = PEDIDOS.get(order_id)
        if not pedido:
            raise GraphQLError("Pedido não encontrado", extensions={"code": "NOT_FOUND"})
        if pedido["status"] in STATUS_FINAIS:
            raise GraphQLError("Pedido não pode mais ser cancelado", extensions={"code": "CONFLICT"})

        pedido["status"] = "Pedido Cancelado"
        enviar_evento_rabbitmq("pedido.excluido", {"id_pedido": order_id})
        notificar_clientes_sse(order_id, {
            "orderId": order_id,
            "status": "Pedido Cancelado",
            "routingKey": "pedido.excluido"
        })
        return CancelOrderPayload(success=True)

    @strawberry.mutation
    def unsubscribe_promotions(self, email: str) -> UnsubscribePromotionsPayload:
        if not email:
            raise GraphQLError("E-mail é obrigatório", extensions={"code": "BAD_USER_INPUT"})

        INSCRICOES.pop(email, None)
        enviar_evento_rabbitmq("interesse.promocao", {
            "acao": "cancelar",
            "email": email,
            "categorias": []
        })
        return UnsubscribePromotionsPayload(success=True, message="Interesse cancelado")

    @strawberry.mutation
    def subscribe_promotions(
        self,
        email: str,
        categories: list[str] | None = None,
    ) -> SubscribePromotionsPayload:
        if not email:
            raise GraphQLError("E-mail é obrigatório", extensions={"code": "BAD_USER_INPUT"})

        categories = categories or []
        INSCRICOES[email] = categories
        enviar_evento_rabbitmq("interesse.promocao", {
            "acao": "inscrever",
            "email": email,
            "categorias": categories
        })
        return SubscribePromotionsPayload(success=True, message="Interesse registrado!")

@strawberry.type
class Subscription:
    @strawberry.subscription
    async def order_status_changed(self, order_id: str) -> AsyncGenerator[OrderStatusEvent, None]:
        topic = f"order:{order_id}"
        q = broker.subscribe(topic)
        try:
            atual = PEDIDOS.get(order_id, {}).get("status", "AGUARDANDO")
            yield OrderStatusEvent(order_id=order_id, status=atual)

            while True:
                d = await q.get()
                yield OrderStatusEvent(
                    order_id=d["orderId"],
                    status=d["status"],
                    routing_key=d.get("routingKey"),
                    reason=d.get("motivo"),
                )
        finally:
            broker.unsubscribe(topic, q)

    @strawberry.subscription
    async def promotion_generated(self, email: str) -> AsyncGenerator[PromotionEvent, None]:
        q = broker.subscribe("promotions")
        try:
            while True:
                d = await q.get()
                if d["categoria"] in INSCRICOES.get(email, []):
                    yield PromotionEvent(
                        category=d["categoria"],
                        discount=d["desconto"],
                        message=f"{d['desconto']}% de desconto em {d['categoria']}!",
                    )
        finally:
            broker.unsubscribe("promotions", q)


schema = strawberry.Schema(query=Query, mutation=Mutation, subscription=Subscription)

@asynccontextmanager
async def lifespan(app: FastAPI):
    broker.loop = asyncio.get_running_loop()
    threading.Thread(target=consumidor_rabbitmq_worker, daemon=True).start()
    yield

app = FastAPI(lifespan=lifespan)
app.include_router(GraphQLRouter(schema), prefix="/graphql")