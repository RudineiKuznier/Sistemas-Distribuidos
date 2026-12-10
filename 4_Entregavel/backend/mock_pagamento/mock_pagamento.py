import requests
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

app = FastAPI()
COBRANCAS = {}  

PAGINA = """
<h2>Pagamento simulado - Pedido {oid}</h2>
<button onclick="enviar('APROVADO')">Pagamento Aprovado</button>
<button onclick="enviar('RECUSADO')">Pagamento Recusado</button>
<p id="msg"></p>
<script>
async function enviar(status) {
  const r = await fetch('/checkout/{oid}/result', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({status})
  });
  document.getElementById('msg').textContent = r.ok ? 'Enviado: ' + status : 'Erro';
}
</script>
"""
class Cobranca(BaseModel):
    orderId: str
    webhookUrl: str

class Resultado(BaseModel):
    status: str

@app.post("/charges", status_code=201)
def criar_cobranca(d: Cobranca):
    COBRANCAS[d.orderId] = d.webhookUrl
    print(f"Pedido {d.orderId} -> Webhook URL: {d.webhookUrl}")  # DEBUG
    return {"checkoutUrl": f"http://localhost:5003/checkout/{d.orderId}"}


@app.get("/checkout/{oid}", response_class=HTMLResponse)
def checkout(oid: str):
    return PAGINA.replace("{oid}", oid)

@app.post("/checkout/{oid}/result")
def resultado(oid: str, body: Resultado):
    webhook_url = COBRANCAS.get(oid)
    if not webhook_url:
        raise HTTPException(404, "cobrança não encontrada")
    if body.status not in ("APROVADO", "RECUSADO"):
        raise HTTPException(400, "status inválido")

    try:
        r = requests.post(webhook_url, json={"orderId": oid, "status": body.status}, timeout=3)
        r.raise_for_status()
    except requests.RequestException as e:
        print(f"[Webhook erro] {e}")
        raise HTTPException(502, "falha ao chamar o webhook")

    return {"ok": True}