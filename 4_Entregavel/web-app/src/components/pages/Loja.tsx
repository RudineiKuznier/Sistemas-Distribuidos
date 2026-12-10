import { useState, useEffect, useCallback } from 'react'
import { CardImage } from '@/components/pages/CardImage'
import { CartBar } from '@/components/pages/CartBar'
import { StatusPedido } from '@/components/pages/StatusPedido'

interface Produto {
  id: string
  name: string
  price: number
  category: string
  stock: number
}

const CREATE_ORDER = `
  mutation CreateOrder($input: CreateOrderInput!) {
    createOrder(input: $input) {
      orderId
      paymentUrl
    }
  }
`
const GET_PRODUCTS = `
  query GetProducts {
    products {
      id
      name
      price
      category
      stock
    }
  }
` 

interface CreateOrderResponse {
  data?: { createOrder: { orderId: string; paymentUrl: string | null } }
  errors?: { message: string }[]
}

interface ProductsResponse {
  data?: { products: Produto[] }
  errors?: { message: string }[]
}

export function Loja() {
  const [produtos, setProdutos] = useState<Produto[]>([])
  const [carrinho, setCarrinho] = useState<Record<string, number>>({})
  const [orderId, setOrderId] = useState<string | null>(null)
  const [paymentUrl, setPaymentUrl] = useState<string | null>(null)
  const [enviando, setEnviando] = useState(false)

  const carregarProdutos = useCallback(() => {
    fetch('/graphql', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ query: GET_PRODUCTS }),
    })
      .then((res) => res.json())
      .then((json: ProductsResponse) => {
        if (json.errors?.length) throw new Error(json.errors[0].message)
        if (!json.data) throw new Error('Não foi possível carregar os produtos')
        setProdutos(json.data.products)
      })
      .catch((e) => console.error(e.message))
  }, [])

  useEffect(() => {
    carregarProdutos()
  }, [carregarProdutos])

  const categorias = [...new Set(produtos.map((p) => p.category))]
  const itens = Object.values(carrinho).reduce((soma, q) => soma + q, 0)

  function adicionar(p: Produto) {
    setCarrinho((c) => {
      const atual = c[p.id] ?? 0
      if (atual >= p.stock) return c
      return { ...c, [p.id]: atual + 1 }
    })
  }

async function finalizar() {
  if (enviando || itens === 0) return
  setEnviando(true)

  const aba = window.open('', '_blank')

  try {
    const res = await fetch('/graphql', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        query: CREATE_ORDER,
        variables: {
          input: {
            items: Object.entries(carrinho).map(([productId, quantity]) => ({
              productId,
              quantity,
            })),
          },
        },
      }),
    })

    const json: CreateOrderResponse = await res.json()

    if (json.errors?.length) throw new Error(json.errors[0].message)
    if (!res.ok || !json.data) throw new Error('Erro ao criar o pedido')

    const { orderId, paymentUrl } = json.data.createOrder

    if (paymentUrl && aba) aba.location.href = paymentUrl
    else aba?.close()

    setPaymentUrl(paymentUrl ?? null)
    setOrderId(orderId)
    setCarrinho({})
    setTimeout(carregarProdutos, 700)
  } catch (e) {
    aba?.close()
    console.error(e instanceof Error ? e.message : 'Erro ao criar o pedido')
  } finally {
    setEnviando(false)
  }
}

  return (
    <>
      <main className="mx-auto max-w-7xl space-y-8 p-4 pb-24">
        <StatusPedido
          orderId={orderId}
          paymentUrl={paymentUrl}
          categorias={categorias}
          onStatusChange={carregarProdutos}
        />
        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4">
          {produtos.map((p) => (
            <CardImage
              key={p.id}
              name={p.name}
              descr={`${p.category} · R$ ${p.price.toFixed(2)}`}
              quantidade={p.stock}
              onAdd={() => adicionar(p)}
              disabled={p.stock === 0}
            />
          ))}
        </div>
      </main>

      <CartBar itens={itens} onFinalizar={finalizar} />
    </>
  )
}